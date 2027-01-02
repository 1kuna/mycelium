package install

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/grandcat/zeroconf"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// IdentityPath is where a queue keeps its joining identity, in its state
// root beside the database.
func IdentityPath(stateRoot string) string {
	return filepath.Join(stateRoot, "joining", "identity.json")
}

// identityFile is the queue's joining identity in r6.77's format (PEM
// certificate and PKCS#8 key), so the cutover carries it over and every
// existing pin keeps matching.
type identityFile struct {
	Certificate []byte `json:"certificate"`
	Key         []byte `json:"key"`
}

// LoadIdentity reads the queue's joining identity, which the installer
// placed (Setup.placeIdentity), and returns it with the pin invites carry:
// the hex SHA-256 of the certificate. Trust comes only from that pin;
// discovery merely finds addresses. A missing identity is an error, never
// a new certificate: a new one would strand every pinned client.
func LoadIdentity(path string) (tls.Certificate, string, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return tls.Certificate{}, "", fmt.Errorf("no joining identity at %s: install the queue with myce install queue", path)
	}
	if err != nil {
		return tls.Certificate{}, "", err
	}
	var f identityFile
	if err := json.Unmarshal(data, &f); err != nil {
		return tls.Certificate{}, "", fmt.Errorf("joining identity: %w", err)
	}
	cert, err := tls.X509KeyPair(f.Certificate, f.Key)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("joining identity: %w", err)
	}
	return cert, contract.Fingerprint(cert.Certificate[0]), nil
}

// TemporaryIdentity creates the identity for a disposable dev queue.
func TemporaryIdentity(root string) (tls.Certificate, string, error) {
	path := IdentityPath(root)
	if _, err := newIdentity(path); err != nil {
		return tls.Certificate{}, "", err
	}
	return LoadIdentity(path)
}

// newIdentity writes a self-signed Ed25519 joining identity at path.
func newIdentity(path string) ([]byte, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "mycelium queue"},
		NotBefore: time.Unix(0, 0), NotAfter: time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		return nil, err
	}
	pk, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(identityFile{
		Certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		Key:         pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pk}),
	})
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	return data, writeFile(path, data, 0o600)
}

// InviteRecord is the stored form of a one-use ticket: only its digest is kept.
type InviteRecord struct {
	Expires time.Time `json:"expires"`
	Used    bool      `json:"used"`
	// Key is a join code's HMAC key (code.go), kept until the code expires
	// because the queue must prove the code back; tickets keep only a digest.
	Key string `json:"key,omitempty"`
}

func NewInvite(seconds int, now time.Time) (InviteRecord, bool) {
	if seconds <= 0 || seconds > 3600 {
		return InviteRecord{}, false
	}
	return InviteRecord{Expires: now.Add(time.Duration(seconds) * time.Second)}, true
}

func (i *InviteRecord) Consume(now time.Time) bool {
	if i.Used || now.After(i.Expires) {
		return false
	}
	i.Used = true
	return true
}

func InviteKey(ticket string) string {
	sum := sha256.Sum256([]byte(ticket))
	return "invite/" + hex.EncodeToString(sum[:])
}

// Invitation is the reply of POST /api/invites.
type Invitation struct {
	Ticket      string   `json:"ticket,omitempty"`
	Code        string   `json:"code,omitempty"`
	Fingerprint string   `json:"fingerprint"`
	Release     *Release `json:"release,omitempty"`
}

// Handlers serves /api/invites, /api/invites/redeem and /api/invites/claim
// (join) and /api/fleet/* (fleet). Package api authenticates every route but
// redeem and claim; they hand out the fleet token only for an unused,
// unexpired ticket or join code, over the TLS identity whose pin is pin
// (redeem also over plain HTTP from this machine itself). self, when set, makes approval install the release on
// the queue first (see Self).
func Handlers(q contract.Queue, pin, token string, self *Self) (join, fleet http.Handler) {
	var mu sync.Mutex // one redeem at a time: a ticket is used exactly once
	jm := http.NewServeMux()
	jm.HandleFunc("POST /api/invites", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ExpiresSeconds int  `json:"expires_seconds"`
			Code           bool `json:"code,omitempty"`
		}
		if !decode(w, r, &req) {
			return
		}
		if pin == "" {
			apiError(w, 500, "request_failed", "the queue has no joining identity")
			return
		}
		record, valid := NewInvite(req.ExpiresSeconds, time.Now())
		if !valid {
			apiError(w, 400, contract.CodeRequestInvalid, "expires must be positive and at most one hour")
			return
		}
		inv := Invitation{Fingerprint: pin}
		key := ""
		if req.Code {
			inv.Code = newJoinCode()
			k := codeKey(inv.Code)
			record.Key = hex.EncodeToString(k)
			key = codeInviteKey(codeLookup(k))
		} else {
			inv.Ticket = rand.Text()
			key = InviteKey(inv.Ticket)
		}
		value, _ := json.Marshal(record)
		if err := q.SetSetting(r.Context(), key, value); err != nil {
			apiError(w, 500, "request_failed", "invite not stored")
			return
		}
		if raw, err := q.Setting(r.Context(), contract.SettingRelease); err == nil && len(raw) > 0 {
			var r Release
			if json.Unmarshal(raw, &r) == nil && len(r.Targets) > 0 { // this queue runs it
				inv.Release = &r
			}
		}
		reply(w, inv)
	})
	jm.HandleFunc("POST /api/invites/redeem", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Ticket string `json:"ticket"`
			Host   string `json:"host"`
		}
		if !decode(w, r, &req) {
			return
		}
		if host, _, _ := net.SplitHostPort(r.RemoteAddr); r.TLS == nil && !isLoopback(host) {
			// The reply is the fleet token: never in cleartext on the network.
			apiError(w, 403, "invite_needs_tls", "redeem invites over the queue's pinned HTTPS endpoint")
			return
		}
		mu.Lock()
		defer mu.Unlock()
		var inv InviteRecord
		raw, err := q.Setting(r.Context(), InviteKey(req.Ticket))
		if err != nil {
			apiError(w, 500, "request_failed", "invite lookup failed")
			return
		}
		if len(raw) == 0 || json.Unmarshal(raw, &inv) != nil || !inv.Consume(time.Now()) {
			apiError(w, 403, "invite_invalid", "this invite is unknown, used or expired; run myce invite for a new line")
			return
		}
		used, _ := json.Marshal(inv)
		if err := q.SetSetting(r.Context(), InviteKey(req.Ticket), used); err != nil {
			apiError(w, 500, "request_failed", "invite not consumed")
			return
		}
		reply(w, map[string]string{"token": token})
	})
	jm.HandleFunc(contract.RouteClaim, func(w http.ResponseWriter, r *http.Request) {
		var req claimRequest
		if !decode(w, r, &req) {
			return
		}
		if r.TLS == nil || pin == "" {
			// The proofs bind the TLS identity; without it there is none.
			apiError(w, 403, "invite_needs_tls", "claim join codes over the queue's HTTPS joining endpoint")
			return
		}
		mu.Lock()
		defer mu.Unlock()
		key := codeInviteKey(req.Lookup)
		raw, err := q.Setting(r.Context(), key)
		if err != nil {
			apiError(w, 500, "request_failed", "invite lookup failed")
			return
		}
		var inv InviteRecord
		k, kerr := []byte(nil), error(nil)
		if len(raw) > 0 && json.Unmarshal(raw, &inv) == nil {
			k, kerr = hex.DecodeString(inv.Key)
		}
		if len(raw) == 0 || len(k) == 0 || kerr != nil {
			apiError(w, 403, "invite_unknown", "this queue holds no invite for that code")
			return
		}
		if !inv.Consume(time.Now()) {
			apiError(w, 403, "invite_invalid", "this join code is used or expired; run myce invite --app for a new one")
			return
		}
		// A known code with a wrong proof came through a relay or from a
		// guess: it is burnt either way.
		used, _ := json.Marshal(inv)
		if err := q.SetSetting(r.Context(), key, used); err != nil {
			apiError(w, 500, "request_failed", "invite not consumed")
			return
		}
		if !hmac.Equal([]byte(req.Proof), []byte(clientProof(k, pin, req.Nonce, req.Host))) {
			apiError(w, 403, "invite_invalid", "this join code was not proven over this connection and is now void; run myce invite --app for a new one")
			return
		}
		reply(w, claimReply{Token: token, Proof: serverProof(k, pin, req.Nonce, token)})
	})
	return jm, fleetHandler(q, self)
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		apiError(w, 400, contract.CodeRequestInvalid, "request body is not valid")
		return false
	}
	return true
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func apiError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(contract.APIError{Code: code, Message: msg})
}

// inviteCmd prints one line that, pasted on a new machine, fetches and
// verifies the approved myce, then joins with a one-use ticket.
func inviteCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("invite", flag.ContinueOnError)
	f.SetOutput(stderr)
	ttl := f.Duration("expires", 15*time.Minute, "how long the line stays valid, at most one hour")
	app := f.Bool("app", false, "print a short join code for the Mycelium app")
	origin := f.String("queue", "", "HTTPS joining address the new machine can reach (default: this machine's queue address; with --app, only when the app cannot find the fleet on its local network)")
	a := &authority{queue: os.Getenv(contract.EnvQueue), joining: os.Getenv(contract.EnvJoin)}
	f.StringVar(&a.config, "config", "", "installed config (default: installed worker, then queue)")
	f.StringVar(&a.token, "token", "", "fleet token (prefer installed config or MYCE_TOKEN)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("usage: myce invite [--expires DURATION] [--queue HTTPS_ORIGIN]")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	if *app {
		var address string
		if *origin != "" {
			if address, err = codeOrigin(*origin); err != nil {
				return err
			}
		}
		var inv Invitation
		req := map[string]any{"expires_seconds": int(ttl.Seconds()), "code": true}
		if err := c.Call(ctx, http.MethodPost, "/api/invites", req, &inv); err != nil {
			return err
		}
		if inv.Code == "" {
			return errors.New("the queue cannot issue join codes yet; upgrade it first")
		}
		line := formatCode(inv.Code)
		if address != "" {
			line = codeTag(inv.Code, address)
		}
		_, err := fmt.Fprintf(stdout, "%s\n", line)
		fmt.Fprintf(stderr, "Enter this code in the Mycelium app within %d minutes. It works once.\n", int(ttl.Minutes()))
		return err
	}
	join := cmpOr(*origin, c.Queue())
	if u, _ := url.Parse(join); u == nil || u.Scheme != "https" || isLoopback(u.Hostname()) {
		return errors.New("a new machine joins over the queue's pinned HTTPS endpoint; pass --queue with an https address it can reach, or run myce attach, which finds it")
	}
	var inv Invitation
	if err := c.Call(ctx, http.MethodPost, "/api/invites", map[string]int{"expires_seconds": int(ttl.Seconds())}, &inv); err != nil {
		return err
	}
	if inv.Release == nil {
		return errors.New("release_unavailable: approve a signed release first (myce release approve), so the new machine can verify the myce it fetches. myce attach needs none")
	}
	line, err := inviteLine(*inv.Release, join, inv.Fingerprint, inv.Ticket)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, line)
	return err
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

// inviteLine is a POSIX sh one-liner: pick this machine's artifact from the
// signed manifest, fetch it from the publisher, verify size and SHA-256, and
// exec it to join.
func inviteLine(r Release, queue, pin, ticket string) (string, error) {
	if err := r.Manifest.Validate(); err != nil {
		return "", err
	}
	cases := ""
	for _, a := range r.Manifest.Artifacts {
		cases += fmt.Sprintf("%s/%s) f=%s h=%s n=%d;; ", a.OS, a.Arch, a.File, a.SHA256, a.Size)
	}
	ca := ""
	if r.CACert != "" {
		ca = fmt.Sprintf(`printf %%s %s > "$d/ca"; `, shellQuote(r.CACert))
	}
	cacert := map[bool]string{true: ` --cacert "$d/ca"`}[r.CACert != ""]
	script := `set -eu; o=$(uname -s | tr A-Z a-z); m=$(uname -m); case $m in x86_64) m=amd64;; aarch64) m=arm64;; esac; ` +
		`case $o/$m in ` + cases + `*) echo "no myce for $o/$m" >&2; exit 1;; esac; ` +
		`d=$(mktemp -d); ` + ca + `curl -fsSL` + cacert + ` -o "$d/myce" ` + shellQuote(r.Origin) + `/"$f"; ` +
		`test "$(wc -c < "$d/myce" | tr -d ' ')" = "$n"; ` +
		`test "$( (sha256sum "$d/myce" 2>/dev/null || shasum -a 256 "$d/myce") | cut -d ' ' -f 1)" = "$h"; ` +
		`chmod 700 "$d/myce"; exec "$d/myce" join --queue ` + shellQuote(queue) + ` --pin ` + shellQuote(pin) + ` --ticket ` + shellQuote(ticket)
	return "sh -c " + shellQuote(script), nil
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// joinCmd redeems an invite over the pinned identity, installs the worker,
// starts it and waits until the fleet sees this machine.
func joinCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	join, err := planJoin(args, stderr)
	if err != nil {
		return err
	}
	return join.run(ctx, stdout, stderr)
}

type workerJoin struct {
	setup              Setup
	queue, pin, ticket string
}

func planJoin(args []string, stderr io.Writer) (workerJoin, error) {
	f := flag.NewFlagSet("join", flag.ContinueOnError)
	f.SetOutput(stderr)
	queue := f.String("queue", "", "the queue's https joining address")
	pin := f.String("pin", "", "the queue's pinned identity")
	ticket := f.String("ticket", "", "one-use invite ticket")
	root := f.String("root", "", "install under this directory instead of / (tests)")
	storage := f.Float64("storage-gb", 0, storageUsage)
	if err := f.Parse(args); err != nil {
		return workerJoin{}, err
	}
	if *queue == "" || *pin == "" || strings.TrimSpace(*ticket) == "" || f.NArg() != 0 {
		return workerJoin{}, errors.New("joining needs --queue, --pin and --ticket from myce invite")
	}
	addr, err := url.Parse(*queue)
	if err != nil || addr.Scheme != "https" || addr.Hostname() == "" || addr.User != nil {
		return workerJoin{}, errors.New("joining needs the HTTPS queue address from myce invite")
	}
	fingerprint, err := hex.DecodeString(*pin)
	if err != nil || len(fingerprint) != sha256.Size {
		return workerJoin{}, errors.New("joining needs the certificate fingerprint from myce invite")
	}
	l, err := localLayout(*root, "worker")
	if err != nil {
		return workerJoin{}, err
	}
	prev, err := readPrevious(l.Config())
	if err != nil {
		return workerJoin{}, err
	}
	// An invite can change fleets. Keep only the storage the owner lends, not
	// settings such as the native roots granted to the previous fleet.
	n := contract.NodeConfig{Roles: []string{"worker"}, Role: "node", Personal: laptop(), StorageGB: prev.StorageGB,
		StorageRole: prev.StorageRole, StorageDisk: prev.StorageDisk, StorageDiskGB: prev.StorageDiskGB}
	if isSet(f, "storage-gb") {
		n.StorageGB = *storage
	}
	s, err := plan(l, n, prev)
	if err != nil {
		return workerJoin{}, err
	}
	return workerJoin{setup: s, queue: *queue, pin: strings.ToLower(*pin), ticket: *ticket}, nil
}

func (j workerJoin) run(ctx context.Context, stdout, stderr io.Writer) error {
	s := j.setup
	s.Layout.explainLocalNetwork(stderr)
	if err := s.checkWorkerIdle(ctx); err != nil {
		return err
	}
	addr, token, err := redeem(ctx, j.queue, j.pin, j.ticket, s.Node.Host)
	if err != nil {
		return err
	}
	s.Authorize(addr, token, j.pin)
	if err := s.Apply(ctx); err != nil {
		return err
	}
	fmt.Fprint(stderr, s.Describe())
	if err := s.waitForWorker(ctx, stdout); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "joined: %s is in the fleet\n", s.Node.Host)
	return err
}

// redeem tries the invite's address first, then each address discovery
// finds. Every attempt checks the pin, so a found address grants nothing.
func redeem(ctx context.Context, queue, pin, ticket, host string) (string, string, error) {
	try := func(addr string) (string, error) {
		return redeemAt(ctx, addr, pin, ticket, host)
	}
	token, err := try(queue)
	var api *contract.APIError
	if err == nil || errors.As(err, &api) {
		return queue, token, err
	}
	// The browse ends: the stream closes only when its context does, so an
	// unbounded one hangs the join silently. mDNS answers on a LAN arrive
	// within a second.
	dctx, cancel := context.WithTimeout(ctx, browseFor)
	defer cancel()
	found, derr := discover(dctx)
	if derr != nil {
		return "", "", errors.Join(err, derr)
	}
	for addr := range found {
		if token, err2 := try(addr); err2 == nil || errors.As(err2, &api) {
			return addr, token, err2
		}
	}
	return "", "", fmt.Errorf("the queue at %s did not answer, and no queue was discovered on the local network: %w", queue, err)
}

func redeemAt(ctx context.Context, addr, pin, ticket, host string) (string, error) {
	c, err := client.New(client.Config{Queue: addr, HTTP: &http.Client{Transport: contract.PinnedTransport(pin)}})
	if err != nil {
		return "", err
	}
	var r struct {
		Token string `json:"token"`
	}
	err = c.Call(ctx, http.MethodPost, "/api/invites/redeem", map[string]string{"ticket": ticket, "host": host}, &r)
	return r.Token, err
}

const mdnsService = "_mycelium._tcp"

// discover is Discover; tests replace it so they never browse the network.
var discover = Discover

// browseFor bounds the discovery a failed join address falls back to.
var browseFor = 5 * time.Second

// announce is one announcement; tests replace it.
var announce = func(name string, port int, fingerprint string) (interface{ Shutdown() }, error) {
	return zeroconf.Register(name, mdnsService, "local.", port, []string{"pin=" + fingerprint}, nil)
}

// announcedName tells hubs apart, even two on one computer.
func announcedName(host, fingerprint string) string {
	name := "mycelium-" + strings.TrimSuffix(host, ".local")
	return name[:min(len(name), 63-9)] + "-" + fingerprint[:8] // 63 is the longest name DNS can carry
}

// Advertise announces the queue's joining endpoint on the local network, and
// again whenever this machine's addresses change: an announcement stays with
// the network ports it began on, and computers look for a hub that moved. A
// hub may start before its network, so it keeps trying. A copy stays quiet.
func Advertise(port int, fingerprint string, copied func() bool) (stop func()) {
	host, _ := os.Hostname()
	name := announcedName(host, fingerprint)
	var s interface{ Shutdown() }
	at, said := "", false
	update := func() {
		now := addresses()
		quiet := copied()
		if !quiet && (now == "" || now == at && s != nil) {
			return
		}
		if s != nil {
			s.Shutdown()
			s = nil
		}
		if quiet {
			return
		}
		next, err := announce(name, port, fingerprint)
		if err != nil {
			if !said {
				log.Printf("not announced on the network yet, trying again: %v", err)
			}
			said = true
			return
		}
		s, at, said = next, now, false
	}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for {
			update()
			select {
			case <-ctx.Done():
				if s != nil {
					s.Shutdown()
				}
				return
			case <-time.After(browseFor): // no computer looks for less long
			}
		}
	}()
	return func() { cancel(); <-ended }
}

// addresses is every network port here with its addresses.
func addresses() string {
	all, err := net.Interfaces()
	if err != nil {
		return ""
	}
	var out []string
	for _, i := range all {
		if i.Flags&net.FlagUp == 0 || i.Flags&net.FlagLoopback != 0 {
			continue
		}
		at, _ := i.Addrs()
		for _, a := range at {
			if ip, ok := a.(*net.IPNet); ok && ip.IP.To4() != nil { // IPv6 ones come and go by design
				out = append(out, fmt.Sprint(i.Index, i.Name, a))
			}
		}
	}
	slices.Sort(out)
	return strings.Join(out, " ")
}

func writeFile(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return localfs.PublishTemp(path, ".myce-*", func(tmp *os.File) error {
		_, err := tmp.Write(data)
		return errors.Join(err, tmp.Chmod(mode))
	}, os.Rename)
}

func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return writeFile(path, append(data, '\n'), 0o600)
}
