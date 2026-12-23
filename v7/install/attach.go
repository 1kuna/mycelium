package install

// Attaching a computer (prototype).
//
//	new computer:       myce attach              shows "42 318 907"
//	any computer in it: myce attach 42318907     the owner approves
//
// The new computer finds the queue on the local network and makes its own
// random credential. Only the credential's SHA-256 leaves it before the queue
// is proven, and the fleet token never reaches it. The first two digits pick
// the waiting computer; the other six are the passkey.
//
// Both sides then prove the passkey to each other one bit at a time, as in
// Bluetooth LE Secure Connections passkey entry. Every proof is bound to the
// TLS identity each side actually sees, the credential's digest and the facts
// the owner is shown. A relay sees different identities, so it has to guess
// each bit before it may see it: about 1 in 500,000 for each code the owner
// types. Nothing on the wire can be searched offline, unlike a plain MAC over
// six digits. A code is used for one exchange and then replaced, because this
// scheme leaks a passkey that is reused.
//
// This needs an independent cryptographic review before it ships.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/user"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/probe"
)

const (
	RouteAttachKnock   = "/api/attach/knock"   // unauthenticated, TLS only
	RouteAttachPair    = "/api/attach/pair"    // unauthenticated, TLS only
	RouteAttachSelf    = "/api/attach/self"    // the machine's own credential
	routeAttachPending = "/api/attach/pending" // fleet token
	routeAttachApprove = "/api/attach/approve" // fleet token

	passkeyBits   = 20 // six decimal digits
	maxKnocks     = 32
	maxKnocksFrom = 4
	knockLife     = 40 * time.Second // since its last poll
	pairWait      = 20 * time.Second
)

// Knock is what a new computer says about itself. The owner sees it, so it
// is untrusted text until the exchange ends.
type Knock struct {
	Select     string `json:"select"`
	Credential string `json:"credential"` // hex SHA-256
	Machine    string `json:"machine"`
	Kind       string `json:"kind"`
	CPUs       int    `json:"cpus"`
	MemoryGB   int    `json:"memory_gb"`
	GPU        string `json:"gpu,omitempty"`
}

var (
	plainName  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,90}$`)
	plainWords = regexp.MustCompile(`^[A-Za-z0-9 ._/+()-]{0,80}$`)
	twoDigits  = regexp.MustCompile(`^[0-9]{2}$`)
)

func (k Knock) valid() bool {
	return twoDigits.MatchString(k.Select) && hex64.MatchString(k.Credential) && plainName.MatchString(k.Machine) &&
		plainWords.MatchString(k.Kind) && plainWords.MatchString(k.GPU) && k.CPUs > 0 && k.MemoryGB >= 0
}

func (k Knock) String() string {
	name := k.Machine
	if i := strings.LastIndexByte(name, '-'); i > 0 {
		name = name[:i]
	}
	s := fmt.Sprintf("%s (%s, %d CPUs, %d GB", name, k.Kind, k.CPUs, k.MemoryGB)
	if k.GPU != "" {
		s += ", " + k.GPU
	}
	return s + ")"
}

// ---- the exchange -------------------------------------------------------

// pairing is one side of the exchange.
type pairing struct {
	transcript []byte
	bits       []bool
	mine       string // "new" or "queue"
	nonce      []byte // the open commitment
	theirs     string // the peer's commitment for the current bit
}

func newPairing(side, pin, session, passkey string, k Knock) (*pairing, error) {
	n, err := strconv.ParseUint(passkey, 10, 32)
	if err != nil || len(passkey) != 6 {
		return nil, errors.New("a code is eight digits")
	}
	facts, _ := json.Marshal(k)
	sum := sha256.New()
	for _, part := range []string{"mycelium attach v1", pin, session, string(facts)} {
		fmt.Fprintf(sum, "%d:%s", len(part), part)
	}
	p := &pairing{transcript: sum.Sum(nil), mine: side}
	for i := range passkeyBits {
		p.bits = append(p.bits, n>>i&1 == 1)
	}
	return p, nil
}

func (p *pairing) commitment(side string, bit int, nonce []byte) string {
	m := hmac.New(sha256.New, nonce)
	fmt.Fprintf(m, "%x|%s|%d|%t", p.transcript, side, bit, p.bits[bit])
	return hex.EncodeToString(m.Sum(nil))
}

func (p *pairing) commit(bit int) string {
	p.nonce = make([]byte, 32)
	rand.Read(p.nonce)
	return p.commitment(p.mine, bit, p.nonce)
}

func (p *pairing) opens(bit int, reveal string) bool {
	nonce, err := hex.DecodeString(reveal)
	side := "queue"
	if p.mine == side {
		side = "new"
	}
	return err == nil && len(nonce) == 32 && hmac.Equal([]byte(p.commitment(side, bit, nonce)), []byte(p.theirs))
}

type pairRequest struct {
	Session string `json:"session"`
	Round   int    `json:"round"`
	Reveal  string `json:"reveal,omitempty"` // opens the commitment of Round-1
	Commit  string `json:"commit,omitempty"` // for bit Round
}

type pairReply struct {
	Wait   bool   `json:"wait,omitempty"` // the owner has not typed the code yet
	Reveal string `json:"reveal,omitempty"`
	Commit string `json:"commit,omitempty"`
}

// ---- the queue's side ---------------------------------------------------

type waiting struct {
	Knock
	session, from string
	seen          time.Time
	code          chan struct{} // closed once the owner typed the code
	pair          *pairing
	round         int
	done          chan error // buffered: the outcome, for the approver
}

type attachDesk struct {
	mu   sync.Mutex
	q    contract.Queue
	pin  string
	open map[string]*waiting
	ran  map[string]map[string]bool // machine -> jobs it was seen running
	did  map[string]int             // machine -> how many of those succeeded
}

// MachineCredential is the stored half of an attached computer's credential.
type MachineCredential struct {
	Machine string    `json:"machine"`
	At      time.Time `json:"at"`
	Revoked bool      `json:"revoked,omitempty"`
}

func credentialKey(digest string) string { return "machine-credential/" + digest }

// MachineFor names the attached computer a bearer credential belongs to.
func MachineFor(q contract.Queue) func(context.Context, string) string {
	return func(ctx context.Context, bearer string) string {
		sum := sha256.Sum256([]byte(bearer))
		raw, err := q.Setting(ctx, credentialKey(hex.EncodeToString(sum[:])))
		var c MachineCredential
		if err != nil || len(raw) == 0 || json.Unmarshal(raw, &c) != nil || c.Revoked {
			return ""
		}
		return c.Machine
	}
}

// AttachHandler serves /api/attach/*. Package api authenticates every route
// but knock and pair, which hand out nothing without the passkey.
func AttachHandler(q contract.Queue, pin string) http.Handler {
	d := &attachDesk{q: q, pin: pin, open: map[string]*waiting{}, ran: map[string]map[string]bool{}, did: map[string]int{}}
	m := http.NewServeMux()
	m.HandleFunc("POST "+RouteAttachKnock, d.knock)
	m.HandleFunc("POST "+RouteAttachPair, d.exchange)
	m.HandleFunc("GET "+RouteAttachSelf, d.self)
	m.HandleFunc("GET "+routeAttachPending, d.pending)
	m.HandleFunc("POST "+routeAttachApprove, d.approve)
	return m
}

func (d *attachDesk) pruneLocked() {
	for id, w := range d.open {
		if time.Since(w.seen) > knockLife {
			d.endLocked(id, errors.New("that computer stopped answering"))
		}
	}
}

func (d *attachDesk) endLocked(id string, outcome error) {
	if w := d.open[id]; w != nil {
		w.done <- outcome
		delete(d.open, id)
	}
}

func (d *attachDesk) knock(w http.ResponseWriter, r *http.Request) {
	var k Knock
	if r.TLS == nil || d.pin == "" {
		apiError(w, 403, "attach_needs_tls", "attach over the queue's HTTPS joining endpoint")
		return
	}
	if !decode(w, r, &k) {
		return
	}
	if !k.valid() {
		apiError(w, 400, contract.CodeRequestInvalid, "invalid computer description")
		return
	}
	from, _, _ := net.SplitHostPort(r.RemoteAddr)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pruneLocked()
	same := 0
	for _, o := range d.open {
		if o.from == from {
			same++
		}
	}
	if len(d.open) >= maxKnocks || same >= maxKnocksFrom {
		apiError(w, 429, "attach_busy", "too many computers are waiting for approval")
		return
	}
	id := rand.Text()
	d.open[id] = &waiting{Knock: k, session: id, from: from, seen: time.Now(), code: make(chan struct{}), done: make(chan error, 1)}
	reply(w, map[string]string{"session": id})
}

func (d *attachDesk) exchange(w http.ResponseWriter, r *http.Request) {
	var req pairRequest
	if !decode(w, r, &req) {
		return
	}
	gone := func() {
		apiError(w, 410, "attach_ended", "this code is finished; use the new one")
	}
	d.mu.Lock()
	k := d.open[req.Session]
	if k == nil || r.TLS == nil {
		d.mu.Unlock()
		gone()
		return
	}
	k.seen = time.Now()
	d.mu.Unlock()
	if req.Round == 0 {
		select {
		case <-k.code:
		case <-r.Context().Done():
			return
		case <-time.After(pairWait):
			d.mu.Lock()
			k.seen = time.Now()
			d.mu.Unlock()
			reply(w, pairReply{Wait: true})
			return
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.open[req.Session] != k || k.pair == nil {
		gone()
		return
	}
	refuse := func() {
		d.endLocked(req.Session, errors.New("the codes did not match: retype the code that computer shows now. If it happens again, something on this network may be interfering"))
		gone()
	}
	if req.Round != k.round || req.Round > passkeyBits {
		refuse()
		return
	}
	var out pairReply
	if req.Round > 0 {
		if !k.pair.opens(req.Round-1, req.Reveal) {
			refuse()
			return
		}
		out.Reveal = hex.EncodeToString(k.pair.nonce)
	}
	if req.Round == passkeyBits {
		value, _ := json.Marshal(MachineCredential{Machine: k.Machine, At: time.Now().UTC()})
		if err := d.q.SetSetting(r.Context(), credentialKey(k.Credential), value); err != nil {
			d.endLocked(req.Session, errors.New("the queue could not store the new computer"))
			apiError(w, 500, "request_failed", "not stored")
			return
		}
		d.endLocked(req.Session, nil)
		reply(w, out)
		return
	}
	if !hex64.MatchString(req.Commit) {
		refuse()
		return
	}
	k.pair.theirs = req.Commit
	out.Commit = k.pair.commit(req.Round)
	k.round++
	reply(w, out)
}

// self answers the machine package api authenticated, about itself only.
func (d *attachDesk) self(w http.ResponseWriter, r *http.Request) {
	machine := r.Header.Get("X-Myce-Attached")
	v, err := d.q.View(r.Context())
	if err != nil {
		apiError(w, 500, "request_failed", "unreadable")
		return
	}
	var out AttachedSelf
	for _, m := range v.Machines {
		if m.ID == machine {
			out.Seen, out.Running = true, len(m.Running)
			d.mu.Lock()
			if d.ran[machine] == nil {
				d.ran[machine] = map[string]bool{}
			}
			for _, a := range m.Running {
				d.ran[machine][a.Ref.Job] = true
			}
			d.mu.Unlock()
		}
	}
	// The view drops a job soon after it ends, so ask about each one seen.
	var ended []string
	d.mu.Lock()
	for id := range d.ran[machine] {
		ended = append(ended, id)
	}
	d.mu.Unlock()
	for _, id := range ended {
		j, err := d.q.Job(r.Context(), id)
		if err == nil && !j.State.Terminal() {
			continue
		}
		d.mu.Lock()
		if d.ran[machine][id] {
			delete(d.ran[machine], id)
			if err == nil && j.State == contract.StateSucceeded {
				d.did[machine]++
			}
		}
		d.mu.Unlock()
	}
	d.mu.Lock()
	out.Finished = d.did[machine]
	d.mu.Unlock()
	reply(w, out)
}

func (d *attachDesk) pending(w http.ResponseWriter, _ *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pruneLocked()
	out := []string{}
	for _, k := range d.open {
		out = append(out, k.String())
	}
	slices.Sort(out)
	reply(w, out)
}

// approve takes the digits the owner reads off the new computer.
func (d *attachDesk) approve(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Code string `json:"code"`
	}
	if !decode(w, r, &req) {
		return
	}
	code := strings.NewReplacer(" ", "", "-", "").Replace(req.Code)
	if len(code) != 8 {
		apiError(w, 400, contract.CodeRequestInvalid, "a code is eight digits")
		return
	}
	d.mu.Lock()
	d.pruneLocked()
	var match []*waiting
	for _, k := range d.open {
		if k.Select == code[:2] && k.pair == nil {
			match = append(match, k)
		}
	}
	if len(match) != 1 {
		// Never try one passkey on two computers: each failure leaks a bit.
		for _, k := range match {
			d.endLocked(k.session, nil)
		}
		d.mu.Unlock()
		if len(match) == 0 {
			apiError(w, 404, "attach_unknown", "no computer waiting here shows that code")
		} else {
			apiError(w, 409, "attach_ambiguous", "two waiting computers chose the same number; type the new code it shows now")
		}
		return
	}
	k := match[0]
	p, err := newPairing("queue", d.pin, k.session, code[2:], k.Knock)
	if err != nil {
		d.mu.Unlock()
		apiError(w, 400, contract.CodeRequestInvalid, err.Error())
		return
	}
	k.pair = p
	close(k.code)
	d.mu.Unlock()
	select {
	case err = <-k.done:
	case <-time.After(pairWait):
		err = errors.New("that computer stopped answering")
		d.mu.Lock()
		delete(d.open, k.session)
		d.mu.Unlock()
	}
	if err != nil {
		apiError(w, 409, "attach_failed", err.Error())
		return
	}
	reply(w, map[string]string{"attached": k.String(), "machine": k.Machine})
}

// ---- the commands -------------------------------------------------------

func attachCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("attach", flag.ContinueOnError)
	f.SetOutput(stderr)
	at := f.String("queue", "", "HTTPS joining address, when this computer isn't on the queue's network")
	here := f.Bool("here", false, "lend this computer only while this command runs")
	personal := f.Bool("personal", laptop(), "someone uses this computer too, so it never borrows system-wide job accounts")
	a := authorityFlagsNamed(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 0 { // the owner's side
		c, err := a.client()
		if err != nil {
			return err
		}
		var out map[string]string
		if err := c.Call(ctx, http.MethodPost, routeAttachApprove, map[string]string{"code": strings.Join(f.Args(), "")}, &out); err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "attached: %s\n", out["attached"])
		return err
	}
	return attachThis(ctx, *at, *here, *personal, stdout, stderr)
}

func authorityFlagsNamed(f *flag.FlagSet) *authority {
	a := &authority{queue: os.Getenv(contract.EnvQueue), joining: os.Getenv(contract.EnvJoin)}
	f.StringVar(&a.config, "config", "", "installed config (approving)")
	return a
}

func attachThis(ctx context.Context, at string, here, personal bool, stdout, stderr io.Writer) error {
	l, err := localLayout("", "worker")
	if err != nil {
		return err
	}
	prev, err := readPrevious(l.Config())
	if err != nil {
		return err
	}
	if prev.Queue != "" {
		return errors.New("this computer is already attached (myce uninstall removes it)")
	}
	n := contract.NodeConfig{Roles: []string{"worker"}, Role: "node", Personal: personal, Path: os.Getenv("PATH")}
	s, err := plan(l, n, prev)
	if err != nil {
		return err
	}
	inv, err := probe.Local(s.Node).Inventory(ctx)
	if err != nil {
		return err
	}
	if at != "" {
		if at, err = codeOrigin(at); err != nil {
			return err
		}
	}
	credential := rand.Text() + rand.Text()
	sum := sha256.Sum256([]byte(credential))
	k := Knock{Credential: hex.EncodeToString(sum[:]), Machine: s.Node.Host, Kind: inv.Kind.OS + "/" + inv.Kind.Arch,
		CPUs: inv.LogicalCPUs, MemoryGB: int(inv.RAMBytes >> 30)}
	for _, d := range inv.Devices {
		if d.Fault == "" {
			k.GPU = strings.ToUpper(d.Platform) + " GPU"
		}
	}
	addr, pin, err := pairAnywhere(ctx, at, k, stdout, stderr)
	if err != nil {
		return err
	}
	s.Authorize(addr, credential, pin)
	if !here && !serviceManager(ctx) {
		here = true
		fmt.Fprintln(stderr, "This computer has no user service manager, so it is lent while this command runs.")
	}
	if here {
		s.Node.Slice, s.Root = "", ""
		if err := s.place(); err != nil {
			return err
		}
		c := exec.CommandContext(ctx, s.Binary(), "join", "--config", s.Config())
		c.Cancel = func() error { return c.Process.Signal(os.Interrupt) }
		c.WaitDelay = 20 * time.Second
		c.Stdout, c.Stderr = io.Discard, io.Discard
		if err := c.Start(); err != nil {
			return err
		}
		gone := make(chan error, 1)
		go func() { gone <- c.Wait() }()
		if err := s.firstWork(ctx, stdout); err != nil {
			return err
		}
		return <-gone
	}
	if err := s.Apply(ctx); err != nil {
		return err
	}
	if runtime.GOOS == "linux" {
		if u, err := user.Current(); err == nil {
			if _, err := os.Stat("/var/lib/systemd/linger/" + u.Username); err != nil && Service(ctx, "loginctl", "enable-linger") != nil {
				fmt.Fprintln(stderr, "It stops when you log out here. To keep it on: sudo loginctl enable-linger "+u.Username)
			}
		}
	}
	return s.firstWork(ctx, stdout)
}

func serviceManager(ctx context.Context) bool {
	if runtime.GOOS != "linux" {
		return true
	}
	return exec.CommandContext(ctx, "systemctl", "--user", "show-environment").Run() == nil
}

// place writes everything Apply does, without a service.
func (s Setup) place() error {
	if err := os.MkdirAll(s.State(), 0o700); err != nil {
		return err
	}
	return errors.Join(s.writeAuthority(), copyBinary(s.Binary()), writeJSON(s.Config(), s.Node))
}

// AttachedSelf is GET /api/attach/self: only the asking machine's own facts.
type AttachedSelf struct {
	Seen     bool `json:"seen"`
	Running  int  `json:"running"`
	Finished int  `json:"finished"`
}

// firstWork waits until this computer has finished its first piece of work,
// or the queue has seen it and has nothing for it.
func (s Setup) firstWork(ctx context.Context, stdout io.Writer) error {
	c, err := client.FromInstalled(s.Config())
	if err != nil {
		return err
	}
	said, idle := false, 0
	for {
		var me AttachedSelf
		if err := c.Call(ctx, http.MethodGet, RouteAttachSelf, nil, &me); err != nil {
			return err
		}
		if me.Seen && !said {
			said = true
			fmt.Fprintln(stdout, "Attached.")
		}
		if me.Finished > 0 {
			fmt.Fprintln(stdout, "First piece of work finished. You can walk away.")
			return nil
		}
		if idle++; me.Running > 0 || !me.Seen {
			idle = 0
		}
		if idle > 50 {
			fmt.Fprintln(stdout, "Nothing is waiting right now. It takes the next work that fits. You can walk away.")
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// pairAnywhere knocks at every queue the network announces, each with its
// own code, and returns the first the owner approves. An impostor can show
// up here, but only learns the code meant for it.
func pairAnywhere(ctx context.Context, at string, k Knock, stdout, stderr io.Writer) (addr, pin string, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct{ addr, pin string }
	won := make(chan result, 1)
	var mu sync.Mutex
	pins := map[string]bool{}
	try := func(origin string) {
		_, pin, err := dialPin(ctx, origin)
		if err != nil {
			return
		}
		mu.Lock()
		known := pins[pin]
		pins[pin] = true
		mu.Unlock()
		if known {
			return
		}
		for ctx.Err() == nil {
			err := pairAt(ctx, origin, pin, k, stdout)
			if err == nil {
				select {
				case won <- result{origin, pin}:
				default:
				}
				return
			}
			var api *contract.APIError
			if !errors.As(err, &api) || api.Status != 410 {
				time.Sleep(time.Second)
			}
		}
	}
	if at != "" {
		go try(at)
	} else {
		go func() {
			for round := 0; ctx.Err() == nil; round++ {
				bctx, stop := context.WithTimeout(ctx, browseFor)
				found, err := discover(bctx)
				if err == nil {
					for o := range found {
						go try(o)
					}
				}
				stop()
				mu.Lock()
				none := len(pins) == 0
				mu.Unlock()
				if none && round == 0 {
					fmt.Fprintln(stderr, "Looking for your computers on this network...")
				}
			}
		}()
	}
	select {
	case r := <-won:
		return r.addr, r.pin, nil
	case <-ctx.Done():
		return "", "", ctx.Err()
	}
}

func dialPin(ctx context.Context, origin string) (net.Addr, string, error) {
	pin := ""
	d := tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true, // the exchange authenticates it
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			if len(raw) == 0 {
				return contract.ErrIdentity
			}
			pin = contract.Fingerprint(raw[0])
			return nil
		}}}
	c, err := d.DialContext(ctx, "tcp", strings.TrimPrefix(origin, "https://"))
	if err != nil {
		return nil, "", err
	}
	defer c.Close()
	return c.RemoteAddr(), pin, nil
}

func postJSON(ctx context.Context, hc *http.Client, url string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	r, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	d := json.NewDecoder(io.LimitReader(r.Body, 1<<16))
	if r.StatusCode != http.StatusOK {
		e := &contract.APIError{}
		_ = d.Decode(e)
		e.Status = r.StatusCode
		return e
	}
	return d.Decode(out)
}

// pairAt shows one code and runs one exchange with the queue at origin.
func pairAt(ctx context.Context, origin, pin string, k Knock, stdout io.Writer) error {
	n, err := rand.Int(rand.Reader, big.NewInt(100_000_000))
	if err != nil {
		return err
	}
	code := fmt.Sprintf("%08d", n)
	k.Select = code[:2]
	// Not package client: its stall watch and retries need a credential the
	// queue already accepts, and a replayed round would burn the code.
	t := contract.PinnedTransport(pin)
	defer t.CloseIdleConnections()
	hc := &http.Client{Transport: t, Timeout: 2 * pairWait}
	call := func(path string, in, out any) error { return postJSON(ctx, hc, origin+path, in, out) }
	var s struct {
		Session string `json:"session"`
	}
	if err := call(RouteAttachKnock, k, &s); err != nil {
		return err
	}
	p, err := newPairing("new", pin, s.Session, code[2:], k)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(stdout)
	fmt.Fprintf(w, "\n    %s %s %s\n\nType this on a computer you already have:  myce attach %s\n\n", code[:2], code[2:5], code[5:], code)
	w.Flush()
	req := pairRequest{Session: s.Session, Commit: p.commit(0)}
	for {
		var out pairReply
		if err := call(RouteAttachPair, req, &out); err != nil {
			return err
		}
		if out.Wait && req.Round == 0 {
			continue
		}
		if req.Round > 0 && !p.opens(req.Round-1, out.Reveal) {
			return errors.New("that queue could not prove the code")
		}
		if req.Round == passkeyBits {
			return nil
		}
		p.theirs = out.Commit
		req = pairRequest{Session: s.Session, Round: req.Round + 1, Reveal: hex.EncodeToString(p.nonce)}
		if req.Round < passkeyBits {
			req.Commit = p.commit(req.Round)
		}
	}
}
