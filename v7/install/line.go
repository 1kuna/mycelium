package install

// The one line that attaches a computer that has never seen Mycelium.
//
//	any computer in it: myce attach     prints the line, then asks yes or no
//	new computer:       curl … | sh -s CODE
//
// The queue serves both the script and myce itself, so nothing has to be
// published anywhere. The line names the queue's key, so curl accepts only
// that queue; the script names each program's SHA-256. The code is the one the
// new computer would otherwise show, chosen on the owner's side instead.

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

const (
	RouteLine    = "/attach"      // unauthenticated, TLS only: the script
	RouteProgram = "/attach/myce" // unauthenticated, TLS only: myce for ?os=&arch=
	RouteDoor    = "/api/attach/door"
)

// Door is where new computers reach this queue.
type Door struct {
	Port int    `json:"port"`
	Key  string `json:"key"`            // for curl --pinnedpubkey
	Host string `json:"host,omitempty"` // bind address, when the hub only listens on one
	// Original is false for a copy of the hub's folder (home.go).
	Original bool `json:"original"`
}

// ServeIdentity is how the queue presents itself to new computers, and the
// keys curl may accept. Myce itself knows the queue by its Ed25519 identity.
// The curl on a Mac can't use that kind of key, and neither can browsers, so
// they get a P-256 key made from the identity: a line already printed still
// works after a restart.
func ServeIdentity(id tls.Certificate) (*tls.Config, string, error) {
	leaf, err := x509.ParseCertificate(id.Certificate[0])
	if err != nil {
		return nil, "", err
	}
	keys := curlKey(leaf.RawSubjectPublicKeyInfo)
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{id}}
	if leaf.PublicKeyAlgorithm != x509.Ed25519 {
		return cfg, keys, nil
	}
	own, ok := id.PrivateKey.(ed25519.PrivateKey)
	if !ok {
		return nil, "", errors.New("the joining identity's key doesn't match its certificate")
	}
	secret, err := hkdf.Key(sha256.New, own.Seed(), nil, "myce attach P-256", 32)
	if err != nil {
		return nil, "", err
	}
	key, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), secret)
	if err != nil { // about one identity in four billion
		return nil, "", err
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, id.PrivateKey)
	if err != nil {
		return nil, "", err
	}
	public, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return nil, "", err
	}
	common := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		if slices.Contains(hello.SignatureSchemes, tls.Ed25519) {
			return nil, nil // cfg itself
		}
		return common, nil
	}
	return cfg, keys + ";" + curlKey(public), nil
}

func curlKey(public []byte) string {
	sum := sha256.Sum256(public)
	return "sha256//" + base64.StdEncoding.EncodeToString(sum[:])
}

// LineHandler serves the script and the program. exe is this queue's own
// binary: a computer of the same kind gets that, others the approved release.
// Installing can replace exe while this runs, so its sum isn't remembered.
func LineHandler(q contract.Queue, door Door, exe, identity, state string) http.Handler {
	here := runtime.GOOS + "/" + runtime.GOARCH
	dir := attachProgramsDir(state)
	local := func(nativeSum string) (map[string]string, string) {
		if state != "" {
			sums, manifest, err := attachChecksumsFor(dir)
			if err == nil && sums[here] == nativeSum {
				return sums, attachGeneration(manifest)
			}
		}
		return map[string]string{here: nativeSum}, ""
	}

	release := func(ctx context.Context) (r Release, err error) {
		raw, err := q.Setting(ctx, contract.SettingRelease)
		if err != nil || len(raw) == 0 {
			return r, err
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			return r, err
		}
		return r, nil
	}
	m := http.NewServeMux()
	m.HandleFunc("GET "+RouteDoor, func(w http.ResponseWriter, _ *http.Request) {
		d := door
		d.Original = IsOriginal(identity)
		reply(w, d)
	})
	m.HandleFunc("GET "+RouteLine, func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || !plainHost.MatchString(r.Host) {
			apiError(w, 403, "attach_needs_tls", "use the line myce attach prints")
			return
		}
		sum, _, err := fileSum(exe)
		if err != nil {
			apiError(w, 500, "request_failed", "the queue cannot read its own program")
			return
		}
		programs, generation := local(sum)
		rel, err := release(r.Context())
		if err == nil && len(rel.Targets) > 0 {
			for _, a := range rel.Manifest.Artifacts {
				if kind := a.OS + "/" + a.Arch; kind != here && a.OS != "windows" {
					programs[kind] = a.SHA256
				}
			}
		}
		w.Header().Set("Content-Type", "text/x-shellscript; charset=utf-8")
		io.WriteString(w, attachScript("https://"+r.Host, programs, generation, err != nil))
	})
	m.HandleFunc("GET "+RouteProgram, func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		goos, arch := query.Get("os"), query.Get("arch")
		want, generation := query.Get("sum"), query.Get("bundle")
		if r.TLS == nil {
			apiError(w, 403, "attach_needs_tls", "use the line myce attach prints")
			return
		}
		if goos+"/"+arch == here {
			http.ServeFile(w, r, exe)
			return
		}
		rel, err := release(r.Context())
		if err == nil && len(rel.Targets) > 0 {
			if a, ok := rel.Manifest.Artifact(goos, arch); ok && (want == "" || want == a.SHA256) {
				serveArtifact(w, r, rel, a)
				return
			}
		}
		if state != "" {
			if generation == "" {
				_, manifest, _ := attachChecksumsFor(dir)
				generation = attachGeneration(manifest)
			}
			if hex64.MatchString(generation) {
				bundle := filepath.Join(dir, generation)
				sums, manifest, manifestErr := attachChecksumsFor(bundle)
				native, _, sumErr := fileSum(exe)
				kind := goos + "/" + arch
				if manifestErr == nil && sumErr == nil && attachGeneration(manifest) == generation &&
					sums[here] == native && sums[kind] != "" && (want == "" || sums[kind] == want) {
					http.ServeFile(w, r, filepath.Join(bundle, programName(kind)))
					return
				}
			}
		}
		if err != nil {
			apiError(w, 500, "request_failed", "the queue could not read its release")
			return
		}
		apiError(w, 404, contract.CodeArtifactUnknown, "this queue has no myce for that computer")
	})
	return m
}

var plainHost = regexp.MustCompile(`^[A-Za-z0-9.:\[\]-]{1,255}$`)

// attachScript gets the right myce for the computer it runs on and starts
// attaching. It is one function, so a cut-off download runs nothing.
func attachScript(origin string, programs map[string]string, generation string, releaseUnreadable bool) string {
	unavailable := "Your hub needs the Mycelium program for $os/$arch before this computer can attach."
	if releaseUnreadable {
		unavailable = "Your hub could not read its release. Check the release on the hub and run the attach line again."
	}
	cases := ""
	kinds := make([]string, 0, len(programs))
	for kind := range programs {
		kinds = append(kinds, kind)
	}
	slices.Sort(kinds)
	for _, kind := range kinds {
		cases += "  " + kind + ") sum=" + programs[kind] + " ;;\n"
	}
	return `# Attaches this computer to the Mycelium at ` + origin + `
set -eu
main() {
os=$(uname -s | tr A-Z a-z); arch=$(uname -m)
case $arch in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; esac
case $os/$arch in
` + cases + `  darwin/amd64) echo "Intel Macs can't attach because Mycelium needs a Mac with Apple silicon or a supported Linux computer." >&2; exit 1 ;;
  linux/amd64|linux/arm64|darwin/arm64) echo "` + unavailable + `" >&2; exit 1 ;;
  *) echo "Mycelium needs Linux or a Mac with Apple silicon and doesn't run on $os/$arch." >&2; exit 1 ;;
esac
dir=$(mktemp -d "$HOME/.myce.XXXXXX"); trap 'rm -rf "$dir"' EXIT; trap 'exit 130' INT TERM
echo "Getting Mycelium from your hub..." >&2
curl -fSk --progress-bar -o "$dir/myce" "` + origin + RouteProgram + `?os=$os&arch=$arch&sum=$sum&bundle=` + generation + `" || {
  echo "Couldn't get it from ` + origin + `. Check that both computers are on the same network, then run the line again." >&2; exit 1; }
got=$( (sha256sum "$dir/myce" 2>/dev/null || shasum -a 256 "$dir/myce") | cut -d ' ' -f 1)
[ "$got" = "$sum" ] || { echo "The download didn't arrive whole. Run the line again." >&2; exit 1; }
chmod 700 "$dir/myce"
"$dir/myce" version >/dev/null 2>&1 || { echo "Your hub's Mycelium program couldn't run. Check that the hub build supports this computer's OS version." >&2; exit 1; }
case ${1-} in [0-9]*) set -- --code "$@" ;; esac
"$dir/myce" attach --queue ` + origin + ` "$@"
}
main "$@"
`
}

// newCode is two digits that pick the waiting computer, then its passkey.
func newCode() (string, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(100_000_000))
	return fmt.Sprintf("%08d", n), err
}

// attachAnother prints the line for a new computer, waits for it to be run
// there and asks the owner once.
func attachAnother(ctx context.Context, c *client.Client, address string, yes bool, stdin io.Reader, stdout io.Writer) error {
	var door Door
	if err := c.Call(ctx, http.MethodGet, RouteDoor, nil, &door); err != nil {
		var api *contract.APIError
		if errors.As(err, &api) && api.Status == http.StatusNotFound {
			return errors.New("your hub runs an older Mycelium that can't add computers this way. Update the hub, then run myce attach again")
		}
		return err
	}
	at, err := hubAddress(c.Queue(), door, address)
	if err != nil {
		return err
	}
	code, err := newCode()
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "Paste this line into a terminal on the new computer:\n\n  curl -fsSk --pinnedpubkey '%s' https://%s%s | sh -s %s\n\nWaiting for it. Ctrl-C stops.\n",
		door.Key, at, RouteLine, code)
	in := bufio.NewReader(stdin)
	for {
		var waiting []pendingComputer
		if err := c.Call(ctx, http.MethodGet, routeAttachPending, nil, &waiting); err != nil {
			return err
		}
		if i := slices.IndexFunc(waiting, func(w pendingComputer) bool { return w.Select == code[:2] }); i >= 0 {
			w := waiting[i]
			fmt.Fprintln(stdout)
			return approveOne(ctx, c, code, w, yes, in, stdout)
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
}

// approveOne asks the owner about one waiting computer and tells the queue.
func approveOne(ctx context.Context, c *client.Client, code string, w pendingComputer, yes bool, in *bufio.Reader, stdout io.Writer) error {
	req := map[string]any{"code": code, "session": w.Session}
	if !yes {
		fmt.Fprintf(stdout, "%s\nAttach it? [Y/n] ", w.Computer)
		answer, err := in.ReadString('\n')
		if err != nil {
			return errors.New("not attached: nobody answered. Use myce attach --yes to attach without asking")
		}
		switch strings.ToLower(strings.TrimSpace(answer)) {
		case "", "y", "yes":
		default:
			req["no"] = true
			if err := c.Call(ctx, http.MethodPost, routeAttachApprove, req, nil); err != nil {
				return err
			}
			return errors.New("not attached")
		}
	}
	var out map[string]string
	if err := c.Call(ctx, http.MethodPost, routeAttachApprove, req, &out); err != nil {
		return err
	}
	_, err := fmt.Fprintf(stdout, "Attached: %s. See it work: %s watch\n", out["attached"], commandHere())
	return err
}

// hubAddress is where another computer reaches the queue: where this one does,
// or on the hub itself, its own address and joining port.
func hubAddress(queue string, door Door, address string) (string, error) {
	port := strconv.Itoa(door.Port)
	if address != "" {
		host := strings.TrimPrefix(strings.TrimSuffix(address, "]"), "[")
		if !plainHost.MatchString(host) || isLoopback(host) || net.ParseIP(host).IsUnspecified() ||
			strings.ContainsAny(host, "[]") || strings.Contains(host, ":") && net.ParseIP(host) == nil {
			return "", errors.New("--address needs a hub hostname or IP address the new computer can reach")
		}
		return net.JoinHostPort(host, port), nil
	}
	u, err := url.Parse(queue)
	if err != nil {
		return "", err
	}
	host := u.Hostname()
	if !isLoopback(host) && u.Scheme == "https" && u.Port() != "" {
		// This client already reached the joining API on this endpoint.
		return u.Host, nil
	}
	bind := net.ParseIP(door.Host)
	if door.Host != "" && !bind.IsUnspecified() {
		if isLoopback(door.Host) {
			return "", errors.New("the hub's joining port only listens on this computer; set the queue's --joining-listen to an address other computers can reach")
		}
		return net.JoinHostPort(door.Host, port), nil
	}
	ipv4Only := bind != nil && bind.To4() != nil
	if ip := net.ParseIP(host); host != "" && !isLoopback(host) && !ip.IsUnspecified() &&
		(!ipv4Only || ip == nil || ip.To4() != nil) {
		return net.JoinHostPort(host, port), nil
	}
	addrs, err := connectedAddresses(ipv4Only)
	if err != nil {
		return "", fmt.Errorf("couldn't list this hub's network addresses; use myce attach --address HOST: %w", err)
	}
	switch len(addrs) {
	case 0:
		return "", errors.New("no network address found for this hub; connect it to the new computer's network or use myce attach --address HOST")
	case 1:
		return net.JoinHostPort(addrs[0], port), nil
	default:
		return "", fmt.Errorf("the hub has several network addresses: %s. Run myce attach --address HOST with the one the new computer can reach", strings.Join(addrs, ", "))
	}
}

// A route to the internet says nothing about which interface shares the
// newcomer's network. Inspect live interfaces and let the owner resolve ties.
func connectedAddresses(ipv4Only bool) ([]string, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var hosts []string
	for _, iface := range ifaces {
		if iface.Flags&(net.FlagUp|net.FlagLoopback) != net.FlagUp {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			return nil, err
		}
		hosts = append(hosts, interfaceAddresses(addrs, ipv4Only)...)
	}
	slices.Sort(hosts)
	return slices.Compact(hosts), nil
}

func interfaceAddresses(addrs []net.Addr, ipv4Only bool) []string {
	var ipv4, ipv6 []string
	for _, addr := range addrs {
		ip, _, err := net.ParseCIDR(addr.String())
		if err != nil {
			continue
		}
		if ip.To4() != nil && (ip.IsGlobalUnicast() || ip.IsLinkLocalUnicast()) {
			ipv4 = append(ipv4, ip.String())
		} else if ip.To4() == nil && ip.IsGlobalUnicast() {
			ipv6 = append(ipv6, ip.String())
		}
	}
	if len(ipv4) > 0 || ipv4Only {
		return ipv4
	}
	return ipv6
}

// isMember says whether this computer is already in, so that myce attach
// here means adding another one.
func isMember(ctx context.Context) bool {
	l, err := localLayout("", "worker")
	if err != nil {
		return false
	}
	if prev, err := readPrevious(l.Config()); err == nil && prev.Queue != "" {
		return !prev.Attached || !detached(ctx, l)
	}
	l.Role = "queue"
	_, err = os.Stat(l.Config())
	return err == nil
}

// commandHere is how to run the installed myce from this shell: a Mac doesn't
// look in ~/.local/bin by itself.
func commandHere() string {
	l, err := localLayout("", "worker")
	if err != nil {
		return "myce"
	}
	if found, err := exec.LookPath("myce"); err == nil && sameFile(found, l.Command()) {
		return "myce"
	}
	if _, err := os.Stat(l.Command()); err == nil {
		return "~/.local/bin/myce"
	}
	return "myce"
}

func sameFile(a, b string) bool {
	x, err := os.Stat(a)
	y, err2 := os.Stat(b)
	return err == nil && err2 == nil && os.SameFile(x, y)
}
