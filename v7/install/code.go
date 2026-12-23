package install

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// A join code is twelve Crockford base32 symbols (60 random bits), shown as
// XXXX-XXXX-XXXX, optionally followed by @HOST[:PORT] when the new machine
// cannot find the queue on its local network.
//
// The code replaces both the pin and the ticket of an app invite. Neither
// side reveals the code: the client proves it with an HMAC bound to the TLS
// identity it actually reached, and the queue answers with an HMAC bound to
// the same identity and the token it hands out. A relay presents a different
// identity, so its proofs fail; a lookalike queue cannot answer without the
// code. A proof message is an offline guessing oracle for 60 bits, which
// cannot be searched before the code expires (an hour at most); a correct
// lookup with a wrong proof burns the invite.
const (
	codeSymbols  = 12
	codeAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	codeDomain   = "mycelium join code v1"
)

var errCodeFormat = errors.New("enter the 12-character join code from myce invite --app")

// newJoinCode draws a fresh code.
func newJoinCode() string {
	var b [codeSymbols]byte
	rand.Read(b[:])
	for i := range b {
		b[i] = codeAlphabet[b[i]&31]
	}
	return string(b[:])
}

// formatCode groups a canonical code for people.
func formatCode(code string) string {
	return code[:4] + "-" + code[4:8] + "-" + code[8:]
}

// parseCode reads what a person typed: any case, dashes and spaces ignored,
// the usual look-alikes folded (O→0, I and L→1). addr is the https origin
// after @, or "" to discover the queue.
func parseCode(in string) (code, addr string, err error) {
	in = strings.TrimSpace(in)
	if len(in) > 512 {
		return "", "", errCodeFormat
	}
	body, host, found := strings.Cut(in, "@")
	var b strings.Builder
	for _, r := range strings.ToUpper(body) {
		switch r {
		case '-', ' ', '\t':
			continue
		case 'O':
			r = '0'
		case 'I', 'L':
			r = '1'
		}
		if !strings.ContainsRune(codeAlphabet, r) {
			return "", "", errCodeFormat
		}
		b.WriteRune(r)
	}
	if b.Len() != codeSymbols {
		return "", "", errCodeFormat
	}
	if found {
		if addr, err = codeOrigin(host); err != nil {
			return "", "", err
		}
	}
	return b.String(), addr, nil
}

// readCode reads one typed code line from in.
func readCode(in io.Reader) (code, addr string, err error) {
	line, readErr := bufio.NewReader(io.LimitReader(in, 513)).ReadString('\n')
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return "", "", errCodeFormat
	}
	return parseCode(line)
}

// codeOrigin turns HOST, HOST:PORT or an https origin into an https origin
// on the default joining port.
func codeOrigin(host string) (string, error) {
	host = strings.TrimSpace(host)
	if !strings.Contains(host, "://") {
		host = "https://" + host
	}
	u, err := url.Parse(host)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" {
		return "", errors.New("the address after @ must be a host or host:port")
	}
	port := u.Port()
	if port == "" {
		port = "7332"
	}
	return "https://" + net.JoinHostPort(u.Hostname(), port), nil
}

// codeTag appends an @HOST:PORT suffix for an explicit joining origin.
func codeTag(code, origin string) string {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return formatCode(code)
	}
	return formatCode(code) + "@" + u.Host
}

func codeKey(code string) []byte {
	sum := sha256.Sum256([]byte(codeDomain + "\x00" + code))
	return sum[:]
}

func codeMAC(key []byte, parts ...string) string {
	m := hmac.New(sha256.New, key)
	for _, p := range parts {
		m.Write([]byte(p))
		m.Write([]byte{0})
	}
	return hex.EncodeToString(m.Sum(nil))
}

// codeLookup names the stored invite without revealing the code.
func codeLookup(key []byte) string { return codeMAC(key, "lookup") }

func codeInviteKey(lookup string) string { return "invite/code/" + lookup }

func clientProof(key []byte, pin, nonce, host string) string {
	return codeMAC(key, "client", pin, nonce, host)
}

func serverProof(key []byte, pin, nonce, token string) string {
	return codeMAC(key, "server", pin, nonce, token)
}

// claimRequest is the body of POST /api/invites/claim.
type claimRequest struct {
	Lookup string `json:"lookup"`
	Nonce  string `json:"nonce"`
	Proof  string `json:"proof"`
	Host   string `json:"host"`
}

type claimReply struct {
	Token string `json:"token"`
	Proof string `json:"proof"`
}

// errNotThisFleet: the queue at an address holds no invite for this code.
var errNotThisFleet = errors.New("this queue holds no invite for the code")

// claimAt redeems a code at one https origin. It learns the queue's TLS
// identity from the connection and trusts it only once the queue proves the
// code bound to that identity. It returns the pin to keep.
func claimAt(ctx context.Context, origin, code, host string) (pin, token string, err error) {
	var mu sync.Mutex
	seen := ""
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DisableKeepAlives = true
	t.TLSClientConfig = &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // the code proofs below authenticate the identity
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			if len(raw) == 0 {
				return errors.New("tls identity: no certificate")
			}
			mu.Lock()
			defer mu.Unlock()
			if seen != "" && seen != contract.Fingerprint(raw[0]) {
				return contract.ErrIdentity
			}
			seen = contract.Fingerprint(raw[0])
			return nil
		},
	}
	// The fingerprint is bound into the proof, so open the connection
	// before computing it.
	conn, err := (&tls.Dialer{Config: t.TLSClientConfig}).DialContext(ctx, "tcp", strings.TrimPrefix(origin, "https://"))
	if err != nil {
		return "", "", err
	}
	conn.Close()
	mu.Lock()
	pin = seen
	mu.Unlock()
	key := codeKey(code)
	var n [32]byte
	rand.Read(n[:])
	nonce := hex.EncodeToString(n[:])
	c, err := client.New(client.Config{Queue: origin, HTTP: &http.Client{Transport: t}})
	if err != nil {
		return "", "", err
	}
	var r claimReply
	err = c.Call(ctx, http.MethodPost, "/api/invites/claim",
		claimRequest{Lookup: codeLookup(key), Nonce: nonce, Proof: clientProof(key, pin, nonce, host), Host: host}, &r)
	var api *contract.APIError
	if errors.As(err, &api) && api.Code == "invite_unknown" {
		return "", "", errNotThisFleet
	}
	if err != nil {
		return "", "", err
	}
	if !hmac.Equal([]byte(r.Proof), []byte(serverProof(key, pin, nonce, r.Token))) || r.Token == "" {
		return "", "", errors.New("the queue could not prove it issued this code; it may be an impostor on this network")
	}
	return pin, r.Token, nil
}

// claimCode finds the queue that issued code and redeems it. With an
// explicit origin it asks only there; otherwise it asks each queue the local
// network announces. step reports "find" and "verify" progress.
func claimCode(ctx context.Context, code, origin, host string, report func(Step)) (addr, pin, token string, err error) {
	current := ""
	step := func(s Step) {
		current = s.ID
		report(s)
	}
	defer func() {
		if err != nil && current != "" {
			err = plainReach(err)
			report(Step{ID: current, State: StepFailed, Detail: err.Error()})
		}
	}()
	if origin != "" {
		step(Step{ID: "find", State: StepDone, Detail: origin})
		step(Step{ID: "verify", State: StepRunning})
		pin, token, err = claimAt(ctx, origin, code, host)
		if errors.Is(err, errNotThisFleet) {
			err = errors.New("the queue does not recognise this code: it may be mistyped, used or expired")
		}
		if err == nil {
			step(Step{ID: "verify", State: StepDone})
		}
		return origin, pin, token, err
	}
	step(Step{ID: "find", State: StepRunning, Detail: "Looking for a Mycelium fleet on this network"})
	dctx, cancel := context.WithTimeout(ctx, browseFor)
	defer cancel()
	found, derr := discover(dctx)
	if derr != nil {
		return "", "", "", fmt.Errorf("local network discovery failed: %w", derr)
	}
	tried, failures := map[string]bool{}, []error{}
	for a := range found {
		if tried[a] {
			continue
		}
		tried[a] = true
		step(Step{ID: "find", State: StepDone, Detail: a})
		step(Step{ID: "verify", State: StepRunning})
		pin, token, err := claimAt(ctx, a, code, host)
		if err == nil {
			step(Step{ID: "verify", State: StepDone})
			return a, pin, token, nil
		}
		step(Step{ID: "find", State: StepRunning, Detail: "Looking for a Mycelium fleet on this network"})
		if !errors.Is(err, errNotThisFleet) {
			failures = append(failures, fmt.Errorf("%s: %w", a, err))
		}
	}
	if err := ctx.Err(); err != nil {
		return "", "", "", err
	}
	if len(tried) == 0 {
		return "", "", "", errors.New("no Mycelium fleet answered on this network; join from the fleet's network, or ask for a code with an address (myce invite --app --queue HOST)")
	}
	if len(failures) > 0 {
		return "", "", "", errors.Join(failures...)
	}
	return "", "", "", errors.New("no fleet on this network recognises this code: it may be mistyped, used or expired")
}

// plainReach puts a failed connection in the owner's words.
func plainReach(err error) error {
	var dial *net.OpError
	switch {
	case !errors.As(err, &dial):
		return err
	case runtime.GOOS == "darwin" && errors.Is(err, syscall.EHOSTUNREACH):
		return errors.New("macOS is blocking the local network: allow Mycelium in System Settings > Privacy & Security > Local Network, then try again")
	}
	return fmt.Errorf("could not reach the fleet at %s: check that it is running and that this machine is on its network", dial.Addr)
}

// discoverFleet prints "found" when a queue answers on the local network
// within a few seconds, else "none", so an app can ask only for the code.
func discoverFleet(ctx context.Context, out io.Writer) error {
	browse, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	found, err := discover(browse)
	if err != nil {
		return err
	}
	for range found {
		_, err = fmt.Fprintln(out, "found")
		return err
	}
	_, err = fmt.Fprintln(out, "none")
	return err
}
