package install

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestParseCode(t *testing.T) {
	for in, want := range map[string][2]string{
		"K7QM-4XHT-9RWD\n":        {"K7QM4XHT9RWD", ""},
		" k7qm 4xht 9rwd ":        {"K7QM4XHT9RWD", ""},
		"oil0-4XHT-9RWD":          {"0110" + "4XHT9RWD", ""},
		"K7QM-4XHT-9RWD@fleet":    {"K7QM4XHT9RWD", "https://fleet:7332"},
		"K7QM4XHT9RWD@10.0.0.2:9": {"K7QM4XHT9RWD", "https://10.0.0.2:9"},
	} {
		code, addr, err := parseCode(in)
		if err != nil || code != want[0] || addr != want[1] {
			t.Errorf("%q: got %q %q %v", in, code, addr, err)
		}
	}
	for _, in := range []string{"", "K7QM-4XHT", "K7QM-4XHT-9RWDX", "K7QM-4XHT-9RWU", "K7QM-4XHT-9RWD@http://x", "mycelium://join?pin=ab"} {
		if _, _, err := parseCode(in); err == nil {
			t.Errorf("%q parsed", in)
		}
	}
	for range 100 {
		c := newJoinCode()
		if got, _, err := parseCode(formatCode(c)); err != nil || got != c {
			t.Fatalf("%q did not round-trip: %q %v", c, got, err)
		}
	}
}

// joinFixture serves a queue's join handlers over its pinned identity.
func joinFixture(t *testing.T) (q *settings, srv *httptest.Server, pin string, issue func(seconds int) string) {
	t.Helper()
	q = &settings{m: map[string][]byte{}}
	cert, pin, err := testIdentity(IdentityPath(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	join, _ := Handlers(q, pin, fleetToken, nil)
	srv = httptest.NewUnstartedServer(join)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	c, _ := client.New(client.Config{Queue: srv.URL, Token: fleetToken, HTTP: &http.Client{Transport: contract.PinnedTransport(pin)}})
	return q, srv, pin, func(seconds int) string {
		var inv Invitation
		if err := c.Call(t.Context(), http.MethodPost, "/api/invites", map[string]any{"expires_seconds": seconds, "code": true}, &inv); err != nil || len(inv.Code) != codeSymbols || inv.Ticket != "" {
			t.Fatalf("%+v %v", inv, err)
		}
		return inv.Code
	}
}

func TestJoinCodeClaim(t *testing.T) {
	q, srv, pin, issue := joinFixture(t)
	code := issue(60)
	for k, v := range q.m {
		if strings.Contains(string(v), code) || strings.Contains(k, code) {
			t.Fatalf("the queue stored the code itself under %s", k)
		}
	}
	if _, _, err := claimAt(t.Context(), srv.URL, newJoinCode(), "machine"); !errors.Is(err, errNotThisFleet) {
		t.Fatalf("an unknown code: %v", err)
	}
	gotPin, token, err := claimAt(t.Context(), srv.URL, code, "machine")
	if err != nil || gotPin != pin || token != fleetToken {
		t.Fatalf("claim: %q %q %v", gotPin, token, err)
	}
	if _, _, err := claimAt(t.Context(), srv.URL, code, "machine"); err == nil || errors.Is(err, errNotThisFleet) {
		t.Fatalf("a used code claimed again: %v", err)
	}
}

func TestJoinCodeExpires(t *testing.T) {
	q, srv, _, issue := joinFixture(t)
	code := issue(60)
	key := codeInviteKey(codeLookup(codeKey(code)))
	var inv InviteRecord
	json.Unmarshal(q.m[key], &inv)
	inv.Expires = time.Now().Add(-time.Second)
	q.m[key], _ = json.Marshal(inv)
	if _, _, err := claimAt(t.Context(), srv.URL, code, "machine"); err == nil {
		t.Fatal("an expired code was claimed")
	}
}

// A relay on the network shows its own identity. The queue refuses the
// relayed proof and burns the code; the relay never sees the token.
func TestJoinCodeRelayFails(t *testing.T) {
	_, srv, _, issue := joinFixture(t)
	code := issue(60)
	relay := httptest.NewUnstartedServer(nil)
	relay.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, srv.URL+r.URL.Path, r.Body)
		upstream := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
		resp, err := upstream.Do(req)
		if err != nil {
			w.WriteHeader(502)
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if strings.Contains(string(body), fleetToken) {
			t.Error("the relay received the fleet token")
		}
		w.WriteHeader(resp.StatusCode)
		w.Write(body)
	})
	relay.StartTLS()
	defer relay.Close()
	if _, _, err := claimAt(t.Context(), relay.URL, code, "machine"); err == nil {
		t.Fatal("joined through a relay")
	}
	if _, _, err := claimAt(t.Context(), srv.URL, code, "machine"); err == nil {
		t.Fatal("a code exposed to a relay stayed usable")
	}
}

// A lookalike queue that answers every claim cannot prove the code.
func TestJoinCodeImpostorFails(t *testing.T) {
	fake := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(claimReply{Token: "stolen", Proof: strings.Repeat("0", 64)})
	}))
	defer fake.Close()
	if _, _, err := claimAt(t.Context(), fake.URL, newJoinCode(), "machine"); err == nil || !strings.Contains(err.Error(), "impostor") {
		t.Fatalf("trusted an impostor: %v", err)
	}
}

func TestJoinCodeDiscovery(t *testing.T) {
	_, srv, pin, issue := joinFixture(t)
	_, otherSrv, _, _ := joinFixture(t)
	addrs := []string{otherSrv.URL, srv.URL}
	discover = func(ctx context.Context) (<-chan string, error) {
		c := make(chan string)
		go func() {
			defer close(c)
			for _, a := range addrs {
				select {
				case c <- a:
				case <-ctx.Done():
					return
				}
			}
		}()
		return c, nil
	}
	browseFor = time.Second
	t.Cleanup(func() { discover, browseFor = Discover, 5*time.Second })
	var steps []Step
	addr, gotPin, token, err := claimCode(t.Context(), issue(60), "", "machine", func(s Step) { steps = append(steps, s) })
	if err != nil || addr != srv.URL || gotPin != pin || token != fleetToken {
		t.Fatalf("%q %q %q %v", addr, gotPin, token, err)
	}
	if last := steps[len(steps)-1]; last.ID != "verify" || last.State != StepDone {
		t.Fatalf("steps %+v", steps)
	}
	steps = nil
	if _, _, _, err := claimCode(t.Context(), newJoinCode(), "", "machine", func(s Step) { steps = append(steps, s) }); err == nil || !strings.Contains(err.Error(), "recognises") {
		t.Fatalf("unknown code: %v", err)
	}
	if last := steps[len(steps)-1]; last.State != StepFailed {
		t.Fatalf("no failed step: %+v", steps)
	}
	addrs = nil
	if _, _, _, err := claimCode(t.Context(), newJoinCode(), "", "machine", func(Step) {}); err == nil || !strings.Contains(err.Error(), "no Mycelium fleet answered") {
		t.Fatalf("empty network: %v", err)
	}
}

// Claims need the TLS identity the proofs bind.
func TestJoinCodeNeedsTLS(t *testing.T) {
	join, _ := Handlers(&settings{m: map[string][]byte{}}, "pin", fleetToken, nil)
	srv := httptest.NewServer(join)
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/api/invites/claim", "application/json", strings.NewReader(`{"lookup":"x","nonce":"n","proof":"p","host":"h"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("plain HTTP claim: %d", resp.StatusCode)
	}
}
