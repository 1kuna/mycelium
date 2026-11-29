package myce

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestJoiningListenPersistsAndFallsBack(t *testing.T) {
	for _, installed := range []bool{false, true} {
		t.Run(fmt.Sprintf("installed=%t", installed), func(t *testing.T) {
			dir := t.TempDir()
			configPath := ""
			if installed {
				c, err := PlanInstall("queue", dir, "", dir, "http://queue.invalid", "queue", Detection{OS: "linux"})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Dir(c.Config), 0700); err != nil {
					t.Fatal(err)
				}
				data, err := json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(c.Config, data, 0600); err != nil {
					t.Fatal(err)
				}
				configPath = c.Config
			}
			queue := &net.TCPAddr{IP: net.ParseIP("127.0.0.1")}
			listen := func(bind string) (net.Listener, error) { return net.Listen("tcp", bind) }
			warnings := 0
			warn := func(format string, args ...any) {
				warnings++
				if !strings.Contains(format, "Saved TLS joining port is busy") {
					t.Error("missing actionable port warning")
				}
			}
			first, err := ListenJoining(queue, "", configPath, dir, listen, warn)
			if err != nil {
				t.Fatal(err)
			}
			address := first.Addr().String()
			first.Close()
			restarted, err := ListenJoining(queue, "", configPath, dir, listen, warn)
			if err != nil {
				t.Fatal(err)
			}
			defer restarted.Close()
			if restarted.Addr().String() != address || warnings != 0 {
				t.Fatal("foreground restart lost its saved joining port")
			}
			if occupied, err := ListenJoining(queue, address, configPath, dir, listen, warn); err == nil {
				occupied.Close()
				t.Fatal("explicit busy bind silently fell back")
			}
			fallback, err := ListenJoining(queue, "", configPath, dir, listen, warn)
			if err != nil {
				t.Fatal(err)
			}
			newAddress := fallback.Addr().String()
			fallback.Close()
			if newAddress == address || warnings != 1 {
				t.Fatal("saved busy bind did not fall back with a warning")
			}
			again, err := ListenJoining(queue, "", configPath, dir, listen, warn)
			if err != nil {
				t.Fatal(err)
			}
			defer again.Close()
			if again.Addr().String() != newAddress {
				t.Fatal("fallback port was not saved")
			}
			explicit, err := ListenJoining(queue, "127.0.0.1:0", configPath, dir, listen, warn)
			if err != nil {
				t.Fatal("explicit bind did not override saved port", err)
			}
			explicit.Close()
		})
	}
}

type fakeDiscovery struct {
	addresses []string
	err       error
	calls     int
}

func (d *fakeDiscovery) Browse(context.Context) ([]string, error) {
	d.calls++
	return d.addresses, d.err
}
func joiningTestServer(t *testing.T, handler http.Handler) (*httptest.Server, Invitation) {
	t.Helper()
	identity, err := LoadJoiningIdentity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cert, err := identity.TLS()
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	t.Cleanup(server.Close)
	return server, Invitation{Version: 1, Token: "throwaway-test-only", Fingerprint: identity.Fingerprint(), Address: server.URL}
}
func TestJoiningAuthenticatesBeforeSendingCredential(t *testing.T) {
	var received atomic.Int32
	evil, _ := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { received.Add(1) }))
	good, invitation := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer throwaway-test-only" {
			t.Error("missing credential")
			w.WriteHeader(401)
		}
	}))
	d := &fakeDiscovery{addresses: []string{evil.URL, good.URL}}
	invitation.Address = ""
	client, err := ResolveJoining(context.Background(), invitation, "", d)
	if err != nil || client.URL != good.URL || received.Load() != 0 {
		t.Fatalf("selection=%s err=%v untrusted requests=%d", client.URL, err, received.Load())
	}
	client.HTTP.CloseIdleConnections()
	d = &fakeDiscovery{addresses: []string{evil.URL}}
	if _, err = ResolveJoining(context.Background(), invitation, "", d); err == nil {
		t.Fatal("untrusted discovery admitted")
	}
	if received.Load() != 0 {
		t.Fatal("credential leaked to impersonating endpoint")
	}
}

// A worker repointed at its own host's member keeps using it, even when
// discovery lists other members that serve the same fleet identity.
func TestJoiningPrefersSavedLocalMember(t *testing.T) {
	identity, err := LoadJoiningIdentity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cert, err := identity.TLS()
	if err != nil {
		t.Fatal(err)
	}
	member := func() *httptest.Server {
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
		server.Config.ErrorLog = log.New(io.Discard, "", 0)
		server.StartTLS()
		t.Cleanup(server.Close)
		return server
	}
	other, local := member(), member()
	i := Invitation{Version: 1, Token: "throwaway-test-only", Fingerprint: identity.Fingerprint(), Address: local.URL}
	d := &fakeDiscovery{addresses: []string{other.URL}}
	c, err := ResolveJoining(context.Background(), i, "", d)
	if err != nil || c.URL != local.URL || d.calls != 0 {
		t.Fatalf("selected %s (discovery calls %d): %v", c.URL, d.calls, err)
	}
	c.HTTP.CloseIdleConnections()
	local.Close()
	if c, err = ResolveJoining(context.Background(), i, "", d); err != nil || c.URL != other.URL {
		t.Fatalf("no discovery fallback when the local member is down: %s, %v", c.URL, err)
	}
	c.HTTP.CloseIdleConnections()
}

func TestJoiningFallbackExplicitAndWrongCredential(t *testing.T) {
	server, i := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer throwaway-test-only" {
			w.WriteHeader(401)
		}
	}))
	// A DNS hostname exercises the normal parallel path, rather than the
	// special preference for this machine's own loopback member.
	i.Address = strings.Replace(i.Address, "127.0.0.1", "localhost", 1)
	for _, d := range []*fakeDiscovery{{}, {err: errors.New("multicast blocked")}, {addresses: []string{"http://untrusted.invalid"}}} {
		c, err := ResolveJoining(context.Background(), i, "", d)
		if err != nil || c.URL != i.Address {
			t.Fatal(c.URL, err)
		}
		c.HTTP.CloseIdleConnections()
	}
	d := &fakeDiscovery{}
	c, err := ResolveJoining(context.Background(), i, server.URL, d)
	if err != nil || d.calls != 0 {
		t.Fatal(err, d.calls)
	}
	c.HTTP.CloseIdleConnections()
	i.Token = "wrong"
	if _, err = ResolveJoining(context.Background(), i, "", d); err == nil {
		t.Fatal("wrong credential accepted")
	}
	i.Token = ""
	if _, err = ResolveJoining(context.Background(), i, "", d); err == nil {
		t.Fatal("discovery granted trust")
	}
}
func TestJoiningNeverFollowsRedirects(t *testing.T) {
	var leaked atomic.Bool
	evil := workerTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked.Store(true) }))
	defer evil.Close()
	_, i := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, evil.URL, 307) }))
	if _, err := ResolveJoining(context.Background(), i, "", &fakeDiscovery{}); err == nil || leaked.Load() {
		t.Fatal("redirect admitted or followed")
	}
}
func TestInvitationPrivacyAndIdentityPersistence(t *testing.T) {
	dir := t.TempDir()
	a, err := LoadJoiningIdentity(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := LoadJoiningIdentity(dir)
	if err != nil || a.Fingerprint() != b.Fingerprint() {
		t.Fatal("identity changed", err)
	}
	path := filepath.Join(dir, "invite.json")
	i := Invitation{Version: 1, Fingerprint: a.Fingerprint(), Token: "private-test-only"}
	if err = WriteInvitation(path, i); err != nil {
		t.Fatal(err)
	}
	got, err := ReadInvitation(path)
	if err != nil || got != i {
		t.Fatal("invitation roundtrip", err)
	}
	if err = os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = ReadInvitation(path); err == nil {
		t.Fatal("publicly readable invitation accepted")
	}
	if err = os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(dir, "alias")
	if err = os.Symlink(path, alias); err != nil {
		t.Fatal(err)
	}
	if _, err = ReadInvitation(alias); err == nil {
		t.Fatal("symlink invitation accepted")
	}
	for _, address := range []string{"http://example.invalid", "https://user:secret@example.invalid", "https://example.invalid/?token=secret"} {
		if _, err = i.Client(address); err == nil {
			t.Fatal("unsafe endpoint accepted")
		}
	}
}
func TestProfileCheckinAndPersistence(t *testing.T) {
	q, _ := fixture(t)
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	m := machine("profile-test", "fake")
	m.CapabilityProfile = &CapabilityProfile{Version: 0, OS: "linux", Arch: "amd64", Onboarding: "hardware-facts-only; throughput pending", MemoryLayout: "unified", SystemMemoryBytes: 16 << 30, LogicalCPUs: 8, RecordedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	var reply Reply
	if err := (Client{URL: server.URL, Token: "test"}).Call(context.Background(), "POST", "/api/workers/checkin", Checkin{AttemptProtocol: keyedAttemptProtocol, Machine: m, Fresh: true}, &reply); err != nil {
		t.Fatal(err)
	}
	var snapshot Snapshot
	if err := (Client{URL: server.URL, Token: "test"}).Call(context.Background(), "GET", "/api/status?view=snapshot", nil, &snapshot); err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Machines) != 1 || snapshot.Machines[0].CapabilityProfile == nil || !strings.Contains(snapshot.Machines[0].CapabilityProfile.Summary(), "unified") {
		t.Fatal("profile missing from status")
	}
}

func TestJoiningSavedAddressBypassesStalledDiscovery(t *testing.T) {
	_, invitation := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer throwaway-test-only" {
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	invitation.Address = strings.Replace(invitation.Address, "127.0.0.1", "localhost", 1)
	browsed := make(chan struct{})
	discovery := workerJoiningDiscoveryFunc(func(ctx context.Context) ([]string, error) {
		close(browsed)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	c, err := ResolveJoining(ctx, invitation, "", discovery)
	if err != nil {
		t.Fatalf("saved address waited for discovery: %v", err)
	}
	defer c.HTTP.CloseIdleConnections()
	if c.URL != invitation.Address {
		t.Fatal("worker did not select the verified saved address")
	}
	select {
	case <-browsed:
	case <-ctx.Done():
		t.Fatal("saved address suppressed the independent mDNS path")
	}
}

func TestJoiningWorkerRejectsChangedIdentityAtSavedAddress(t *testing.T) {
	var requests atomic.Int32
	foreign, _ := joiningTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	_, invitation := joiningTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	invitation.Address = strings.Replace(foreign.URL, "127.0.0.1", "localhost", 1)
	path := filepath.Join(t.TempDir(), "joining.json")
	if err := WriteInvitation(path, invitation); err != nil {
		t.Fatal(err)
	}
	_, err := ResolveJoiningWorker(t.Context(), invitation, path, "", &fakeDiscovery{})
	if err == nil || !strings.Contains(err.Error(), "identity verification rejected") || requests.Load() != 0 {
		t.Fatalf("saved address did not enforce its pin, requests=%d error=%v", requests.Load(), err)
	}
	got, err := ReadInvitation(path)
	if err != nil || got != invitation {
		t.Fatal("identity refusal changed the saved authority", err)
	}
}

func TestJoiningSavesDirectAddressForVerifiedLocalName(t *testing.T) {
	for _, requireHost := range []bool{false, true} {
		t.Run(fmt.Sprintf("require-host=%t", requireHost), func(t *testing.T) {
			server, invitation := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer throwaway-test-only" {
					w.WriteHeader(http.StatusUnauthorized)
				} else if requireHost && !strings.HasPrefix(r.Host, "queue-fixture.local:") {
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			name := strings.Replace(server.URL, "127.0.0.1", "queue-fixture.local", 1)
			c, err := invitation.Client(name)
			if err != nil {
				t.Fatal(err)
			}
			c.HTTP.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
			}
			verified, err := probeJoiningOrigin(t.Context(), c)
			want := server.URL
			if requireHost {
				want = name
			}
			if err != nil || verified.URL != want {
				t.Fatalf("authenticated .local probe selected %s, want %s: %v", verified.URL, want, err)
			}
		})
	}
}
