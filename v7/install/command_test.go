package install

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
)

func TestCommandInstallRoutes(t *testing.T) {
	mux := http.NewServeMux()
	var mu sync.Mutex
	pending := map[string]command.Op{
		contract.RouteInvite:     command.Invite,
		contract.RouteRedeem:     command.Redeem,
		contract.RouteReleaseSet: command.SetRelease,
	}
	var replicated atomic.Bool
	replicated.Store(true)
	mux.HandleFunc(contract.RoutePing, func(w http.ResponseWriter, _ *http.Request) {
		ping := map[string]any{"version": 1}
		if replicated.Load() {
			ping["cluster"] = contract.QueueCluster{Cluster: "0123456789abcdef0123456789abcdef", SealKey: make([]byte, 32)}
		}
		json.NewEncoder(w).Encode(ping)
	})
	mux.HandleFunc(contract.RouteCheckin, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"seal":{"cluster":"0123456789abcdef0123456789abcdef"}}`)
	})
	for route, want := range pending {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			var original, spool bytes.Buffer
			r.Body = io.NopCloser(io.TeeReader(r.Body, &original))
			in, err := command.CaptureHTTP(&spool, r.Pattern, r, 0, "")
			if err != nil || in.Op != want || original.Len() == 0 || !bytes.Equal(original.Bytes(), spool.Bytes()) {
				t.Errorf("%s capture: got op %d, want %d: %v", route, in.Op, want, err)
			}
			mu.Lock()
			delete(pending, route)
			mu.Unlock()
			io.WriteString(w, `{"ticket":"ticket","code":"K7QM4XHT9RWD","fingerprint":"pin","token":"fixture"}`)
		})
	}
	server := httptest.NewServer(mux)
	defer server.Close()
	t.Setenv(contract.EnvQueue, server.URL)
	t.Setenv(contract.EnvToken, "fixture")
	t.Setenv(contract.EnvJoin, "")
	ctx := t.Context()
	if err := inviteCmd(ctx, []string{"--app", "--queue", "https://queue.example"}, io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	join := httptest.NewTLSServer(mux)
	defer join.Close()
	if _, err := redeemAt(ctx, join.URL, contract.Fingerprint(join.Certificate().Raw), "ticket", "worker"); err != nil {
		t.Fatal(err)
	}

	pub, key := publisherKeys(t)
	signed, err := Sign(manifest("v7.0.0"), key)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	release, public := filepath.Join(dir, "release.json"), filepath.Join(dir, "public.pem")
	if err := os.WriteFile(release, signed, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(public, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"--release-manifest", release, "--release-key", public, "--release-url", "https://releases.example/v7.0.0", "--standalone-only"}
	var verified bytes.Buffer
	verify := append(append([]string{}, args...), "--verify-only", "--config", filepath.Join(dir, "missing.json"))
	if err := approveCmd(ctx, verify, &verified, io.Discard); err != nil || !strings.Contains(verified.String(), "v7.0.0") {
		t.Fatalf("offline verification: %q, %v", &verified, err)
	}
	if err := approveCmd(ctx, args, io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "mixed-version voter upgrade path") {
		t.Fatalf("replicated queue approval: %v", err)
	}
	mu.Lock()
	_, waiting := pending[contract.RouteReleaseSet]
	mu.Unlock()
	if !waiting {
		t.Fatal("approval was sent to a replicated queue")
	}
	replicated.Store(false)
	if err := approveCmd(ctx, args, io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(pending) != 0 {
		t.Fatalf("missing install requests: %v", pending)
	}
}
