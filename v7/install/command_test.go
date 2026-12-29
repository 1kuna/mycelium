package install

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"mycelium/v7/contract"
)

func TestPersonalHelpListsDiscovery(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, flag := range []string{"--help", "-h"} {
		var out, stderr bytes.Buffer
		if code := Main([]string{"personal", flag}, &out, &stderr); code != 0 || !strings.Contains(out.String(), "join|move|discover") {
			t.Fatalf("personal %s exited %d, stdout %q, stderr %q", flag, code, &out, &stderr)
		}
	}
}

func TestInstallCommandRoutes(t *testing.T) {
	mux := http.NewServeMux()
	var mu sync.Mutex
	pending := map[string]bool{
		contract.RouteInvite:     true,
		contract.RouteRedeem:     true,
		contract.RouteReleaseSet: true,
	}
	for route := range pending {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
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
	args := []string{"--release-manifest", release, "--release-key", public, "--release-url", "https://releases.example/v7.0.0"}
	var verified bytes.Buffer
	verify := append(append([]string{}, args...), "--verify-only", "--config", filepath.Join(dir, "missing.json"))
	if err := approveCmd(ctx, verify, &verified, io.Discard); err != nil || !strings.Contains(verified.String(), "v7.0.0") {
		t.Fatalf("offline verification: %q, %v", &verified, err)
	}
	if err := approveCmd(ctx, args, io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(pending) != 0 {
		t.Fatalf("missing install requests: %v", pending)
	}
}
