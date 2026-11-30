package main

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"mycelium/internal/myce"
)

func TestStatusShowsJoinedWorkerLocalNetworkBlock(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("the LaunchAgent consent hint is macOS-specific")
	}
	for _, name := range []string{"MYCE_TOKEN", "MYCE_QUEUE", "MYCE_PROJECT_TOKEN_FILE"} {
		t.Setenv(name, "")
	}
	path := filepath.Join(t.TempDir(), "joining.json")
	// Use a different TLS identity so status cannot depend on a successful queue response.
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	i := myce.Invitation{Version: 1, Address: server.URL,
		Fingerprint: strings.Repeat("a", 64), Token: "test-only"}
	if err := myce.WriteInvitation(path, i); err != nil {
		t.Fatal(err)
	}
	network := myce.NewJoiningNetworkStatus(path)
	network.Observe(syscall.EHOSTUNREACH)
	t.Cleanup(func() { network.Observe(nil) })
	args := []string{"status", "--json", "--joining-file", path}
	out, stderr, err := captureUsageOutput(t, args)
	if err == nil || out != "" || !strings.Contains(stderr, myce.JoiningLocalNetworkHint) {
		t.Fatalf("offline status stdout=%q stderr=%q err=%v", out, stderr, err)
	}
	network.Observe(nil)
	_, stderr, _ = captureUsageOutput(t, args)
	if strings.Contains(stderr, myce.JoiningLocalNetworkHint) {
		t.Fatal("status still reported the cleared block")
	}
}
