package install

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
)

func TestWaitForWorkerRequiresCurrentCheckin(t *testing.T) {
	const host = "new-worker"
	var checks atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/status" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		state, version := "idle", Version
		switch checks.Add(1) {
		case 1:
			version = "earlier"
		case 2:
			state = "silent"
		}
		reply(w, contract.CompactStatus{Machines: []contract.CompactMachine{{ID: host, State: state, Version: version}}})
	}))
	defer srv.Close()
	s := Setup{Layout: Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}, Node: contract.NodeConfig{Host: host}}
	s.Authorize(srv.URL, "fixture", "")
	if err := s.writeAuthority(); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(s.Config(), s.Node); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := s.waitForWorker(t.Context(), &out); err != nil || checks.Load() != 3 || !strings.Contains(out.String(), "connected and current") {
		t.Fatalf("check-in after %d reads: %v, %q", checks.Load(), err, out.String())
	}
}
