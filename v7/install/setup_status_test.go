package install

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
		version := Version
		connected := true
		switch checks.Add(1) {
		case 1:
			version = "earlier"
		case 2:
			connected = false
		}
		reply(w, contract.CompactStatus{Machines: []contract.CompactMachine{{ID: host, State: "off", Version: version, Connected: connected}}})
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

func TestWaitForWorkerExplainsMissingHeldCheckin(t *testing.T) {
	const host = "held-worker"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reply(w, contract.CompactStatus{Machines: []contract.CompactMachine{{ID: host, Version: Version, State: "off"}}})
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
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var out bytes.Buffer
	err := s.waitForWorker(ctx, &out)
	if err == nil || !strings.Contains(err.Error(), "off for maintenance") || !strings.Contains(err.Error(), "Update the queue") {
		t.Fatalf("held worker: %v, %q", err, out.String())
	}
}
