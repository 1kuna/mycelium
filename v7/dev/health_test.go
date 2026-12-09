//go:build darwin || linux

package dev

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestHealthReportsRefusedSubmitPreflightAfterRestart(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock,
		API: api.Options{Token: "fixture", Local: &contract.CompactLocal{Host: "test-node"}}}
	open := func() (*QueueNode, *client.Client, func()) {
		t.Helper()
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s := httptest.NewServer(n.Handler)
		c, err := client.New(client.Config{Queue: s.URL, Token: cfg.API.Token})
		if err != nil {
			t.Fatal(err)
		}
		return n, c, func() { s.Close(); n.Close() }
	}
	_, c, closeNode := open()
	manifest := contract.FileManifest{"input": {SHA256: strings.Repeat("a", 64), SizeBytes: math.MaxInt64}}
	err := c.Call(ctx, http.MethodPost, "/api/files/preflight", manifest, nil)
	closeNode()
	if err == nil || !strings.Contains(err.Error(), contract.CodeFileStoreCapacity) {
		t.Fatalf("preflight error = %v", err)
	}
	n, c, closeNode := open()
	defer closeNode()
	check := func(want int) {
		t.Helper()
		var out contract.HealthReport
		if err := c.Call(ctx, http.MethodGet, "/api/health", nil, &out); err != nil {
			t.Fatal(err)
		}
		got := 0
		for _, m := range out.Machines {
			if m.ID == "test-node" {
				got = m.Refusals["preflight"]
				if len(m.Missed) != 0 || len(m.Actions) != 1 || m.Actions[0].Requests != 1 || m.Actions[0].Jobs != 0 ||
					m.Actions[0].Action != "Reduce the input or output size to fit above the file-store floor" {
					t.Fatalf("preflight invented a queue job: %+v", m)
				}
			}
		}
		if got != want {
			t.Fatalf("refusals = %d, want %d", got, want)
		}
	}
	check(1)
	clock.Advance(25 * time.Hour)
	if err := n.Queue.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	check(0)
}
