//go:build darwin || linux

package dev

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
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

func TestStatusClearsSilentWorkerAfterCheckin(t *testing.T) {
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, API: api.Options{Token: "t"}}
	open := func() (*QueueNode, func()) {
		t.Helper()
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		closeQueue := sync.OnceFunc(func() {
			if err := n.Close(); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(closeQueue)
		return n, closeQueue
	}
	n, closeQueue := open()
	inv := contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}}
	checkin := func() time.Duration {
		t.Helper()
		reply, err := n.Queue.Checkin(t.Context(), contract.Checkin{
			Machine: "m1", Session: "session", Inventory: &inv, Sample: contract.Sample{At: clock.Now()},
		})
		if err != nil {
			t.Fatal(err)
		}
		return reply.Period
	}
	status := func(fresh, silent bool) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/api/status?sections=machines,alerts", nil)
		r.Header.Set("Authorization", "Bearer t")
		w := httptest.NewRecorder()
		n.Handler.ServeHTTP(w, r)
		var report struct {
			Machines []struct{ Fresh, Silent bool }
			Alerts   []contract.Alert `json:"alert_groups"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &report); err != nil || w.Code != http.StatusOK || len(report.Machines) != 1 {
			t.Fatalf("expected one machine, got HTTP %d %s (%v)", w.Code, w.Body, err)
		}
		m := report.Machines[0]
		alert := slices.ContainsFunc(report.Alerts, func(a contract.Alert) bool { return a.Code == "machine_silent" })
		if m.Fresh != fresh || m.Silent != silent || alert != silent {
			t.Errorf("machine at %v: fresh=%v silent=%v alert=%v, want fresh=%v silent=%v alert=%v",
				clock.Now(), m.Fresh, m.Silent, alert, fresh, silent, silent)
		}
	}
	period := checkin()
	status(true, false)
	clock.Advance(2 * period) // a late round trip stays inside the measured allowance
	status(true, false)
	clock.Advance(2 * period) // past the allowance: three periods, at least 3 s
	status(false, true)
	checkin()
	status(true, false)

	closeQueue()
	n, _ = open()
	status(false, false) // waiting for the first report during the restart grace
	clock.Advance(76 * time.Second)
	status(false, true)
	checkin()
	status(true, false)
}
