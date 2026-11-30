package myce

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFleetQueueRuntimeStatusWithoutUpgrade(t *testing.T) {
	q, clock := fixture(t)
	setStatusTestCapacity(q)
	cfg := ServiceConfig{Role: "queue", HostID: "queue-host", Config: "fixture", Binary: "fixture", Service: "fixture"}
	if err := q.ConfigureFleetService(cfg); err != nil {
		t.Fatal(err)
	}
	session := q.fleetQueue.Session
	handler := (API{Queue: q, Token: "test"}).Handler()
	read := func(state, failure string, age *time.Duration) CompactStatus {
		t.Helper()
		r := httptest.NewRequest("GET", "/api/status", nil)
		r.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		var status CompactStatus
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &status) != nil {
			t.Fatalf("status response: %d %s", w.Code, w.Body.String())
		}
		if strings.Count(w.Body.String(), "\"queue_runtime\":") != 1 || len(status.FleetUpgrade) != 0 {
			t.Fatalf("expected one runtime row and no upgrade: %s", w.Body.String())
		}
		row := status.QueueRuntime
		if row == nil || row.State != state || row.Failure != failure || row.Session != session {
			t.Fatalf("queue runtime = %+v, want state=%s failure=%q session=%q", row, state, failure, session)
		}
		if age == nil {
			if row.AgeSeconds != nil || row.ObservedAt != nil {
				t.Fatalf("unexpected observation on %+v", row)
			}
		} else if row.AgeSeconds == nil || *row.AgeSeconds != age.Seconds() || row.ObservedAt == nil || !row.ObservedAt.Equal(clock.Now().Add(-*age)) {
			t.Fatalf("unexpected observation on %+v, want age %s", row, age)
		}
		return status
	}

	// Feed completed polls through the queue observer without starting new polls.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	observer := &workerFleetRuntime{clock: clock}
	machine := Machine{ID: "@queue", HostID: cfg.HostID, Session: session}
	observe := func(result fleetPollResult) {
		pending := make(chan fleetPollResult, 1)
		pending <- result
		observer.pending = pending
		q.observeFleetQueue(ctx, observer, machine)
	}

	read("pending", "", nil)
	proof := fleetTestProof(clock, session, 100, false)
	var zero time.Duration
	// A writer can be stalled in disk I/O. The observer still collects and
	// publishes, and an actually silent manager still loses its proof.
	q.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		observe(fleetPollResult{proof: proof})
	}()
	select {
	case <-done:
		q.mu.Unlock()
	case <-time.After(2 * time.Second):
		q.mu.Unlock()
		<-done
		t.Fatal("publishing a runtime proof waited for the queue writer")
	}
	fresh := read("fresh", "", &zero)
	if !fresh.Freshness.Cached {
		t.Fatal("the updated observer row must be visible on a cache hit")
	}
	bound := fleetRuntimeFreshFor
	clock.Advance(bound)
	read("late", "", &bound)
	clock.Advance(fleetProofMaxAge - bound)
	q.observeFleetQueue(ctx, observer, machine)
	read("failed", string(fleetProofExpired), nil)

	failed := fleetTestProof(clock, session, 100, false)
	failed.RunnerSmoke = false
	failed.Failure = "fixture private probe detail"
	observe(fleetPollResult{proof: failed})
	status := read("failed", "proof_runner_smoke_failed", &zero)
	if !strings.Contains(strings.Join(status.Lines(false), "\n"), "failure=proof_runner_smoke_failed") {
		t.Fatal("text status did not render the classified failure")
	}
	observe(fleetPollResult{issue: fleetProofImageOpen})
	read("failed", string(fleetProofImageOpen), nil)

	// Installed startup initializes a new session. The previous session's
	// in-flight result cannot replace its pending reading.
	if err := q.ConfigureFleetService(cfg); err != nil {
		t.Fatal(err)
	}
	session = q.fleetQueue.Session
	if session == machine.Session {
		t.Fatal("observer session was reused")
	}
	observe(fleetPollResult{proof: proof})
	read("pending", "", nil)
}
