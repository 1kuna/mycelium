package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// #171: two acknowledged starts and zero losses are not two command failures.
func TestAttemptHistoryRequeueThenExit(t *testing.T) {
	path, root := filepath.Join(t.TempDir(), "queue.db"), t.TempDir()
	clock := &fakeClock{now: time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC)}
	q, err := Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	fakeCheckpointAvailability(t, q, true)
	m := machine("one", "fake")
	submit(t, q, spec("experiment"))
	first := check(t, q, m, nil).Job
	if err := q.Started(result(first, false)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	r := classifyAttemptOutcome(result(first, false), attemptCause{memberOutcome: memberOutcome{ObservationLost: true}})
	r.OperatorStop = true
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	second := check(t, q, m, nil).Job
	if second == nil || second.Attempt != 2 {
		t.Fatal("missing second attempt", second)
	}
	if err := q.Started(result(second, false)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	exit := 1
	r = classifyAttemptOutcome(result(second, false), attemptCause{memberOutcome: memberOutcome{Exit: &memberExit{Status: exit, ObservedAt: clock.Now()}}})
	r.ExecutionCause = &RuntimeCause{Operation: "command", Class: "command_exit", ExitCode: &exit}
	r.Error = "private-command-path: exit status 1"
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	if err := q.Complete(result(first, true)); !errors.Is(err, ErrStale) {
		t.Fatal("stale result accepted", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q, err = Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer((API{Queue: q, Token: "test"}).Handler())
	defer server.Close()
	got, err := (Client{URL: server.URL, Token: "test"}).GetJob(context.Background(), first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "failed" || got.Starts != 2 || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatal("charging/state changed", got)
	}
	// Decode the supported wire shape so this regression fails before the field exists.
	data, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "private-command-path") {
		t.Fatal("attempt history disclosed command error text", string(data))
	}
	var wire struct {
		History []struct {
			Attempt        int           `json:"attempt"`
			Machine        string        `json:"machine"`
			Session        string        `json:"session"`
			State          string        `json:"state"`
			EndedAt        time.Time     `json:"ended_at"`
			OperatorStop   bool          `json:"operator_stop"`
			ExecutionCause *RuntimeCause `json:"execution_cause"`
		} `json:"attempt_history"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.History) != 2 {
		t.Fatalf("want both attempt causes, got %s", data)
	}
	a, b := wire.History[0], wire.History[1]
	if a.Attempt != 1 || a.State != "queued" || !a.OperatorStop || a.Machine != m.ID || a.Session != m.Session || !a.EndedAt.Equal(clock.Now().Add(-time.Second)) {
		t.Fatal("first requeue cause lost", a)
	}
	if b.Attempt != 2 || b.State != "failed" || b.ExecutionCause == nil || b.ExecutionCause.Class != "command_exit" || b.ExecutionCause.ExitCode == nil || *b.ExecutionCause.ExitCode != 1 || !b.EndedAt.Equal(clock.Now()) {
		t.Fatal("terminal exit cause lost", b)
	}
}

func TestAttemptHistoryOpenRequeuesRetainEvidence(t *testing.T) {
	q, clock := fixture(t)
	m := machine("one", "fake")
	submit(t, q, spec("experiment"))
	var current *Job
	for attempt := 1; attempt <= attemptHistoryLimit+2; attempt++ {
		current = check(t, q, m, nil).Job
		if current == nil || current.Attempt != attempt {
			t.Fatal("missing attempt", attempt, current)
		}
		if current.ExecutionCause != nil {
			t.Fatal("previous execution cause leaked into assignment", current)
		}
		clock.Advance(time.Second)
		r := result(current, false)
		r.Interrupted, r.PoliteStop = true, true
		r.ExecutionCause = &RuntimeCause{Operation: "launch", Class: launchRefused}
		if err := q.Complete(r); err != nil {
			t.Fatal(err)
		}
	}
	got := job(t, q, current.ID)
	if got.Losses != 0 || got.InfrastructureRetries != 0 || len(got.AttemptHistory) != attemptHistoryLimit+2 {
		t.Fatal("lost open evidence or changed charging", got)
	}
	for i, a := range got.AttemptHistory {
		if a.Attempt != i+1 || a.State != "queued" || !a.PoliteStop || a.ExecutionCause == nil || a.ExecutionCause.Class != launchRefused {
			t.Fatal("wrong retained cause", a)
		}
	}
}

// Queue stop provenance must survive every requeue path without a full result.
func TestAttemptHistoryQueueStopWithoutResult(t *testing.T) {
	for _, tc := range []struct {
		path, reason string
	}{
		{"release-only", "hypha waiting: on battery"},
		{"stop-expiry", "making room for production job"},
		{"machine-quiet", "hypha waiting: on battery"},
		{"priority-preemption", "making room for production job"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("one", "fake")
			submit(t, q, spec("experiment"))
			first := check(t, q, m, nil).Job
			if first == nil {
				t.Fatal("missing assignment")
			}
			if err := q.update(func() error {
				live := q.touchJob(first.ID)
				if tc.path == "priority-preemption" {
					q.stopBatchFor(live, &Job{ID: "demand", Spec: spec("production")})
				} else if tc.path == "stop-expiry" {
					// An older persisted stop can lack exact move provenance.
					q.beginStop(live, tc.reason, legacyMoveControlWindow)
				} else {
					q.stop(live, tc.reason)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			requested := clock.Now()
			if tc.path == "release-only" || tc.path == "priority-preemption" {
				r := result(first, false)
				r.ReleaseOnly = true
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
			}
			switch tc.path {
			case "stop-expiry":
				clock.Advance(job(t, q, first.ID).StopAt.Sub(clock.Now()))
				check(t, q, observer(), nil)
			case "machine-quiet":
				clock.Advance(LossAfter)
				check(t, q, observer(), nil)
			}
			got := job(t, q, first.ID)
			if got.State != "queued" || got.Losses != 0 || got.InfrastructureRetries != 0 || len(got.AttemptHistory) != 1 {
				t.Fatal("stop did not requeue once without a counted loss", got)
			}
			a := got.AttemptHistory[0]
			priority := tc.path == "priority-preemption"
			if a.Attempt != first.Attempt || a.Machine != first.Machine || a.Session != first.Session || a.State != "queued" || !a.Interrupted || a.PoliteStop == priority || !a.EndedAt.Equal(clock.Now()) {
				t.Fatalf("incorrect queue-stop provenance: %+v", a)
			}
			if priority && (a.PriorityStop == nil || a.PriorityStop.Cause != priorityPreemptionCause || a.PriorityStop.Demand != "demand" || a.PriorityStop.Victim != first.ID) {
				t.Fatalf("priority preemption provenance lost: %+v", a)
			}
			if s := a.StopTimeline; s == nil || s.RequestedAt == nil || !s.RequestedAt.Equal(requested) || s.SignalSentAt != nil || s.ExitedAt != nil || s.ExitCode != nil || s.BackoffUntil != nil {
				t.Fatalf("queue-only request invented a worker observation or backoff: %+v", s)
			}
		})
	}
}

func TestAttemptStopTimelineSurvivesLaterPreemptionAndBackoff(t *testing.T) {
	path, root := filepath.Join(t.TempDir(), "queue.db"), t.TempDir()
	clock := &fakeClock{now: time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)}
	q, err := Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	fakeCheckpointAvailability(t, q, true)
	m := machine("one", "fake", "host")
	server := httptest.NewServer((API{Queue: q, Token: "test"}).Handler())
	defer server.Close()
	wire := &atomic.Bool{}
	wire.Store(true)
	client := Client{URL: server.URL, Token: "test", stopTimelineWire: wire}
	ctx := context.Background()
	submitted := submit(t, q, spec("experiment"))
	var second Result
	var requestAt, signalAt, exitAt, until time.Time
	for n := 1; n <= 3; n++ {
		j := check(t, q, m, nil).Job
		if j == nil || j.Attempt != n {
			t.Fatalf("missing attempt %d: %+v", n, j)
		}
		if err := q.Started(result(j, false)); err != nil {
			t.Fatal(err)
		}
		if n == 3 {
			clock.Advance(q.preemptionGrace())
		}
		requested := clock.Now()
		if err := q.update(func() error {
			q.stopBatchFor(q.touchJob(j.ID), &Job{ID: "demand", Spec: spec("production")})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		r := result(j, false)
		if n == 2 {
			requestAt, until = requested, requested.Add(ProductionStartTimeout)
			clock.Advance(time.Second)
			signalAt = clock.Now()
			p := process{clock: clock, saveOutcome: func(memberOutcome) error { return nil }}
			p.signalLockedUsing(syscall.SIGTERM, func(delivered func()) error {
				delivered()
				return nil
			})
			clock.Advance(time.Second)
			exitAt = clock.Now()
			facts := p.outcome
			facts.Exit = nativeWaitExit(syscall.WaitStatus(0), exitAt)
			r = classifyAttemptOutcome(r, attemptCause{memberOutcome: facts})
			r.StopTimeline = commandStopTimeline(facts.Signals, facts.Exit)
			// Only the queue's copy can establish its phases.
			r.StopTimeline.RequestedAt = &exitAt
			r.StopTimeline.BackoffUntil = &exitAt
			second = r
		} else {
			r.ReleaseOnly = true
		}
		clock.Advance(time.Second)
		if err := client.Call(ctx, "POST", "/api/workers/complete", &r, nil); err != nil {
			t.Fatal(err)
		}
		if n == 2 {
			clock.Advance(until.Sub(clock.Now()))
		}
	}
	changed := *second.StopTimeline
	changed.ExitedAt = timePointer(clock.Now())
	second.StopTimeline = &changed
	if err := q.Complete(second); !errors.Is(err, ErrStale) {
		t.Fatal("superseded result was accepted", err)
	}
	server.Close()
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q, err = Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	reopened := httptest.NewServer((API{Queue: q, Token: "test"}).Handler())
	defer reopened.Close()
	client.URL = reopened.URL
	got, err := client.GetJob(ctx, submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.AttemptHistory) != 3 {
		t.Fatal("missing attempt history", got.AttemptHistory)
	}
	first, stopped, last := got.AttemptHistory[0], got.AttemptHistory[1], got.AttemptHistory[2]
	if first.StopTimeline == nil || first.StopTimeline.BackoffUntil != nil || last.StopTimeline == nil || last.StopTimeline.BackoffUntil == nil || !last.StopTimeline.BackoffUntil.After(until) || last.StopTimeline.ExitedAt != nil {
		t.Fatalf("backoff or exit leaked across attempts: first=%+v last=%+v", first.StopTimeline, last.StopTimeline)
	}
	if s := stopped.StopTimeline; s == nil || s.RequestedAt == nil || !s.RequestedAt.Equal(requestAt) || s.SignalSentAt == nil || !s.SignalSentAt.Equal(signalAt) || s.ExitedAt == nil || !s.ExitedAt.Equal(exitAt) || s.ExitCode == nil || *s.ExitCode != 0 || s.BackoffUntil == nil || !s.BackoffUntil.Equal(until) || !stopped.EndedAt.After(exitAt) {
		t.Fatalf("wrong attempt timeline: %+v", s)
	}
}
