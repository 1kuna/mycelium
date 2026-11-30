package myce

import (
	"testing"
	"time"
)

func TestSharedHostCooldownExpiresAndRepeatedStopMovesJob(t *testing.T) {
	q, clock, m, run := sharedRunning(t, false)
	stop := func(run *Job) {
		t.Helper()
		clock.Advance(time.Minute)
		m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, WakeDelayMS: 20}
		directive := check(t, q, m, run)
		if !directive.Stop || !directive.Kill {
			t.Fatal("missing latency stop")
		}
		r := result(run, false)
		r.Interrupted, r.Forced, r.ReleaseOnly = true, true, true
		r.PriorityStop = directive.PriorityStop
		for range 2 {
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
		}
		m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1}
	}
	cooldown := func(duration time.Duration) {
		t.Helper()
		got, err := q.jobSnapshot(run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Hold == nil || got.Hold.Kind != "waiting_for_worker" || got.DiagnosticCode != hostAvoidanceHold || got.Hold.Expires == nil ||
			!got.Hold.Expires.Equal(clock.Now().Add(duration)) || got.InfrastructureRetries != 0 || got.Losses != 0 {
			t.Fatalf("wrong cooldown or retry charge: %+v", got.Hold)
		}
	}
	stop(run)
	if check(t, q, m, nil).Job != nil {
		t.Fatal("first stop restarted immediately")
	}
	cooldown(time.Minute)
	clock.Advance(time.Minute - time.Nanosecond)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if h := q.hostCooldown(job(t, q, run.ID), &m); h == nil || !h.Expires.Equal(clock.Now().Add(time.Nanosecond)) {
		t.Fatal("clock cleared the cooldown early", h)
	}
	// No quiet check-ins arrived during the cooldown.
	clock.Advance(time.Nanosecond)
	next := check(t, q, m, nil).Job
	if next == nil || next.ID != run.ID || next.Attempt != run.Attempt+1 {
		t.Fatal("expired cooldown did not allow retry", next)
	}
	if err := q.Started(result(next, true)); err != nil {
		t.Fatal(err)
	}
	stop(next)
	check(t, q, m, nil)
	cooldown(2 * time.Minute)
	other := cpuMachine("other", "other", "cpu", 4, 16)
	if assigned := check(t, q, other, nil).Job; assigned == nil || assigned.ID != run.ID || assigned.Attempt != next.Attempt+1 {
		t.Fatal("job waited beside an idle compatible alternative", assigned)
	}
}

func advanceHostCooldown(t *testing.T, q *Queue, clock *fakeClock, id string, m *Machine) {
	t.Helper()
	if h := q.hostCooldown(job(t, q, id), m); h != nil {
		clock.Advance(h.Expires.Sub(clock.Now()))
	}
}
