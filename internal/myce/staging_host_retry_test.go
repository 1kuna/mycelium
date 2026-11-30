package myce

import (
	"testing"
	"time"
)

func TestStagingCooldownReleasesGPUAndSurvivesRestart(t *testing.T) {
	q, clock := fixture(t)
	a, b := machine("a", "cuda"), machine("b", "cuda")
	s := spec("experiment")
	s.Resumable = false
	s.Needs.Platform = Platform{Required: []string{"cuda"}}
	j := submit(t, q, s)
	status := func() *Job {
		t.Helper()
		got, err := q.jobSnapshot(j.ID)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	refuse := func(a *Job, pending bool) Result {
		t.Helper()
		if a == nil || a.ID != j.ID {
			t.Fatalf("missing affected assignment: %+v", a)
		}
		r := result(a, false)
		r.Interrupted, r.ReleasePending = true, pending
		r.StagingTimings = &StagingTimings{StartedAt: clock.Now().Add(-10 * time.Second), ElapsedSeconds: 10}
		r.ExecutionCause = &RuntimeCause{Operation: "input_staging", Class: "storage_full"}
		if err := q.Complete(r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	first := refuse(check(t, q, a, nil).Job, true)
	if got := status(); got.ExecutionRelease != "pending" || got.Hold == nil || got.Hold.Kind != "waiting_for_worker" ||
		got.DiagnosticCode != hostAvoidanceHold {
		t.Fatalf("missing storage hold or release fence: release=%s hold=%+v", got.ExecutionRelease, got.Hold)
	}
	s.AllowedMachines = []string{a.ID}
	peer := submit(t, q, s)
	if got := check(t, q, a, nil).Job; got != nil {
		t.Fatalf("assigned before exact release: %+v", got)
	}
	first.ReleaseOnly, first.ReleasePending = true, false
	if err := q.Complete(first); err != nil {
		t.Fatal(err)
	}
	next := check(t, q, a, nil).Job
	if next == nil || next.ID != peer.ID {
		t.Fatalf("storage-blocked job took peer GPU: %+v", next)
	}
	finish(t, q, next, true)

	clock.Advance(time.Second)
	refuse(check(t, q, b, nil).Job, false)
	q = reopenCancellationQueue(t, q, clock)
	for range 3 {
		clock.Advance(time.Second)
		for _, m := range []Machine{a, b} {
			if got := check(t, q, m, nil).Job; got != nil {
				t.Fatalf("reassigned before cooldown expired: %+v", got)
			}
		}
	}
	got := status()
	if got.Attempt != 2 || got.ExecutionRelease != "confirmed" || got.Losses != 0 || got.InfrastructureRetries != 0 ||
		got.Hold == nil || got.Hold.Kind != "waiting_for_worker" || got.DiagnosticCode != hostAvoidanceHold ||
		got.Finding == nil || got.Finding.Code != hostAvoidanceHold {
		t.Fatalf("storage hold lost after restart: %+v", got)
	}
	clock.Advance(7 * time.Second)
	next = check(t, q, a, nil).Job
	if next == nil || next.ID != j.ID || next.Attempt != 3 {
		t.Fatalf("elapsed cooldown did not allow a fresh attempt: %+v", next)
	}
	refuse(next, false)
	if got := check(t, q, a, nil).Job; got != nil {
		t.Fatalf("repeated failure did not restore host cooldown: %+v", got)
	}
}

func TestRepeatedHostStopRanksReadyAlternativeAfterExpiry(t *testing.T) {
	q, clock := fixture(t)
	first := cpuMachine("first", "first", "cpu", 4, 16)
	other := cpuMachine("other", "other", "cpu", 8, 32)
	check(t, q, first, nil)
	check(t, q, other, nil)
	j := submit(t, q, cpuSpec(1, 1))
	if err := q.update(func() error {
		for range 2 {
			q.avoidHost(q.s.Jobs[j.ID], &first, "input_staging: storage_full", time.Millisecond)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Millisecond)
	if got := check(t, q, first, nil).Job; got != nil {
		t.Fatalf("host with two stops won over a ready alternative: job=%s attempt=%d", got.ID, got.Attempt)
	}
	next := check(t, q, other, nil).Job
	if next == nil || next.ID != j.ID {
		t.Fatalf("job waited while its alternative was idle: %+v", next)
	}
}
