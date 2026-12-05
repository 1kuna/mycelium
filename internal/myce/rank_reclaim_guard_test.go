package myce

// The #2660 round-2 review probes (MY-70 starvation guard, XPU victims), kept
// as regression tests.

import (
	"path/filepath"
	"testing"
	"time"
)

func rankGuardStart(t *testing.T, q *Queue, m Machine, id string, timing *LaunchTimings) *Job {
	t.Helper()
	run := check(t, q, m, nil).Job
	if run == nil || run.ID != id {
		t.Fatalf("expected %s on %s, got %v", id, m.ID, run)
	}
	r := result(run, false)
	r.LaunchTimings = timing
	if err := q.Started(r); err != nil {
		t.Fatal(err)
	}
	return run
}

func rankGuardTiming(queueTime time.Time, skew time.Duration) *LaunchTimings {
	now := queueTime.Add(skew)
	return &LaunchTimings{
		AssignmentReceivedAt: now, ObservedAt: now,
		CommandStartAt: &now, CommandStartBoundary: launchExecConfirmed,
	}
}

func TestRankReclaimGuardProbes(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		restart, refuse, revokeOffer bool
		runtime, stopTail, skew      time.Duration
	}{
		{name: "short-different-project-after-SQLite-restart", restart: true, runtime: ProductionStartTimeout},
		{name: "long-different-project", runtime: 2 * time.Hour},
		{name: "long-after-admission-refusal", refuse: true, runtime: 2 * time.Hour},
		{name: "long-before-resumed-start", revokeOffer: true, runtime: 2 * time.Hour},
		{name: "short-plus-slow-finalization", runtime: 29*time.Minute + 45*time.Second, stopTail: 30 * time.Second},
		{name: "long-plus-slow-finalization", runtime: 2 * time.Hour, stopTail: 45 * time.Second},
		{name: "long-plus-worker-clock-skew", runtime: 2 * time.Hour, skew: time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "queue.db")
			clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
			open := func() *Queue {
				t.Helper()
				q, err := Open(path, root, clock)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { q.Close() })
				fakeCheckpointAvailability(t, q, true)
				return q
			}
			q := open()
			policy := defaultPriorityPolicy()
			policy.Projects = map[string]ProjectPolicy{"low": {Weight: 1}, "first": {Weight: 4}, "later": {Weight: 9}}
			if _, err := q.SetPriorityPolicy(0, policy); err != nil {
				t.Fatal(err)
			}
			m := machine("one", "fake")
			low := submit(t, q, projectSpec("low", true))
			run := rankGuardStart(t, q, m, low.ID, rankGuardTiming(clock.Now(), tc.skew))
			clock.Advance(tc.runtime - ProductionStartTimeout)
			first := submit(t, q, projectSpec("first", true))
			clock.Advance(ProductionStartTimeout)
			if d := attemptDirective(machineCheck(t, q, m, run), run); d == nil || !d.Stop {
				t.Fatalf("first reclaim did not stop holder: %+v", d)
			}
			exited := clock.Now().Add(tc.skew)
			clock.Advance(tc.stopTail)
			r := result(run, false)
			r.Interrupted = true
			r.StopTimeline = &AttemptStopTimeline{ExitedAt: &exited}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			demand := rankGuardStart(t, q, m, first.ID, nil)
			finish(t, q, demand, true)
			if tc.refuse {
				offer := check(t, q, m, nil).Job
				if offer == nil || offer.ID != low.ID {
					t.Fatalf("expected low to get the next offer: %v", offer)
				}
				if err := q.update(func() error {
					q.recordStartRefusal(q.s.Jobs[offer.ID], "fixture_start_fence")
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				refusal := result(offer, false)
				refusal.Interrupted = true
				refusal.ExecutionCause = &RuntimeCause{Operation: "start_authorization", Class: "admission_changed"}
				if err := q.Complete(refusal); err != nil {
					t.Fatal(err)
				}
				requeued := storedTestJob(t, q, low.ID)
				if requeued.State != "queued" || requeued.AdmissionRequeues != 1 || requeued.InfrastructureRetries != 0 || requeued.Losses != 0 {
					t.Fatalf("expected an uncharged refused offer, got state=%s refusal=%d retries=%d losses=%d", requeued.State, requeued.AdmissionRequeues, requeued.InfrastructureRetries, requeued.Losses)
				}
			}
			if tc.revokeOffer {
				offer := check(t, q, m, nil).Job
				if offer == nil || offer.ID != low.ID {
					t.Fatal("no offer")
				}
				later := submit(t, q, projectSpec("later", true))
				if err := q.update(func() error {
					q.touchJob(later.ID).WaitingSince = clock.Now().Add(-ProductionStartTimeout)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				machineCheck(t, q, m)
				if state := storedTestJob(t, q, offer.ID).State; state == "stopping" {
					t.Fatal("different higher-weight waiter revoked protected job's unstarted resume")
				}
				return
			}
			resume := rankGuardStart(t, q, m, low.ID, rankGuardTiming(clock.Now(), tc.skew))
			if tc.restart {
				if err := q.Close(); err != nil {
					t.Fatal(err)
				}
				q = open()
				machineCheck(t, q, m, resume)
			}
			submit(t, q, projectSpec("later", true))
			guard := max(rankReclaimMinRun, tc.runtime)
			if tc.refuse {
				clock.Advance(ProductionStartTimeout)
			} else if tc.skew > 0 {
				clock.Advance(guard - tc.skew)
			} else {
				clock.Advance(guard - time.Second)
			}
			if d := attemptDirective(machineCheck(t, q, m, resume), resume); d != nil && d.Stop {
				t.Fatalf("second higher-weight project interrupted after %s, want protection for %s: %+v", clock.Now().Sub(*storedTestJob(t, q, resume.ID).StartedAt), guard, d)
			}
			if tc.refuse || tc.skew > 0 {
				return
			}
			clock.Advance(time.Second)
			if d := attemptDirective(machineCheck(t, q, m, resume), resume); d == nil || !d.Stop {
				last := storedTestJob(t, q, resume.ID).AttemptHistory[0]
				t.Fatalf("after %s of execution, waiter held by guard; previous exit=%s recorded end=%s: %+v", guard, exited, last.EndedAt, d)
			}
		})
	}
}

func TestRankReclaimTwoPhysicalHosts(t *testing.T) {
	q, clock := fixture(t)
	weighProjects(q, map[string]float64{"first": 4, "later": 9, "low": 1})
	a, b := machine("one", "fake", "physical-one"), machine("two", "fake", "physical-two")
	pinned := func(project string, m Machine) Spec {
		s := projectSpec(project, true)
		s.AllowedMachines = []string{m.ID}
		s.RequirementReasons = map[string]string{"host": "data_residency: this fixture exercises independent hosts"}
		return s
	}
	ra := rankGuardStart(t, q, a, submit(t, q, pinned("low", a)).ID, nil)
	rb := rankGuardStart(t, q, b, submit(t, q, pinned("low", b)).ID, nil)
	first := submit(t, q, pinned("first", a))
	keepBothReporting := func() {
		for elapsed := 10 * time.Second; elapsed < ProductionStartTimeout; elapsed += 10 * time.Second {
			clock.Advance(10 * time.Second)
			machineCheck(t, q, a, ra)
			machineCheck(t, q, b, rb)
		}
		clock.Advance(10 * time.Second)
	}
	keepBothReporting()
	if d := attemptDirective(machineCheck(t, q, a, ra), ra); d == nil || !d.Stop || d.PriorityStop == nil || d.PriorityStop.Demand != first.ID {
		t.Fatalf("missing first reclaim on host A: %+v", d)
	}
	later := submit(t, q, pinned("later", b))
	keepBothReporting()
	machineCheck(t, q, a, ra)
	if d := attemptDirective(machineCheck(t, q, b, rb), rb); d == nil || !d.Stop || d.PriorityStop == nil || d.PriorityStop.Demand != later.ID {
		t.Fatalf("pending release on host A blocked host B: %+v", d)
	}
}

// An XPU stop has no kill deadline (no provable safe point), so rank reclaim
// never chooses an XPU victim: the waiter waits, and no in-flight reclaim
// holds the host.
func TestRankReclaimSkipsXPUVictims(t *testing.T) {
	q, clock := fixture(t)
	weighProjects(q, map[string]float64{"first": 4, "later": 9, "low": 1})
	m := machine("xpu", "xpu")
	m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
	low := projectSpec("low", true)
	low.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	low.Needs.Platform = Platform{Required: []string{"xpu"}}
	run := rankGuardStart(t, q, m, submit(t, q, low).ID, nil)
	first := projectSpec("first", true)
	first.Needs.Platform = low.Needs.Platform
	submit(t, q, first)
	for _, wait := range []time.Duration{ProductionStartTimeout, 24 * time.Hour} {
		clock.Advance(wait)
		if d := attemptDirective(machineCheck(t, q, m, run), run); d != nil && d.Stop {
			t.Fatalf("rank reclaim stopped an XPU attempt whose stop can't be bounded: %+v", d)
		}
	}
	if got := job(t, q, run.ID); got.State != "running" {
		t.Fatalf("XPU holder state %s", got.State)
	}
}
