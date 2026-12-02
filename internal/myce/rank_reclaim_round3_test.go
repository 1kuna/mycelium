package myce

// The #2660 round-3 review probes, kept as regression tests.

import (
	"testing"
	"time"
)

func rankGuardMove(t *testing.T, q *Queue, clock *fakeClock, m Machine, holder *Job, waiter string, runtime time.Duration) *Job {
	t.Helper()
	clock.Advance(runtime - ProductionStartTimeout)
	demand := submit(t, q, projectSpec(waiter, true))
	clock.Advance(ProductionStartTimeout)
	d := attemptDirective(machineCheck(t, q, m, holder), holder)
	if d == nil || !d.Stop || d.PriorityStop == nil || d.PriorityStop.Demand != demand.ID {
		t.Fatalf("expected %s to reclaim after %s, got %+v", waiter, runtime, d)
	}
	finishInterrupted(t, q, holder)
	finish(t, q, rankGuardStart(t, q, m, demand.ID, nil), true)
	return rankGuardStart(t, q, m, holder.ID, nil)
}

// The guard is capped at rankReclaimMaxGuard (orchestrator's call, #2660): a
// 25 h lost attempt earns 2 h, so a higher-ranked waiter waits no longer.
func TestRankReclaimGuardIsCapped(t *testing.T) {
	q, clock := fixture(t)
	weighProjects(q, map[string]float64{"low": 1, "first": 4, "later": 9})
	m := machine("one", "fake")
	holder := rankGuardStart(t, q, m, submit(t, q, projectSpec("low", true)).ID, nil)
	holder = rankGuardMove(t, q, clock, m, holder, "first", 25*time.Hour)
	if got := storedTestJob(t, q, holder.ID).ReclaimProtectedSeconds; got != rankReclaimMaxGuard.Seconds() {
		t.Fatalf("25h lost attempt stored a %fs guard, want %s", got, rankReclaimMaxGuard)
	}
	submit(t, q, projectSpec("later", true))
	clock.Advance(rankReclaimMaxGuard - time.Second)
	if d := attemptDirective(machineCheck(t, q, m, holder), holder); d != nil && d.Stop {
		t.Fatalf("stopped inside the 2 h guard: %+v", d)
	}
	clock.Advance(time.Second)
	if d := attemptDirective(machineCheck(t, q, m, holder), holder); d == nil || !d.Stop {
		t.Fatalf("guard did not lapse at %s: %+v", rankReclaimMaxGuard, d)
	}
}

func TestRankReclaimGuardCountsFromOffer(t *testing.T) {
	for _, guarded := range []bool{false, true} {
		name := "unprotected"
		if guarded {
			name = "protected"
		}
		t.Run(name, func(t *testing.T) {
			q, clock := fixture(t)
			weighProjects(q, map[string]float64{"low": 1, "first": 4, "later": 9})
			m := machine("one", "fake")
			low := submit(t, q, projectSpec("low", true))
			if guarded {
				holder := rankGuardStart(t, q, m, low.ID, nil)
				first := submit(t, q, projectSpec("first", true))
				clock.Advance(ProductionStartTimeout)
				if d := attemptDirective(machineCheck(t, q, m, holder), holder); d == nil || !d.Stop {
					t.Fatalf("initial reclaim gave no stop: %+v", d)
				}
				finishInterrupted(t, q, holder)
				finish(t, q, rankGuardStart(t, q, m, first.ID, nil), true)
			}
			offer := check(t, q, m, nil).Job
			if offer == nil || offer.ID != low.ID {
				t.Fatalf("expected unstarted low offer, got %+v", offer)
			}
			wait := submit(t, q, projectSpec("later", true))
			report := Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol,
				Attempts: []AttemptReport{{Execution: Execution{ID: offer.ID, Attempt: offer.Attempt}, Session: offer.Session}}}
			// A protected offer that never starts keeps its guard only for the
			// guard's length from the offer (here the 30 min floor), then a
			// higher-weight waiter can reclaim it. Unprotected, it goes at the bound.
			stoppedAt := time.Duration(-1)
			elapsed := time.Duration(0)
			for _, delta := range []time.Duration{ProductionStartTimeout, rankReclaimMinRun - ProductionStartTimeout - time.Second, time.Second, 24 * time.Hour} {
				clock.Advance(delta)
				elapsed += delta
				reply, err := q.Checkin(report)
				if err != nil {
					t.Fatal(err)
				}
				if d := attemptDirective(reply, offer); d != nil && d.Stop && d.PriorityStop != nil && d.PriorityStop.Demand == wait.ID {
					stoppedAt = elapsed
					break
				}
			}
			want := ProductionStartTimeout
			if guarded {
				want = rankReclaimMinRun
			}
			if stoppedAt != want {
				holder := storedTestJob(t, q, offer.ID)
				t.Fatalf("unstarted offer reclaimed after %s, want %s; holder=%s", stoppedAt, want, holder.State)
			}
		})
	}
}

func TestRankMovesLeaveProductionPreemptionAlone(t *testing.T) {
	for _, tc := range []struct {
		name  string
		moves int
	}{
		{name: "one-rank-move", moves: 1},
		{name: "two-rank-moves", moves: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			weighProjects(q, map[string]float64{"low": 1, "first": 4, "later": 9})
			m := machine("one", "fake")
			low := submit(t, q, projectSpec("low", true))
			holder := rankGuardStart(t, q, m, low.ID, nil)
			holder = rankGuardMove(t, q, clock, m, holder, "first", ProductionStartTimeout)
			if tc.moves == 2 {
				holder = rankGuardMove(t, q, clock, m, holder, "later", rankReclaimMinRun)
			}
			prod := submit(t, q, spec("production"))
			d := attemptDirective(machineCheck(t, q, m, holder), holder)
			if d != nil && d.Stop && d.PriorityStop != nil && d.PriorityStop.Demand == prod.ID {
				return
			}
			got := storedTestJob(t, q, holder.ID)
			clock.Advance(q.preemptionGrace())
			dLater := attemptDirective(machineCheck(t, q, m, holder), holder)
			if dLater == nil || !dLater.Stop || dLater.PriorityStop == nil || dLater.PriorityStop.Demand != prod.ID {
				t.Fatalf("production didn't reclaim at grace expiry either: %+v", dLater)
			}
			t.Fatalf("production reclaim delayed by %s after %d same-tier rank moves: count=%d directive=%+v", q.preemptionGrace(), tc.moves, got.PreemptionCount, d)
		})
	}
}
