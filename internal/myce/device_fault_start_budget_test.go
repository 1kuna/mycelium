package myce

import (
	"testing"
	"time"
)

// Use the real inventory-loss/requeue path, including exact cleanup, rather
// than seeding retry history. Unstarted faults retain only their unused budget.
func deviceFaultStartBudgetFixture(t *testing.T, q *Queue, clock *fakeClock, s Spec, started bool) (Machine, *Job) {
	t.Helper()
	m := m3Machine()
	j := submit(t, q, s)
	a := assignedJob(machineCheck(t, q, m))
	if a == nil || a.ID != j.ID {
		t.Fatal("missing first attempt", a)
	}
	if started {
		if err := q.Started(result(a, true)); err != nil {
			t.Fatal(err)
		}
	}
	clock.Advance(time.Minute)
	m.Devices[0].Reason, m.Devices[0].FreeMemoryGB = "device_fault_xe", 0
	_, err := q.Checkin(Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol,
		Attempts: []AttemptReport{{Execution: Execution{ID: a.ID, Attempt: a.Attempt}, Session: a.Session, Started: started}}})
	if err != nil {
		t.Fatal(err)
	}
	release := result(a, false)
	release.ReleaseOnly = true
	if err := q.Complete(release); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, j.ID)
	if got.State != "queued" || got.InfrastructureRetries != 1 || got.Losses != 1 ||
		len(got.AttemptHistory) != 1 || got.AttemptHistory[0].DeviceFault == nil || !got.AttemptHistory[0].DeviceFault.At.Equal(clock.Now()) {
		t.Fatal("fault did not create exactly one typed infrastructure retry", got.State, got.InfrastructureRetries, got.Losses, got.AttemptHistory)
	}
	return m, got
}

func TestDeviceFaultStartBudgetAbsoluteCutoffs(t *testing.T) {
	for _, kind := range []string{"start_by", "unstarted_start_by", "give_up_at"} {
		t.Run(kind, func(t *testing.T) {
			s := spec("production")
			s.StartWindow = "600s"
			q, clock := fixture(t)
			cutoff := clock.Now().Add(2 * time.Minute)
			if kind != "give_up_at" {
				s.StartBy = &cutoff
			} else {
				s.GiveUpAt = &cutoff
			}
			m, j := deviceFaultStartBudgetFixture(t, q, clock, s, kind != "unstarted_start_by")
			if kind == "start_by" {
				cutoff = clock.Now().Add(2 * time.Minute)
			}
			if kind != "give_up_at" && !j.Spec.StartBy.Equal(cutoff) {
				t.Fatal("loss did not preserve the started or unstarted absolute window", j.Spec.StartBy, cutoff)
			}
			m.Devices[1].Reason, m.Devices[1].FreeMemoryGB = "device_fault_xe", 0
			clock.Advance(cutoff.Sub(clock.Now()))
			machineCheck(t, q, m)
			got := job(t, q, j.ID)
			if got.State != "failed" || got.FinishedAt == nil || !got.FinishedAt.Equal(cutoff) {
				t.Fatal("device fault retry overrode the earlier caller cutoff", got.State, got.Reason)
			}
			q = reopenCancellationQueue(t, q, clock)
			if reopened := job(t, q, j.ID); reopened.State != got.State || reopened.Reason != got.Reason || reopened.FinishedAt == nil || !reopened.FinishedAt.Equal(cutoff) {
				t.Fatal("reopen lost the absolute cutoff decision", reopened)
			}
		})
	}
}
