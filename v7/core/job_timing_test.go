package core

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestWaitTimingBudgetAndPrunedHistory(t *testing.T) {
	e := newEnv(t)
	var ids []string
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		for i := range contract.WaitResultDetailsLimit + 1 {
			id := fmt.Sprintf("fixture-%d", i)
			ids = append(ids, id)
			j := &store.Job{ID: id, Spec: spec("true"), State: contract.StateSucceeded, Revision: 4,
				Queued: t0.Add(-time.Hour), FinishedAt: tptr(t0), Attempt: 3, Starts: 2}
			if i == 0 {
				j.Starts++ // the first command started, but its attempt row is gone
			}
			if err := tx.PutJob(j); err != nil {
				return err
			}
			for n := 2; n <= 3; n++ {
				start, end := t0.Add(-time.Duration(4-n)*time.Minute), t0.Add(-time.Duration(3-n)*time.Minute)
				a := &store.Attempt{Ref: contract.AttemptRef{Job: id, Attempt: n}, Machine: "fixture",
					StartedAt: &start, EndedAt: &end, Released: true, Outcome: contract.OutcomePlanned}
				if n == 3 {
					a.Outcome = contract.OutcomeAccepted
				}
				if err := tx.PutAttempt(a); err != nil {
					return err
				}
			}
		}
		return nil
	})
	must(t, err)
	e.reopen()
	pruned := e.job(ids[0]).Timing
	if pruned.CommandStarts != 3 || pruned.LastRunSeconds == nil || pruned.InterruptedSeconds != nil {
		t.Fatalf("status with pruned history: %+v", pruned)
	}
	small, err := e.q.Wait(t.Context(), contract.WaitRequest{IDs: ids[:2]})
	must(t, err)
	if !reflect.DeepEqual(small.Jobs[0].Timing, pruned) ||
		small.Jobs[1].Timing.InterruptedSeconds == nil || *small.Jobs[1].Timing.InterruptedSeconds != 60 {
		t.Fatalf("timing on small wait: %+v, %+v", small.Jobs[0].Timing, small.Jobs[1].Timing)
	}
	for _, req := range []contract.WaitRequest{
		{IDs: ids}, {IDs: ids[1:2], After: map[string]uint64{ids[1]: 4}},
	} {
		wait, err := e.q.Wait(t.Context(), req)
		must(t, err)
		for _, row := range wait.Jobs {
			if row.Timing.CommandStarts < 2 || row.Timing.ElapsedSeconds != 3600 || row.Timing.InterruptedSeconds != nil {
				t.Fatalf("timing outside wait detail budget: %+v", row.Timing)
			}
		}
	}
}

func TestJobTimingFromRetainedAttempts(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		grants, starts         int
		elapsed, lastRun, lost time.Duration
	}{
		{"many stops", 17, 12, 64*time.Minute + 33*time.Second, 7*time.Minute + 35*time.Second, 10*time.Minute + 30*time.Second},
		{"retried", 7, 4, 19*time.Minute + 40*time.Second, 3*time.Minute + 15*time.Second, 2*time.Minute + 30*time.Second},
		{"one start", 4, 1, 17*time.Minute + 31*time.Second, 42 * time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			finished := e.clock.Now()
			j := &store.Job{ID: "fixture", State: contract.StateSucceeded, Spec: spec("true"), Queued: finished.Add(-tc.elapsed),
				FinishedAt: &finished, Attempt: tc.grants, Starts: tc.starts}
			_, err := e.q.db.Write(func(tx *store.Tx) error {
				if err := tx.PutJob(j); err != nil {
					return err
				}
				for n := 1; n <= tc.grants; n++ {
					begin := j.Queued.Add(time.Duration(n) * 2 * time.Minute)
					a := &store.Attempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: n}, Machine: "fixture",
						GrantedAt: begin.Add(-time.Second), EndedAt: tptr(begin.Add(time.Minute)),
						Outcome: contract.OutcomePlanned, Stop: &store.StopOrder{Cause: contract.StopRank}, Released: true}
					switch {
					case n == tc.grants:
						a.StartedAt, a.EndedAt = tptr(finished.Add(-tc.lastRun)), &finished
						a.Outcome, a.Stop = contract.OutcomeAccepted, nil
					case n < tc.starts:
						a.StartedAt = &begin
						if n == 1 {
							a.LastSave = begin.Add(30 * time.Second)
						}
					}
					if err := tx.PutAttempt(a); err != nil {
						return err
					}
				}
				return nil
			})
			must(t, err)
			e.reopen()
			got := e.job(j.ID)
			wait, err := e.q.Wait(t.Context(), contract.WaitRequest{IDs: []string{j.ID}})
			must(t, err)
			lastRun, lost := tc.lastRun.Seconds(), tc.lost.Seconds()
			want := &contract.JobTiming{ElapsedSeconds: tc.elapsed.Seconds(), CommandStarts: tc.starts, LastRunSeconds: &lastRun,
				InterruptedSeconds: &lost, Preemptions: tc.starts - 1}
			if !reflect.DeepEqual(got.Timing, want) || got.PreemptionCount != want.Preemptions || !reflect.DeepEqual(wait.Jobs[0].Timing, want) {
				t.Fatalf("status %+v, wait %+v, want %+v", got.Timing, wait.Jobs[0].Timing, want)
			}
		})
	}
}

func TestJobTimingRunningWithMissingOlderHistory(t *testing.T) {
	now := t0
	timing := newJobTiming(&store.Job{State: contract.StateRunning, Queued: now.Add(-time.Hour), Attempt: 7, Starts: 3}, now)
	timing.add(&store.Attempt{Ref: contract.AttemptRef{Attempt: 7}, StartedAt: tptr(now.Add(-time.Minute))})
	got := timing.result()
	if got.ElapsedSeconds != 3600 || got.CommandStarts != 3 || *got.LastRunSeconds != 60 || got.InterruptedSeconds != nil {
		t.Fatalf("timing %+v", got)
	}
}
