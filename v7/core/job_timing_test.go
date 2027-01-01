package core

import (
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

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
