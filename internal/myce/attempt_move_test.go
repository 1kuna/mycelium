package myce

import (
	"testing"
	"time"
)

func recordSaveTimeForTest(t testing.TB, q *Queue, j *Job, seconds float64) {
	t.Helper()
	if err := q.update(func() error {
		currentAttemptCopy(q.touchJob(j.ID)).CheckpointSaveSeconds = seconds
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMoveReasonPolicyAndGrace(t *testing.T) {
	cases := []struct {
		reason               MoveReason
		chargeInfrastructure bool
		recoverable          bool
		preserveRecoverable  bool
		stopGrace            bool
	}{
		{moveDeviceFault, true, false, false, false},
		{moveOperatorCancel, true, false, false, true},
		{moveStartupOOM, false, false, false, false},
		{moveWorkerLoss, true, false, true, false},
		{moveWallTime, false, false, false, true},
	}
	for _, tc := range cases {
		t.Run(string(tc.reason), func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("move-policy", "fake")
			j := submit(t, q, spec("production"))
			run := check(t, q, m, nil).Job
			if run == nil || run.ID != j.ID {
				t.Fatal("missing running attempt", run)
			}
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			if err := q.update(func() error {
				live := q.touchJob(j.ID)
				if c := currentAttemptCopy(live); c != nil {
					c.Recoverable = true
				}
				q.requestMove(live, tc.reason, "move policy test")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			policy := policyForMove(tc.reason)
			if policy.chargeInfrastructure != tc.chargeInfrastructure || policy.recoverable != tc.recoverable || policy.preserveRecoverable != tc.preserveRecoverable {
				t.Fatalf("policy=%+v", policy)
			}
			got := job(t, q, j.ID)
			if got.State != "stopping" || attemptMove(got) != tc.reason || got.StopAt == nil {
				t.Fatalf("move not recorded: state=%s reason=%s stop_at=%v", got.State, attemptMove(got), got.StopAt)
			}
			if got.StopAt.Before(clock.Now()) {
				t.Fatal("move grace expired at request")
			}
			if tc.stopGrace && !got.StopAt.Equal(clock.Now().Add(StopGrace)) {
				t.Fatalf("stop grace=%s, want %s", got.StopAt.Sub(clock.Now()), StopGrace)
			}
			if got.Copies[0].Recoverable != tc.preserveRecoverable {
				t.Fatalf("recoverable=%t, want %t", got.Copies[0].Recoverable, tc.preserveRecoverable)
			}
		})
	}
}

func TestMoveGraceUsesMeasuredSaveDuration(t *testing.T) {
	q, _ := fixture(t)
	j := &Job{Spec: Spec{Resumable: true}}
	j.Copies = []Copy{{CheckpointSaveSeconds: 1.25}}
	if got := q.moveGrace(j, moveDeviceFault); got != 1250*time.Millisecond {
		t.Fatalf("measured grace=%s, want 1.25s", got)
	}
}
