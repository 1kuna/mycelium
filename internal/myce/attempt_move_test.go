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

func TestAttemptMoveCausesUseBoundedSinglePath(t *testing.T) {
	causes := []struct {
		name   string
		reason MoveReason
	}{
		{name: "production preemption", reason: movePreemption},
		{name: "production preparation", reason: movePreemption},
		{name: "memory pressure", reason: movePoolPressure},
		{name: "shared host yield", reason: moveSharedPressure},
		{name: "leave", reason: moveLeave},
		{name: "drain", reason: moveMaintenance},
		{name: "upgrade takeover", reason: moveUpgradeDrain},
		{name: "device fault", reason: moveDeviceFault},
		{name: "operator cancel", reason: moveOperatorCancel},
		{name: "startup device OOM", reason: moveStartupOOM},
		{name: "worker loss", reason: moveWorkerLoss},
	}

	for _, tc := range causes {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("move", "fake")
			s := spec("experiment")
			s.Resumable = true
			j := submit(t, q, s)
			run := check(t, q, m, nil).Job
			if run == nil || run.ID != j.ID {
				t.Fatal("missing assignment", run)
			}
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			recordSaveTimeForTest(t, q, run, 3)
			before := clock.Now()
			if err := q.update(func() error {
				q.moveAttempt(q.touchJob(run.ID), tc.reason, "test move")
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			got := job(t, q, run.ID)
			if got.State != "stopping" || attemptMove(got) != tc.reason {
				t.Fatalf("move did not retain exact cause: state=%s reason=%q move=%q", got.State, got.Reason, attemptMove(got))
			}
			if got.StopAt == nil || !got.StopAt.Equal(before.Add(3*time.Second)) {
				t.Fatalf("move did not use measured bounded grace: stop_at=%v want=%v", got.StopAt, before.Add(3*time.Second))
			}
		})
	}
}
