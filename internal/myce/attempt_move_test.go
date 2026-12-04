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

func TestMoveCausePolicies(t *testing.T) {
	causes := []struct {
		reason                    MoveReason
		planned, charge, operator bool
	}{
		{movePreemption, true, false, false},
		{movePoolPressure, true, false, false},
		{moveSharedPressure, true, false, false},
		{moveScarceHost, true, false, false},
		{moveLeave, true, false, false},
		{moveUpgradeDrain, true, false, false},
		{moveDeviceFault, false, true, false},
		{moveOperatorCancel, false, false, true},
		{moveStartupOOM, false, false, false},
		{moveWorkerLoss, false, true, false},
	}
	for _, tc := range causes {
		t.Run(string(tc.reason), func(t *testing.T) {
			cause := causeForMove(&Job{}, tc.reason, "test")
			if cause.planned != tc.planned || cause.chargeInfrastructure != tc.charge || cause.operator != tc.operator || !cause.fenceCopies {
				t.Fatalf("cause policy = %+v", cause)
			}
		})
	}
}

func TestMoveGraceUsesInjectedCheckpointMeasurement(t *testing.T) {
	q, clock := fixture(t)
	j := submit(t, q, spec("experiment"))
	m := machine("move-clock", "fake")
	current := check(t, q, m, nil).Job
	recordSaveTimeForTest(t, q, current, 3.0)
	if err := q.update(func() error {
		q.moveAttempt(q.touchJob(current.ID), causeForMove(current, moveLeave, "leave"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, j.ID)
	if got.State != "stopping" || got.StopAt == nil || !got.StopAt.Equal(clock.Now().Add(3*time.Second)) {
		t.Fatalf("move deadline = %+v, want injected 3s grace", got)
	}
}
