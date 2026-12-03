package myce

import "testing"

func recordSaveTimeForTest(t testing.TB, q *Queue, j *Job, seconds float64) {
	t.Helper()
	if err := q.update(func() error {
		q.touchJob(j.ID)
		copy := currentAttemptCopy(q.s.Jobs[j.ID])
		if copy == nil {
			t.Fatalf("missing current attempt copy for %s", j.ID)
		}
		copy.CheckpointSaveSeconds = seconds
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMoveReasonsUseOneQueueTransition(t *testing.T) {
	reasons := []struct {
		name   string
		reason MoveReason
	}{
		{"owner return", moveOwnerReturn},
		{"leave", moveLeave},
		{"priority preemption", movePreemption},
		{"scarce host", moveScarceHost},
		{"upgrade drain", moveUpgradeDrain},
		{"shared pressure", moveSharedPressure},
		{"unavailable", moveUnavailable},
		{"maintenance", moveMaintenance},
		{"memory pool pressure", movePoolPressure},
		{"device fault", moveDeviceFault},
		{"operator cancel", moveOperatorCancel},
		{"startup device OOM", moveStartupOOM},
		{"worker loss", moveWorkerLoss},
		{"wall time", moveWallTime},
	}

	for _, tc := range reasons {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			j := &Job{
				ID:      tc.name,
				State:   "running",
				Attempt: 1,
				Machine: "machine",
				Session: "session",
				Copies: []Copy{{
					Attempt:     1,
					Machine:     "machine",
					Session:     "session",
					Recoverable: true,
				}},
			}
			q.s.Jobs[j.ID] = j
			before := clock.Now()

			if err := q.update(func() error {
				q.requestMove(j, tc.reason, "test move")
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			got := q.s.Jobs[j.ID]
			copy := currentAttemptCopy(got)
			if got.State != "stopping" || got.Reason != "test move" || got.StopAt == nil {
				t.Fatalf("move did not enter stopping state: %+v", got)
			}
			if !got.StopAt.After(before) || copy == nil || copy.MoveReason != tc.reason || copy.Recoverable {
				t.Fatalf("move transition lost reason or fence: stop_at=%v copy=%+v", got.StopAt, copy)
			}
		})
	}
}
