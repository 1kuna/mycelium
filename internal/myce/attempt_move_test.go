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

// Every queue-driven move must keep custody through its measured deadline and
// through pending cleanup. Only an exact acknowledgement completes the move.
func TestAttemptMoveWaitsForExactRelease(t *testing.T) {
	for _, tc := range []struct {
		name     string
		request  attemptMoveRequest
		cancel   bool
		wantLoss int
	}{
		{name: "preemption", request: attemptMoveRequest{reason: movePreemption, priority: &PriorityPreemption{Cause: priorityPreemptionCause}}},
		{name: "memory pressure", request: attemptMoveRequest{reason: movePoolPressure, detail: memoryPressureCause}},
		{name: "shared host", request: attemptMoveRequest{reason: moveSharedPressure}},
		{name: "leave", request: attemptMoveRequest{reason: moveLeave}},
		{name: "drain", request: attemptMoveRequest{reason: moveMaintenance, cause: maintenanceStopCause}},
		{name: "upgrade", request: attemptMoveRequest{reason: moveUpgradeDrain, cause: maintenanceStopCause}},
		{name: "device fault", request: attemptMoveRequest{reason: moveDeviceFault}, wantLoss: 1},
		{name: "cancel", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := sharedUnifiedMachine()
			wanted := submit(t, q, sharedSpec("experiment", 17))
			run := assignedJob(machineCheck(t, q, m))
			if run == nil || run.ID != wanted.ID {
				t.Fatal("missing assignment", run)
			}
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			const grace = 3 * time.Second
			recordSaveTimeForTest(t, q, run, grace.Seconds())
			now := clock.Now()
			if tc.cancel {
				if err := q.Cancel(run.ID); err != nil {
					t.Fatal(err)
				}
			} else if err := q.update(func() error {
				request := tc.request
				if request.reason == moveDeviceFault {
					faulty := cloneMachine(&m)
					faulty.Devices[0].Reason = "device_fault_nvidia_xid"
					q.quarantineDeviceAttempts(&faulty)
				} else {
					q.requestAttemptMove(q.touchJob(run.ID), request)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			wantGrace := grace
			if tc.cancel {
				wantGrace = StopGrace
			}
			stopped := job(t, q, run.ID)
			if stopped.State != "stopping" || stopped.StopAt == nil || !stopped.StopAt.Equal(now.Add(wantGrace)) ||
				stopped.ReleaseConfirmed || stopped.Losses != 0 {
				t.Fatalf("bad stop request: state=%s deadline=%v released=%t losses=%d", stopped.State, stopped.StopAt, stopped.ReleaseConfirmed, stopped.Losses)
			}
			// Refresh while advancing the clock so cancel exercises grace
			// expiry with a reachable owner even when worker-loss is shorter.
			for remaining := wantGrace + time.Second; remaining > 0; {
				step := min(remaining, 10*time.Second)
				clock.Advance(step)
				remaining -= step
				machineCheck(t, q, m, run)
			}
			r := result(run, false)
			r.ReleaseOnly = true
			stale := r
			stale.Attempt++
			if err := q.Complete(stale); err != nil {
				t.Fatal(err)
			}
			if got := job(t, q, run.ID); got.State != "stopping" || got.ReleaseConfirmed {
				t.Fatalf("expired grace or a sibling receipt released the attempt: %s", got.State)
			}
			r.ReleaseOnly, r.Interrupted, r.ReleasePending = false, true, true
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			if got := job(t, q, run.ID); got.State != "stopping" || got.ReleaseConfirmed {
				t.Fatalf("pending cleanup released the move: %s", got.State)
			}
			r.ReleaseOnly, r.ReleasePending = true, false
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			want := "queued"
			if tc.cancel {
				want = "cancelled"
			}
			got := job(t, q, run.ID)
			if got.State != want || !got.ReleaseConfirmed || got.Losses != tc.wantLoss || got.InfrastructureRetries != 0 {
				t.Fatalf("settled move state=%s released=%t losses=%d retries=%d", got.State, got.ReleaseConfirmed, got.Losses, got.InfrastructureRetries)
			}
			if want == "queued" && tc.wantLoss > 0 && (len(got.AttemptHistory) != 1 ||
				got.AttemptHistory[0].DeviceFault == nil || got.AttemptHistory[0].DeviceFault.Devices[0] != m.Devices[0].Identity) {
				t.Fatalf("lost device evidence: %+v", got.AttemptHistory)
			}
		})
	}
}
