package myce

import (
	"math"
	"time"
)

// MoveReason identifies interruption intent independently of the display reason
// and of the priority, cancellation and exact-release evidence.
type MoveReason string

const legacyMoveControlWindow = 2 * workerEventPollWindow

const (
	moveOwnerReturn    MoveReason = "owner_return"
	moveSleep          MoveReason = "sleep"
	moveLeave          MoveReason = "leave"
	movePreemption     MoveReason = "priority_preemption"
	moveScarceHost     MoveReason = "scarce_host_yield"
	moveUpgradeDrain   MoveReason = "upgrade_drain"
	moveSharedPressure MoveReason = "shared_host_pressure"
	moveUnavailable    MoveReason = "availability_withdrawn"
	moveMaintenance    MoveReason = "maintenance"
	movePoolPressure   MoveReason = "memory_pool_pressure"
	moveDeviceFault    MoveReason = "device_fault"
	moveOperatorCancel MoveReason = "operator_cancel"
	moveStartupOOM     MoveReason = "startup_device_oom"
	moveWorkerLoss     MoveReason = "worker_loss"
	moveWallTime       MoveReason = "wall_time_limit"
)

func attemptMove(j *Job) MoveReason {
	if c := currentAttemptCopy(j); c != nil {
		return c.MoveReason
	}
	return ""
}

func saveDuration(seconds float64) time.Duration {
	if seconds <= 0 || seconds >= float64(math.MaxInt64)/float64(time.Second) || math.IsNaN(seconds) {
		return 0
	}
	return max(time.Nanosecond, time.Duration(seconds*float64(time.Second)))
}

func measuredMoveGrace(j *Job) time.Duration {
	// Prefer this execution's measurements to samples from the previous host.
	for i := len(j.Copies) - 1; i >= 0; i-- {
		if g := saveDuration(j.Copies[i].CheckpointSaveSeconds); g > 0 {
			return g
		}
	}
	return 0
}

type moveRequest struct {
	reason MoveReason
	detail string
	grace  time.Duration
	forced bool
}

func (q *Queue) noteMove(j *Job, reason MoveReason) {
	if j == nil || reason == "" {
		return
	}
	q.touchJob(j.ID)
	if c := currentAttemptCopy(j); c != nil {
		c.MoveReason = reason
	}
}

// applyMove is the single queue-side stop transition. Callers supply only the
// cause and detail. It records the exact attempt before changing state, then
// applies the measured grace and leaves release/requeue decisions to the
// ordinary completion path.
func (q *Queue) applyMove(j *Job, request moveRequest) {
	if j == nil || request.reason == "" {
		return
	}
	if j.State != "running" {
		if request.reason == moveSleep && j.State == "stopping" {
			q.noteMove(j, request.reason)
			if c := currentAttemptCopy(j); c != nil {
				c.Recoverable = false
			}
			q.finishSleepingAttempt(j)
		}
		return
	}
	q.noteMove(j, request.reason)
	if c := currentAttemptCopy(j); c != nil {
		c.Recoverable = false
	}
	grace := request.grace
	if !request.forced {
		grace = q.moveGrace(j, request.reason)
	}
	q.beginStop(j, request.detail, grace)
	if request.reason == moveSleep {
		q.finishSleepingAttempt(j)
	}
}

func (q *Queue) moveGrace(j *Job, reason MoveReason) time.Duration {
	switch reason {
	case moveOperatorCancel, moveWallTime:
		return StopGrace
	}
	if reason == moveSleep {
		return 0 // The OS is taking this host away; use the last accepted save.
	}
	if j.Spec.Resumable && reason != moveUnavailable {
		if g := measuredMoveGrace(j); g > 0 {
			return g
		}
	}
	if !j.Spec.Resumable && j.Spec.Needs.cpuOnly() {
		return 0
	}
	// Old checkpoints provide no save timing. Allow the control exchange,
	// including one long-poll rollover, to deliver TERM and report release.
	if m := q.s.Machines[j.Machine]; m != nil {
		return max(legacyMoveControlWindow, q.workerLossAllowance(m))
	}
	return legacyMoveControlWindow
}

func (q *Queue) requestMove(j *Job, reason MoveReason, detail string) {
	q.applyMove(j, moveRequest{reason: reason, detail: detail})
}

func (q *Queue) finishSleepingAttempt(j *Job) {
	now := q.clock.Now()
	q.touchJob(j.ID)
	// Preserve an earlier stop (including cancellation) but fence this copy
	// immediately. Its charge remains until its own release arrives.
	j.StopAt = &now
	q.retainRelease(j)
	switch {
	case cancelled(j):
		q.finishCancellation(j)
	case wallTimeStopped(j) || wallTimeExpired(j, now):
		q.finishWallTime(j)
	case q.launchCapacityPending(j):
		q.requeueLaunchCapacity(j)
	default:
		q.requeue(j, workerSleepingReason, false)
	}
}
