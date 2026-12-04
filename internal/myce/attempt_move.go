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
	moveWorkerLoss     MoveReason = "worker_loss"
	moveStartupOOM     MoveReason = "startup_device_oom"
	moveWallTime       MoveReason = "wall_time"
	moveAssignment     MoveReason = "assignment_failure"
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

func (q *Queue) moveGrace(j *Job, reason MoveReason) time.Duration {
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

// moveAttempt is the queue's single planned interruption entry point. The
// caller supplies only the cause and its user-facing detail. It records the
// exact attempt before asking the worker to save, gives the worker a bounded
// deadline, and leaves release and retry decisions to the result protocol.
func (q *Queue) moveAttempt(j *Job, reason MoveReason, detail string) {
	if j.State == "running" {
		q.beginMove(j, detail, q.moveGrace(j, reason))
	} else if j.State != "stopping" {
		return
	}
	if c := currentAttemptCopy(j); c != nil {
		c.MoveReason = reason
		// A lost worker is the one cause whose old process may still be
		// recoverable after the queue has requeued the job.
		if reason != moveWorkerLoss {
			c.Recoverable = false
		}
	}
	if reason == moveSleep {
		q.finishSleepingAttempt(j)
	}
}

func moveChargesInfrastructure(j *Job) bool {
	if plannedStop(j) {
		return false
	}
	switch attemptMove(j) {
	case moveDeviceFault, moveWorkerLoss:
		return true
	case movePreemption, moveScarceHost, moveUpgradeDrain, moveSharedPressure, moveMaintenance, movePoolPressure:
		return false
	default:
		return true
	}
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
