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

// attemptMoveRequest is queue policy for one exact execution. Priority
// evidence and fault evidence are immutable once the stop is requested.
type attemptMoveRequest struct {
	reason   MoveReason
	detail   string
	cause    string
	priority *PriorityPreemption
	demand   *Job
	forTier  string
	fault    *DeviceFaultLoss
	fence    bool
}

func (q *Queue) requestAttemptMove(j *Job, move attemptMoveRequest) {
	if j.State != "running" && !(j.State == "stopping" && (move.fence || move.reason == moveSleep)) {
		return
	}
	q.touchJob(j.ID)
	now := q.clock.Now()
	if c := currentAttemptCopy(j); c != nil {
		if c.StoppedAt == nil {
			c.StoppedAt = &now
		}
		if c.StopRequestedAt == nil {
			c.StopRequestedAt = &now
		}
		c.Recoverable = false
		if move.reason != "" {
			c.MoveReason = move.reason
		}
		if move.cause != "" {
			c.StopCause = move.cause
		}
		if move.priority != nil {
			c.PriorityStop = move.priority
		}
		if move.fault != nil {
			c.DeviceFault = move.fault
		}
	}
	if j.State == "running" {
		grace := StopGrace
		if move.reason != "" {
			grace = q.moveGrace(j, move.reason)
		}
		deadline := now.Add(grace)
		j.StopAt, j.OwnerFrozen = &deadline, false
		j.State, j.Reason = "stopping", move.detail
	}
	if move.forTier != "" {
		j.PriorityPolicy = q.priorityMatch(j.Spec)
		q.s.Preemptions = append(q.s.Preemptions, Preemption{At: now, Job: j.ID, Project: j.Spec.Project, For: move.forTier})
	}
	if move.demand != nil {
		j.PreemptionCount++
		if move.reason == movePreemption {
			q.recordProductionBackoff(j, allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices), move.demand)
		}
	}
	if move.fence || move.reason == moveSleep {
		j.StopAt = &now
	}
	q.retainRelease(j)
	if move.reason == moveSleep {
		q.finishAttemptMove(j, workerSleepingReason, moveSleepFence, Result{}, false)
	}
}

type attemptMoveEnd uint8

const (
	moveReleased attemptMoveEnd = iota
	moveWorkerLost
	moveWorkerReplaced
	moveInterrupted
	moveSleepFence
	moveUncharged
)

// finishAttemptMove runs after the exact result or release fence has been
// checked, or after the queue has evidence that it cannot contact the owner.
// Fencing a copy does not prove it released its allocation.
func (q *Queue) finishAttemptMove(j *Job, why string, end attemptMoveEnd, r Result, learned bool) {
	q.touchJob(j.ID)
	// Ephemeral cleanup needs an accepted outcome before its final receipt.
	// The existing host release ledger keeps its physical charge until then.
	if r.ReleasePending && !j.ReleaseConfirmed && !j.Spec.ephemeral() {
		return
	}
	if cancelled(j) {
		q.finishCancellation(j)
		return
	}
	if wallTimeStopped(j) || end == moveSleepFence && wallTimeExpired(j, q.clock.Now()) {
		q.finishWallTime(j)
		return
	}
	if q.launchCapacityPending(j) && (end == moveWorkerLost || end == moveWorkerReplaced || end == moveSleepFence) {
		if end == moveWorkerLost {
			// Verification may still be outside the lock. A lost connection
			// adds no loss or release evidence to a validated refusal.
			for i := range j.Copies {
				j.Copies[i].Recoverable = false
			}
			q.retainRelease(j)
		} else {
			q.requeueLaunchCapacity(j)
		}
		return
	}
	if yieldMatches(j) && !j.ScarceHostYield.FinalReceived && end != moveSleepFence {
		j.ScarceHostYield.Hold = "final checkpoint/transport pending; release alone cannot resume work"
		j.Reason = "scarce_host_yield: " + j.ScarceHostYield.Hold
		return
	}
	if j.YieldPause != nil && !j.ReleaseConfirmed {
		return
	}

	c := currentAttemptCopy(j)
	fault := c != nil && c.DeviceFault != nil || attemptMove(j) == moveDeviceFault
	if !fault && end == moveReleased {
		q.recordSharedHostStop(j, r)
	}
	if !fault && (learned || why == memoryPressureCause && end == moveReleased) {
		q.retryMemoryStop(j, learned)
		return
	}
	planned := attemptMove(j)
	if planned == "" && j.Reason == "machine leaving" {
		planned = moveLeave
	}
	charge := end != moveUncharged && end != moveSleepFence && !plannedStop(j) && (planned == "" || fault)
	if end == moveWorkerLost {
		for i := range j.Copies {
			if j.Copies[i].Attempt == j.Attempt {
				j.Copies[i].Recoverable = j.State == "running"
			}
		}
	}
	if fault || end == moveInterrupted || j.State == "running" && (end == moveWorkerLost || end == moveWorkerReplaced) {
		j.Losses++
		q.chargeLoss(j)
	}
	if fault {
		owner := q.s.Machines[j.Machine]
		q.requeue(j, "accelerator driver fault; device quarantined", true)
		if j.State == "queued" && owner != nil {
			q.avoidHost(j, owner, "accelerator driver fault", 0)
		}
		return
	}
	q.requeue(j, why, charge)
}
