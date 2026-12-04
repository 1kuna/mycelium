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
	moveOwnerReturn       MoveReason = "owner_return"
	moveSleep             MoveReason = "sleep"
	moveLeave             MoveReason = "leave"
	movePreemption        MoveReason = "priority_preemption"
	moveScarceHost        MoveReason = "scarce_host_yield"
	moveUpgradeDrain      MoveReason = "upgrade_drain"
	moveSharedPressure    MoveReason = "shared_host_pressure"
	moveUnavailable       MoveReason = "availability_withdrawn"
	moveMaintenance       MoveReason = "maintenance"
	movePoolPressure      MoveReason = "memory_pool_pressure"
	moveDeviceFault       MoveReason = "device_fault"
	moveOperatorCancel    MoveReason = "operator_cancel"
	moveStartupOOM        MoveReason = "startup_device_oom"
	moveWallTime          MoveReason = "wall_time_limit"
	moveDeviceMaintenance MoveReason = "device_maintenance"
	moveAssignment        MoveReason = "assignment_files_unavailable"
	moveWorkerLoss        MoveReason = "worker_loss"
)

func (reason MoveReason) savesProgress() bool {
	switch reason {
	case "", moveUnavailable, moveSleep, moveAssignment, moveDeviceMaintenance, moveOperatorCancel, moveWallTime:
		return false
	default:
		return true
	}
}

func currentAttemptCopy(j *Job) *Copy {
	return attemptCopy(j, j.Attempt, j.Machine, j.Session)
}

func attemptCopy(j *Job, attempt int, machine, session string) *Copy {
	for i := range j.Copies {
		c := &j.Copies[i]
		if c.Attempt == attempt && c.Machine == machine && c.Session == session {
			return c
		}
	}
	return nil
}

func attemptMove(j *Job) MoveReason {
	if c := currentAttemptCopy(j); c != nil {
		return c.MoveReason
	}
	return ""
}

// plannedMoveStop is the retry fence for every intentional displacement. A
// move is a queue decision, so its attempt must not be charged as an
// infrastructure loss merely because the worker reports Interrupted.
func plannedMoveStop(j *Job) bool {
	switch attemptMove(j) {
	case moveOwnerReturn, moveSleep, moveLeave, movePreemption, moveScarceHost,
		moveUpgradeDrain, moveSharedPressure, moveUnavailable, moveMaintenance,
		movePoolPressure, moveOperatorCancel:
		return true
	default:
		return plannedMaintenanceStop(j) || plannedPriorityStop(j)
	}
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
	switch reason {
	case moveSleep:
		return 0 // The OS is taking this host away; use the last accepted save.
	case moveOperatorCancel, moveWallTime, moveAssignment, moveDeviceMaintenance:
		return StopGrace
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

type moveRequest struct {
	reason      MoveReason
	detail      string
	cause       string
	priority    *PriorityPreemption
	forPriority string
	fault       *DeviceFaultLoss
}

// Record intent against the current copy. Every live move reaches the worker
// through the same keyed directive. An existing delivery keeps its deadline.
func (q *Queue) requestMove(j *Job, move moveRequest) {
	if j.ReleaseConfirmed && move.reason != moveOperatorCancel ||
		j.State != "running" && !(j.State == "stopping" && move.reason == moveSleep) {
		return
	}
	q.touchJob(j.ID)
	if move.fault != nil && q.launchCapacityPending(j) {
		// Diagnostic verification already established a prelaunch refusal.
		// Keep its custody without turning it into a device loss.
		q.fenceMoveCopies(j)
		return
	}
	now := q.clock.Now()
	if j.State == "running" {
		at := now.Add(q.moveGrace(j, move.reason))
		j.StopAt, j.OwnerFrozen, j.State, j.Reason = &at, false, "stopping", move.detail
	}
	if c := currentAttemptCopy(j); c != nil {
		c.MoveReason, c.Recoverable = move.reason, false
		if c.StoppedAt == nil {
			c.StoppedAt = &now
		}
		if c.StopRequestedAt == nil {
			c.StopRequestedAt = &now
		}
		if c.StopCause == "" {
			c.StopCause = move.cause
		}
		if move.priority != nil {
			c.PriorityStop = move.priority
		}
		if move.fault != nil {
			c.DeviceFault = move.fault
		}
	}
	if move.forPriority != "" {
		j.PriorityPolicy = q.priorityMatch(j.Spec)
		q.s.Preemptions = append(q.s.Preemptions, Preemption{At: now, Job: j.ID, Project: j.Spec.Project, For: move.forPriority})
	}
	if move.fault != nil {
		q.fenceMoveCopies(j)
	} else {
		q.retainRelease(j)
	}
	if move.reason == moveSleep {
		// Fence the sleeping copy immediately. Its exact charge remains.
		j.StopAt = &now
		q.finishMove(j, moveOutcome{reason: moveSleep, detail: workerSleepingReason})
	}
}

// A builder lease has no checkpoint. Its exact preparation acknowledgement
// owns release, even after the command is withdrawn from the next plan.
func (q *Queue) requestPreparationMove(launch HostLaunch, stop *PriorityPreemption) {
	launch.PriorityStop = stop
	boundStop(&launch.StopAt, q.clock.Now())
	q.s.PreparationPlans[launch.Attempt] = launch
}

type moveRetry uint8

const (
	retryPlanned moveRetry = iota
	retryIfUnplanned
)

type moveOutcome struct {
	detail                                    string
	retry                                     moveRetry
	countLoss                                 bool
	reason                                    MoveReason
	workerGone, recordHostRun, replacedWorker bool
}

func (q *Queue) fenceMoveCopies(j *Job) {
	for i := range j.Copies {
		j.Copies[i].Recoverable = false
	}
	q.retainRelease(j)
}

func (q *Queue) finishMove(j *Job, move moveOutcome) {
	q.touchJob(j.ID)
	switch {
	case cancelled(j):
		q.finishCancellation(j)
		return
	case wallTimeStopped(j) || move.detail == workerSleepingReason && wallTimeExpired(j, q.clock.Now()):
		q.finishWallTime(j)
		return
	case q.launchCapacityPending(j) && move.workerGone:
		// A validated refusal may still be verifying diagnostics outside the
		// lock. Losing contact or a card adds neither loss nor release proof.
		q.fenceMoveCopies(j)
		return
	case q.launchCapacityPending(j) && (move.reason == moveSleep || move.replacedWorker):
		q.requeueLaunchCapacity(j)
		return
	case yieldMatches(j) && !j.ScarceHostYield.FinalReceived:
		j.ScarceHostYield.Hold = "final checkpoint/transport pending; release alone cannot resume work"
		j.Reason = "scarce_host_yield: " + j.ScarceHostYield.Hold
		return
	}
	copy := currentAttemptCopy(j)
	fault := copy != nil && copy.DeviceFault != nil
	charge := fault || move.retry == retryIfUnplanned && !plannedMoveStop(j)
	if move.workerGone && !fault {
		for i := range j.Copies {
			if c := &j.Copies[i]; c.Attempt == j.Attempt {
				c.Recoverable = j.State == "running"
			}
		}
		if move.countLoss && move.recordHostRun {
			q.recordHostRun(j, q.s.Machines[j.Machine].LastSeen, true)
		}
	}
	if charge && (move.countLoss || fault) {
		j.Losses++
		q.chargeLoss(j)
	}
	if move.reason != "" && !move.workerGone && copy != nil {
		copy.MoveReason, copy.Recoverable = move.reason, false
	}
	owner := q.s.Machines[j.Machine]
	if fault {
		move.detail = deviceFaultMoveDetail
	}
	q.requeue(j, move.detail, charge)
	if fault && j.State == "queued" && owner != nil {
		q.avoidHost(j, owner, "accelerator driver fault", 0)
	}
}

func (q *Queue) stoppingAttemptDirective(j *Job) AttemptDirective {
	return q.moveDirective(j, resultIdentity(j), *j.StopAt, q.clock.Now())
}

// Long polling, check-in and retained-release control all address the same
// exact copy. Only the current copy may accept a new checkpoint.
func (q *Queue) moveDirective(j *Job, identity Result, deadline, now time.Time) AttemptDirective {
	d := AttemptDirective{Execution: identity.Execution, Session: identity.Session,
		Stop: true, Kill: !now.Before(deadline), GraceSeconds: max(0, deadline.Sub(now).Seconds())}
	if j == nil {
		return d
	}
	d.UserCancel = cancelled(j)
	if c := attemptCopy(j, identity.Attempt, identity.Machine, identity.Session); c != nil {
		d.MoveReason, d.PriorityStop = c.MoveReason, c.PriorityStop
	}
	if j.Attempt == identity.Attempt && j.Machine == identity.Machine && j.Session == identity.Session && q.saveAndExit(j) {
		d.SaveAndExit, d.Kill = true, false
	}
	return d
}
