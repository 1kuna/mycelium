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
	moveCancel         MoveReason = "cancel"
	moveDeviceFault    MoveReason = "device_fault"
	moveStartupOOM     MoveReason = startupDeviceOOM
	moveWorkerLoss     MoveReason = "worker_loss"
)

func attemptMove(j *Job) MoveReason {
	if c := currentAttemptCopy(j); c != nil {
		return c.MoveReason
	}
	return ""
}

func plannedStop(j *Job) bool {
	switch attemptMove(j) {
	case moveOwnerReturn, moveSleep, moveCancel, moveStartupOOM:
		return true
	case moveLeave:
		// Forced leave can interrupt a command with no save contract. Keep
		// its existing retry charge.
		return j.Spec.Resumable
	case "":
		// Old queues can have persisted a graceful leave without its move reason.
		if j.Spec.Resumable && j.State == "stopping" && j.Reason == "machine leaving" {
			return true
		}
	}
	return plannedMaintenanceStop(j) || plannedPriorityStop(j)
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
	if reason == "" || reason == moveCancel {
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

// moveRequest carries queue intent. Demand accounting is recorded once, when
// the live execution changes state.
type moveRequest struct {
	reason   MoveReason
	detail   string
	cause    string
	priority *PriorityPreemption
	forTier  string
}

func (q *Queue) requestMove(j *Job, move moveRequest) {
	if j.State != "running" {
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
		if move.cause != "" {
			c.StopCause = move.cause
		}
		if move.priority != nil {
			c.PriorityStop = move.priority
		}
		if move.reason != "" || move.cause == wallTimeLimit {
			c.Recoverable = false
			if move.reason != moveCancel {
				c.MoveReason = move.reason
			}
		}
	}
	if move.forTier != "" {
		j.PriorityPolicy = q.priorityMatch(j.Spec)
		q.s.Preemptions = append(q.s.Preemptions, Preemption{At: now, Job: j.ID, Project: j.Spec.Project, For: move.forTier})
	}
	deadline := now.Add(q.moveGrace(j, move.reason))
	j.StopAt, j.OwnerFrozen, j.State, j.Reason = &deadline, false, "stopping", move.detail
}

type moveEnd struct {
	reason MoveReason
	detail string
	// A fault or a lost running execution spends one loss. A device fault
	// fences all copies, while heartbeat loss can still permit recovery.
	lost        bool
	recoverable bool
	retain      bool
	avoid       string
	avoidFor    time.Duration
	fault       *DeviceFaultLoss
}

func (q *Queue) finishMove(j *Job, end moveEnd) {
	q.touchJob(j.ID)
	if end.retain {
		q.retainRelease(j)
	}
	if cancelled(j) {
		q.finishCancellation(j)
		return
	}
	if wallTimeStopped(j) || end.reason == moveSleep && wallTimeExpired(j, q.clock.Now()) {
		q.finishWallTime(j)
		return
	}
	if yieldMatches(j) && !j.ScarceHostYield.FinalReceived {
		j.ScarceHostYield.Hold = "final checkpoint/transport pending; release alone cannot resume work"
		j.Reason = "scarce_host_yield: " + j.ScarceHostYield.Hold
		return
	}
	planned := plannedStop(j)
	if c := currentAttemptCopy(j); c != nil && end.reason != "" {
		// Only a move with possible checkpoint replay is sent back to the
		// worker. A fenced device fault and a startup refusal settle custody.
		switch end.reason {
		case moveOwnerReturn, moveSharedPressure, moveSleep:
			if c.MoveReason == "" {
				c.MoveReason = end.reason
			}
		}
		c.Recoverable = end.recoverable
	}
	if end.lost {
		j.Losses++
		q.chargeLoss(j)
	}
	owner := q.s.Machines[j.Machine]
	attempt := resultIdentity(j)
	charge := !planned
	switch end.reason {
	case moveSleep, moveOwnerReturn, moveSharedPressure, moveStartupOOM, movePoolPressure:
		charge = false
	case moveDeviceFault:
		charge = true
	}
	q.requeue(j, end.detail, charge)
	if end.avoid != "" && owner != nil && j.State == "queued" {
		q.avoidHost(j, owner, end.avoid, end.avoidFor)
	}
	if end.fault != nil {
		for i := range j.AttemptHistory {
			h := &j.AttemptHistory[i]
			if h.Attempt == attempt.Attempt && h.Machine == attempt.Machine && h.Session == attempt.Session {
				h.DeviceFault = end.fault
				break
			}
		}
	}
}

// Preparations own the same placement turn until their exact report settles,
// but have no payload checkpoint. An unstarted offer has no execution to stop.
func (q *Queue) stopPreparation(l HostLaunch, stop *PriorityPreemption) {
	if !l.Started {
		delete(q.s.PreparationPlans, l.Attempt)
		return
	}
	l.PriorityStop = stop
	boundStop(&l.StopAt, q.clock.Now())
	q.s.PreparationPlans[l.Attempt] = l
}

func (q *Queue) moveDirective(r Result, deadline, now time.Time) AttemptDirective {
	d := AttemptDirective{Execution: r.Execution, Session: r.Session, Stop: true,
		Kill: !now.Before(deadline), GraceSeconds: max(0, deadline.Sub(now).Seconds())}
	if j := q.s.Jobs[r.ID]; j != nil {
		d.UserCancel = cancelled(j)
		if j.Attempt == r.Attempt && j.Machine == r.Machine && j.Session == r.Session && q.saveAndExit(j) {
			d.SaveAndExit, d.Kill = true, false
		}
		for _, c := range j.Copies {
			if c.Attempt == r.Attempt && c.Machine == r.Machine && c.Session == r.Session {
				d.MoveReason, d.PriorityStop = c.MoveReason, c.PriorityStop
				break
			}
		}
	}
	return d
}
