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
	moveOperatorCancel MoveReason = "operator_cancel"
	moveDeviceFault    MoveReason = "device_fault"
	moveStartupOOM     MoveReason = "startup_device_oom"
	moveWorkerLoss     MoveReason = "worker_loss"
)

// moveCause is the queue's single stop/move policy.  Callers select a cause
// and supply only the evidence that is unique to it.  Signal delivery,
// checkpoint publication, release custody and the eventual retry all use the
// same attempt identity and lifecycle below.
type moveCause struct {
	reason               MoveReason
	detail               string
	grace                time.Duration
	graceSet             bool
	chargeInfrastructure bool
	planned              bool
	fenceCopies          bool
	requeueReason        string
	operator             bool
}

type movePolicy struct {
	planned              bool
	chargeInfrastructure bool
	fenceCopies          bool
	operator             bool
}

var movePolicies = map[MoveReason]movePolicy{
	movePreemption:     {planned: true, fenceCopies: true},
	moveScarceHost:     {planned: true, fenceCopies: true},
	moveSharedPressure: {planned: true, fenceCopies: true},
	movePoolPressure:   {planned: true, fenceCopies: true},
	moveLeave:          {planned: true, fenceCopies: true},
	moveUpgradeDrain:   {planned: true, fenceCopies: true},
	moveOwnerReturn:    {planned: true, fenceCopies: true},
	moveUnavailable:    {planned: true, fenceCopies: true},
	moveMaintenance:    {planned: true, fenceCopies: true},
	moveSleep:          {planned: true, fenceCopies: true},
	moveDeviceFault:    {chargeInfrastructure: true, fenceCopies: true},
	moveStartupOOM:     {fenceCopies: true},
	moveWorkerLoss:     {chargeInfrastructure: true, fenceCopies: true},
	moveOperatorCancel: {fenceCopies: true, operator: true},
}

func causeForMove(j *Job, reason MoveReason, detail string) moveCause {
	policy := movePolicies[reason]
	c := moveCause{reason: reason, detail: detail, planned: policy.planned, fenceCopies: policy.fenceCopies, chargeInfrastructure: policy.chargeInfrastructure, operator: policy.operator}
	switch reason {
	case moveOperatorCancel:
		c.grace, c.graceSet = StopGrace, true
	case moveDeviceFault:
		c.requeueReason = "accelerator driver fault; device quarantined"
	case moveStartupOOM:
		c.requeueReason = startupDeviceOOM
	case moveWorkerLoss:
		c.chargeInfrastructure, c.requeueReason = true, detail
	case moveSleep:
		c.grace, c.graceSet, c.requeueReason = 0, true, workerSleepingReason
	}
	if c.requeueReason == "" {
		c.requeueReason = detail
	}
	return c
}

func moveChargeInfrastructure(reason MoveReason) bool {
	return reason == moveDeviceFault || reason == moveWorkerLoss
}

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

// moveAttempt is the only queue entry point that starts a controlled stop.
// It records the exact cause before asking the worker to checkpoint, then lets
// the existing release/reconcile path settle the attempt.
func (q *Queue) moveAttempt(j *Job, cause moveCause) {
	if j == nil {
		return
	}
	q.touchJob(j.ID)
	if !cause.graceSet && j.State == "running" {
		cause.grace = q.moveGrace(j, cause.reason)
	}
	if j.State == "running" {
		now := q.clock.Now()
		if c := currentAttemptCopy(j); c != nil {
			if c.StoppedAt == nil {
				c.StoppedAt = &now
			}
			if c.StopRequestedAt == nil {
				c.StopRequestedAt = &now
			}
		}
		deadline := now.Add(cause.grace)
		j.StopAt = &deadline
		j.OwnerFrozen = false
		j.State = "stopping"
		j.Reason = cause.detail
	} else if j.State != "stopping" {
		return
	}
	if c := currentAttemptCopy(j); c != nil {
		c.MoveReason = cause.reason
		if cause.detail != "" {
			c.StopCause = cause.detail
		}
		c.Recoverable = false
	}
	if cause.fenceCopies {
		for i := range j.Copies {
			if j.Copies[i].Attempt == j.Attempt && j.Copies[i].Machine == j.Machine && j.Copies[i].Session == j.Session {
				j.Copies[i].Recoverable = false
			}
		}
	}
	if cause.reason == moveSleep {
		now := q.clock.Now()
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
}

func (q *Queue) movePreparation(p *HostLaunch, cause moveCause) {
	if p == nil || !p.Started {
		return
	}
	now := q.clock.Now()
	deadline := now.Add(cause.grace)
	if !cause.graceSet {
		deadline = now
	}
	boundStop(&p.StopAt, deadline)
}

func stopCause(detail string) moveCause {
	return moveCause{detail: detail, grace: StopGrace, graceSet: true}
}

// settleMoved handles causes discovered after the process has already gone
// away, such as a worker loss or startup device OOM.  It intentionally calls
// the same requeue tail used after an acknowledged stop.
func (q *Queue) settleMoved(j *Job, cause moveCause) {
	if j == nil {
		return
	}
	q.touchJob(j.ID)
	if c := currentAttemptCopy(j); c != nil {
		c.MoveReason = cause.reason
		c.Recoverable = false
		if cause.detail != "" {
			c.StopCause = cause.detail
		}
	}
	if cause.operator {
		q.finishCancellation(j)
		return
	}
	q.requeue(j, cause.requeueReason, cause.chargeInfrastructure)
}
