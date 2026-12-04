package myce

import (
	"math"
	"time"
)

// One move path. Every cause that stops or moves an attempt is a row in
// moveCauses. moveAttempt asks a live process to save, waits a bounded grace
// and stops it. settleGone ends an execution that is already gone (worker
// loss, device fault) or frozen with its host (sleep). Both leave exact
// release to the worker's release receipt (retainRelease) and end in
// retry/requeue, which owns retry accounting, owner pauses, launch-capacity
// holds and attempt fencing. The cause is written to the attempt's copy, so
// the outcome reads the same row after a queue restart. A cause keeps only
// what is truly different about it here, as data.

// MoveReason is what the worker is told. Its values are the worker protocol.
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
)

// Causes not named by their own subsystem. Copy.StopCause holds the key.
const (
	causeLeave       = "leave"
	causeOwnerReturn = "owner_return"
	causeUnavailable = "availability_withdrawn"
	causeSleep       = "sleep"
	causeUpgrade     = "upgrade_drain"
	causeCancel      = "cancel"
	causeAssignment  = "assignment_unavailable"
	causeDeviceFault = "device_fault"
	causeWorkerLoss  = "worker_loss"
	causeRestart     = "worker_restart"
	causeInterrupted = "execution_interrupted"
)

type moveGrace uint8

const (
	graceSave    moveGrace = iota // the job's measured save time, else graceControl
	graceControl                  // no save asked: deliver TERM and report release
	graceStop                     // StopGrace: TERM, then KILL
	graceNone                     // the host is going now; the last accepted save counts
)

type moveRetry uint8

const (
	retryCharged moveRetry = iota // its requeue spends an infrastructure retry
	retryFree                     // its requeue spends nothing
	retryPlanned                  // a planned stop: spends nothing and keeps the recovery window
)

type moveFence uint8

const (
	fenceExecution   moveFence = iota // the gone execution's copies on its worker session
	fenceAll                          // every copy: no execution of this job may be adopted again
	fenceKeepRunning                  // the lost worker may come back with the running execution
)

type moveCause struct {
	move        MoveReason // told to the worker; "" is a plain stop that asks for no save
	grace       moveGrace
	retry       moveRetry
	tiered      bool // demand asked for the room: counted, and refused when the policy ranks that demand lower
	operator    bool // operator-planned maintenance: history marks an operator stop and the requeue resumes first
	polite      bool // history marks a polite stop
	lost        bool // a failure took the execution: a running attempt is charged a loss
	fence       moveFence
	awaitResult bool // a launch-capacity refusal can still report; hold instead of requeueing
	released    bool // the replacing worker session already confirmed the old one's cleanup
	awaitFinal  bool // a release alone does not requeue: wait for the result that publishes the final save
}

var moveCauses = map[string]moveCause{
	priorityPreemptionCause:    {move: movePreemption, retry: retryPlanned, tiered: true},
	scarceHostYieldCause:       {move: moveScarceHost, retry: retryPlanned, tiered: true, awaitFinal: true},
	sharedHostPressureCause:    {move: moveSharedPressure, retry: retryPlanned},
	memoryPressureCause:        {move: movePoolPressure, retry: retryPlanned},
	maintenanceStopCause:       {move: moveMaintenance, retry: retryPlanned, operator: true},
	reservationStopCause:       {move: moveMaintenance, retry: retryPlanned, operator: true},
	causeUpgrade:               {move: moveUpgradeDrain, retry: retryPlanned, operator: true},
	deviceMaintenanceStopCause: {grace: graceStop, retry: retryPlanned, operator: true},
	causeLeave:                 {move: moveLeave, retry: retryFree, polite: true},
	causeOwnerReturn:           {move: moveOwnerReturn, retry: retryFree, polite: true},
	causeUnavailable:           {move: moveUnavailable, grace: graceControl, polite: true},
	causeSleep:                 {move: moveSleep, grace: graceNone, retry: retryFree},
	causeCancel:                {grace: graceStop},
	wallTimeLimit:              {grace: graceStop},
	causeAssignment:            {grace: graceStop},
	causeDeviceFault:           {lost: true, fence: fenceAll, awaitResult: true},
	causeWorkerLoss:            {lost: true, fence: fenceKeepRunning, awaitResult: true},
	causeRestart:               {lost: true, released: true},
	causeInterrupted:           {lost: true},
	startupDeviceOOM:           {retry: retryFree},
}

// stopCause is the row for the current attempt's recorded cause. The previous
// queue recorded only what it told the worker for leave, owner return, sleep
// and availability moves, and only a priority record for some planned stops.
func stopCause(j *Job) moveCause {
	c := currentAttemptCopy(j)
	if c == nil {
		return moveCause{}
	}
	if row, ok := moveCauses[c.StopCause]; ok {
		return row
	}
	if c.PriorityStop != nil {
		return moveCause{retry: retryPlanned, tiered: true}
	}
	for _, row := range moveCauses {
		if c.MoveReason != "" && row.move == c.MoveReason {
			return row
		}
	}
	return moveCause{}
}

func plannedStop(j *Job) bool            { return stopCause(j).retry == retryPlanned }
func plannedMaintenanceStop(j *Job) bool { return stopCause(j).operator }

// These are queue-written stop records, not worker error text. This diagnostic
// provenance does not establish signal delivery or change retry charging.
func historyPlannedStop(j *Job) bool {
	return j.State == "stopping" && stopCause(j).polite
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

func (q *Queue) moveGrace(j *Job, grace moveGrace) time.Duration {
	switch grace {
	case graceNone:
		return 0
	case graceStop:
		return StopGrace
	case graceSave:
		if g := measuredMoveGrace(j); j.Spec.Resumable && g > 0 {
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

// moveOrder is one request to move an attempt. stop and demand are set when
// another demand asked for the room; asker labels it in the preemption log.
type moveOrder struct {
	cause  string
	why    string
	stop   *PriorityPreemption
	demand *Spec
	asker  string
	rank   bool // a same-tier rank move: it doesn't count toward tiered repeat-stop protection
}

// moveAttempt asks a running attempt to save and stop. The stop is intent,
// never release: the worker's receipt still decides when its resources are
// free. A stopping attempt keeps its cause and deadline, except that demand
// asking for the room may bring a cancelled attempt's deadline forward. An XPU
// kernel has no safe point we can prove, so its deadline is never shortened.
// It reports whether the attempt moved.
func (q *Queue) moveAttempt(j *Job, o moveOrder) bool {
	row := moveCauses[o.cause]
	q.touchJob(j.ID)
	now := q.clock.Now()
	if j.State == "stopping" && cancelled(j) && row.tiered && !xpuAttempt(q.s.Machines[j.Machine], j) {
		boundStop(&j.StopAt, now.Add(q.moveGrace(j, row.grace)))
		return false
	}
	if j.State != "running" {
		return false
	}
	// Demand that the priority policy ranks lower never stops a running attempt.
	if row.tiered && (o.demand == nil || q.comparePriority(*o.demand, j.Spec) > 0) {
		return false
	}
	if c := recordCause(j, o.cause); c != nil {
		if o.stop != nil {
			c.PriorityStop = o.stop
		}
		c.Recoverable = false
		if c.StoppedAt == nil {
			c.StoppedAt = &now
		}
		if c.StopRequestedAt == nil {
			c.StopRequestedAt = &now
		}
	}
	if o.stop != nil {
		j.PriorityPolicy = q.priorityMatch(j.Spec)
		if o.cause != memoryPressureCause {
			q.s.Preemptions = append(q.s.Preemptions, Preemption{At: now, Job: j.ID, Project: j.Spec.Project, For: o.asker})
		}
	}
	if row.tiered && !o.rank {
		j.PreemptionCount++
	}
	at := now.Add(q.moveGrace(j, row.grace))
	j.StopAt = &at
	j.OwnerFrozen = false
	j.State = "stopping"
	j.Reason = o.why
	return true
}

func xpuAttempt(m *Machine, j *Job) bool {
	m = allocationMachine(m, j.AllocatedDevices)
	return m != nil && m.GPU == "xpu" && !j.Spec.Needs.cpuOnly()
}

// settleGone ends an attempt without waiting for its result: the execution is
// gone, or frozen with a host that is going to sleep. Custody stays retained
// until the worker reports the exact release.
func (q *Queue) settleGone(j *Job, cause, why string) {
	row := moveCauses[cause]
	q.touchJob(j.ID)
	now := q.clock.Now()
	running := j.State == "running"
	recordCause(j, cause)
	for i := range j.Copies {
		c := &j.Copies[i]
		switch row.fence {
		case fenceKeepRunning:
			if c.Attempt == j.Attempt {
				c.Recoverable = running
			}
		case fenceAll:
			c.Recoverable = false
		default:
			c.Recoverable = c.Recoverable && (c.Machine != j.Machine || c.Session != j.Session)
		}
	}
	if !row.lost {
		// Fence this copy now. Its charge remains until its own release arrives.
		j.StopAt = &now
	}
	if !row.released {
		q.retainRelease(j)
	}
	switch {
	case cancelled(j):
		q.finishCancellation(j)
	case wallTimeStopped(j) || wallTimeExpired(j, now):
		q.finishWallTime(j)
	case q.launchCapacityPending(j):
		// A validated refusal is not a loss. Wait for its result where one can
		// still arrive; otherwise wait for capacity now.
		for i := range j.Copies {
			j.Copies[i].Recoverable = false
		}
		if !row.awaitResult {
			q.requeue(j, launchCapacityWaitReason, false)
		}
	default:
		q.requeueFor(j, row, why, running)
	}
}

// recordCause writes the attempt's stop cause, and what the worker is told, to
// its copy. A stopping attempt keeps its first cause, so a later cause cannot
// change its accounting. A running attempt has no live stop: a cause left on
// its copy is from a loss the worker came back from, and the new cause wins.
func recordCause(j *Job, cause string) *Copy {
	c := currentAttemptCopy(j)
	if c != nil {
		if cause == causeCancel {
			c.StopCause = cause
			c.MoveReason = ""
		} else if c.StopCause == "" || j.State == "running" {
			c.StopCause = cause
			if move := moveCauses[cause].move; move != "" {
				c.MoveReason = move
			}
		}
	}
	return c
}

// endAttempt requeues an attempt whose process already exited for cause, as
// its result reports. The process ran to that exit, so a loss is charged.
func (q *Queue) endAttempt(j *Job, cause, why string) {
	if c := recordCause(j, cause); c != nil {
		c.Recoverable = false
	}
	q.requeueFor(j, moveCauses[cause], why, true)
}

// requeueFor is the tail of every move. A stopping attempt was already being
// stopped when its execution went away, so only a live one is charged a loss.
func (q *Queue) requeueFor(j *Job, row moveCause, why string, live bool) {
	if !row.lost {
		q.requeue(j, why, row.retry == retryCharged)
		return
	}
	if live {
		j.Losses++
		q.chargeLoss(j)
	}
	q.retry(j, why)
}

// stopPreparation records a planned stop of a started preparation launch.
func (q *Queue) stopPreparation(l *HostLaunch, stop *PriorityPreemption) {
	l.PriorityStop = stop
	boundStop(&l.StopAt, q.clock.Now())
	q.s.PreparationPlans[l.Attempt] = *l
}
