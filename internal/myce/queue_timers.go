package myce

import (
	"fmt"
	"time"

	"mycelium/internal/placement"
)

// Time-driven fences are timers. A row's next due time is indexed when the
// row commits: jobs in indexJob, machines when their row, their custody or
// their contact changes. A write group applies what came due at its clock
// reading before its first request, so a request that arrives after a
// deadline sees it applied without a pass over every job and machine. A
// request's own pass applies what its own edits made due, and a request that
// depends on a job's clock fence checks that job at its own clock reading.
//
// A due time is never later than the change it schedules. A row whose time
// has passed but whose other conditions still hold it (a quiet network,
// restart grace, a pending release) stays due, and the next group checks it
// again.

// dueNow schedules a row for the next group. It is not the zero time, which
// means "no timer".
var dueNow = time.Unix(0, 0)

func earliest(due *time.Time, at time.Time) {
	if !at.IsZero() && (due.IsZero() || at.Before(*due)) {
		*due = at
	}
}

// jobDue is the earliest time a job's own clock fences can change it: wall
// time, the stop, start and execution deadlines, give-up and a timed pause.
func (q *Queue) jobDue(j *Job) time.Time {
	var due time.Time
	if j == nil || terminal(j.State) {
		return due
	}
	at := func(t *time.Time) {
		if t != nil {
			earliest(&due, *t)
		}
	}
	live := !cancelled(j)
	switch j.State {
	case "running":
		if live {
			at(wallTimeDeadline(j))
		}
	case "stopping":
		if !j.ReleaseConfirmed && !plannedPriorityStop(j) && (attemptMove(j) == "" || !live) {
			at(j.StopAt)
		}
		if live && j.StartedAt == nil && j.Spec.Priority == "production" {
			at(j.Spec.GiveUpAt)
			if j.Spec.StartBy != nil && !absoluteStartBy(j) {
				earliest(&due, releaseWaitDeadline(j))
			}
		}
	case "queued", "paused":
		if !(j.Spec.childFanOut() && j.FanOut != nil && j.FanOut.Next > 0) {
			at(j.Spec.GiveUpAt)
		}
	}
	if j.State == "paused" && j.Pause != nil && j.Pause.Parent == "" {
		at(j.Pause.Until)
	}
	if !live {
		return due
	}
	capacityWaiting := j.State == "queued" && j.StartCapacityWaiting && !absoluteStartBy(j)
	fanOutParent := j.Spec.childFanOut() && j.FanOut != nil && !absoluteStartBy(j)
	if j.Spec.StartBy != nil && (j.State == "queued" || j.StartedAt == nil) && !capacityWaiting && !fanOutParent && !relativeStartPaused(j) {
		at(j.Spec.StartBy)
	}
	if check := j.Spec.ExtensionCheck; check != nil && check.Timeout != "" && j.StartedAt != nil {
		timeout, _ := time.ParseDuration(check.Timeout) // validated at submission
		earliest(&due, j.StartedAt.Add(timeout))
	}
	return due
}

// machineDue is the earliest time a machine's clock fences can change it:
// owner-signal and inventory freshness, an announced restart's grace, and
// loss. Loss needs the last contact plus the loss timeout, and the contact is
// never earlier than LastSeen.
func (q *Queue) machineDue(m *Machine, now time.Time) time.Time {
	var due time.Time
	if m == nil {
		return due
	}
	if a := machineAvailability(m); a != nil && a.Available && (a.Mode == "daily" || a.Signals.Laptop) {
		if a.Probe != nil && !a.Probe.valid() || now.Before(a.CheckedAt) {
			return dueNow
		}
		earliest(&due, a.CheckedAt.Add(a.Probe.freshness()))
	}
	if p := m.InventoryProbe; p != nil && (p.State == "ready" || p.State == "partial") {
		if !inventoryObservationFresh(p, now) {
			return dueNow
		}
		earliest(&due, p.At.Add(p.Probe.freshness()))
	}
	if r, ok := q.s.WorkerRestarts[m.ID]; ok {
		if m.Gone {
			return dueNow // The notice protects nothing; the timer drops it.
		}
		earliest(&due, r.At.Add(q.workerRestartGrace))
	}
	if m.Gone {
		return due
	}
	if q.unreported[m.ID] {
		return dueNow
	}
	if timeout := q.machineLossTimeout(m.ID); !m.LastSeen.IsZero() && timeout < time.Duration(1<<63-1) {
		earliest(&due, m.LastSeen.Add(timeout))
	}
	return due
}

func (q *Queue) markMachineTimer(id string) {
	if q.records == nil {
		return
	}
	if q.records.staleMachineTimers == nil {
		q.records.staleMachineTimers = map[string]bool{}
	}
	q.records.staleMachineTimers[id] = true
}

// Contact changes outside a transaction can shorten a machine's loss
// timeout. Caller holds contactMu.
func (q *Queue) markContactTimer(id string) {
	if q.contactTimers == nil {
		q.contactTimers = map[string]bool{}
	}
	q.contactTimers[id] = true
}

func (q *Queue) rescheduleMachines(now time.Time) {
	q.contactMu.Lock()
	contacts := q.contactTimers
	q.contactTimers = nil
	q.contactMu.Unlock()
	for id := range contacts {
		q.markMachineTimer(id)
	}
	for id := range q.records.staleMachineTimers {
		q.records.machineTimers.set(id, q.machineDue(q.s.Machines[id], now))
	}
	q.records.staleMachineTimers = nil
}

// reservationDue is the earliest unreleased reservation's lifetime end,
// recomputed after any reservation change.
func (q *Queue) reservationTimer() time.Time {
	if q.reservationsChanged {
		q.reservationsChanged = false
		q.reservationDue = time.Time{}
		for _, r := range q.s.Reservations {
			if r.ReleasedAt == nil {
				earliest(&q.reservationDue, r.ExpiresAt)
			}
		}
	}
	return q.reservationDue
}

func (q *Queue) timersDue(now time.Time) bool {
	if q.records == nil {
		q.rebuildRecords()
	}
	q.rescheduleMachines(now)
	if expired(nonZero(q.records.timers.next()), now) || expired(nonZero(q.records.machineTimers.next()), now) || expired(nonZero(q.reservationTimer()), now) {
		return true
	}
	for _, r := range q.s.BatchReleases {
		if !now.Before(r.Until) {
			return true
		}
	}
	return false
}

func nonZero(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// applyTimers runs in a write group's first member, before its request.
// Check-ins waiting in the group are reconnects, not survivors: each first
// decides whether the fleet it returns to was quiet, and its own pass then
// applies what stays due.
func (q *Queue) applyTimers(now time.Time) {
	if q.stopping.Load() || !q.timersDue(now) {
		return
	}
	q.networkQuiet = q.fleetQuiet(now, false)
	q.applyDue(now)
}

// applyDue applies every time-driven change due at now, in the order the
// fleet pass applied them: wall time, machines, stop deadlines, start
// deadlines, give-up and timed pauses, then reservations and release credit.
func (q *Queue) applyDue(now time.Time) {
	if q.stopping.Load() || !q.timersDue(now) {
		return
	}
	defer q.memoizeExtensionQualifications(nil)()
	var jobs []*Job
	for _, id := range q.records.timers.dueN(now, -1) {
		if j := q.s.Jobs[id]; j != nil {
			jobs = append(jobs, j)
		}
	}
	machines := q.records.machineTimers.dueN(now, -1)
	for _, j := range jobs {
		q.wallTimeTimer(j, now)
	}
	for _, id := range machines {
		if m := q.s.Machines[id]; m != nil {
			q.machineTimer(m, now)
		}
	}
	q.settleNetworkRecovery()
	for _, j := range jobs {
		q.stopDeadlineTimer(j, now)
	}
	q.settleMaintenance()
	plan := q.lazyStartPlan()
	for _, j := range jobs {
		q.startDeadlineTimer(j, now, plan)
	}
	q.settleMaintenance()
	for _, j := range jobs {
		q.giveUpTimer(j, now)
		if j.State == "paused" && j.Pause != nil && j.Pause.Parent == "" && expired(j.Pause.Until, now) {
			q.resumeJob(j)
		}
	}
	q.settleMaintenance()
	if expired(nonZero(q.reservationTimer()), now) && q.expireReservations(now) {
		q.maintainReservations()
	}
	for machine, release := range q.s.BatchReleases {
		if !now.Before(release.Until) {
			delete(q.s.BatchReleases, machine)
		}
	}
	q.settleMaintenance()
	q.refreshHostMemory()
	// A row still held by another condition stays due. Touched rows are
	// indexed again when this member merges.
	for _, j := range jobs {
		q.records.timers.set(j.ID, q.jobDue(j))
	}
	for _, id := range machines {
		q.records.machineTimers.set(id, q.machineDue(q.s.Machines[id], now))
	}
}

// applyTouchedTimers applies the clock fences a request's own edits made due:
// a requeue past give-up, a resumed or no-longer-waiting window that already
// ran out.
func (q *Queue) applyTouchedTimers() {
	if q.records == nil || !q.records.updating {
		return
	}
	now := q.clock.Now()
	var due []string
	for id := range q.records.jobs {
		if at := q.jobDue(q.s.Jobs[id]); !at.IsZero() && !now.Before(at) {
			due = append(due, id)
		}
	}
	for _, id := range due {
		q.applyJobTimer(id)
	}
}

// applyJobTimer checks one job's own clock fences at the request's own clock
// reading. Launch authorization and Started use it for the attempt they name.
func (q *Queue) applyJobTimer(id string) {
	j := q.s.Jobs[id]
	if j == nil {
		return
	}
	now := q.clock.Now()
	if due := q.jobDue(j); due.IsZero() || now.Before(due) {
		return
	}
	q.wallTimeTimer(j, now)
	q.stopDeadlineTimer(j, now)
	q.startDeadlineTimer(j, now, q.lazyStartPlan())
	q.giveUpTimer(j, now)
	q.settleMaintenance()
}

func (q *Queue) wallTimeTimer(j *Job, now time.Time) {
	if j.State == "running" && !cancelled(j) && wallTimeExpired(j, now) {
		q.moveAttempt(j, moveOrder{cause: wallTimeLimit, why: wallTimeLimit})
		j.ExecutionCause = wallTimeCause()
	}
}

// Machine attempts retain their exact device and host charge through kill;
// only their release acknowledgement can retire the stopping attempt. Shared
// handover preserves the same release fence for live legacy sessions. An
// expired stop deadline orders a kill; it is not release evidence.
func (q *Queue) stopDeadlineTimer(j *Job, now time.Time) {
	m := q.s.Machines[j.Machine]
	sharedLiveWorker := q.sharedWriter != nil && m != nil && !m.Gone
	if !j.ReleaseConfirmed && !sharedLiveWorker && !q.saveAndExit(j) && (m == nil || m.Devices == nil) && !q.networkQuiet && !q.unreported[j.Machine] && j.State == "stopping" && !plannedPriorityStop(j) && (attemptMove(j) == "" || cancelled(j)) && expired(j.StopAt, now) {
		if cancelled(j) {
			q.finishCancellation(j)
		} else {
			q.retry(j, j.Reason)
		}
	}
}

// Device recovery resolves competing absolute cutoffs before the generic
// queued/paused expiry. Every terminal decision carries its own timestamp.
func (q *Queue) giveUpTimer(j *Job, now time.Time) {
	if (j.State == "queued" || j.State == "paused") && !(j.Spec.childFanOut() && j.FanOut != nil && j.FanOut.Next > 0) && expired(j.Spec.GiveUpAt, now) {
		q.touchJob(j.ID)
		j.State, j.Reason, j.FinishedAt = "failed", "give-up time reached", &now
	}
}

func (q *Queue) startDeadlineTimer(j *Job, now time.Time, plan func() (placement.Plan, map[string]bool)) {
	if j.State == "queued" && j.Spec.StartBy != nil && !absoluteStartBy(j) {
		p, starts := plan()
		q.updateStartCapacity(j, now, p, starts)
	} else if j.State == "stopping" && j.StartedAt == nil {
		q.updateStartCapacity(j, now, placement.Plan{}, nil)
	}
	q.expireStartDeadline(j, now, plan)
}

// The plan is computed once, and only for a queued job whose relative window
// came due: capacity waiting pauses that window.
func (q *Queue) lazyStartPlan() func() (placement.Plan, map[string]bool) {
	var plan placement.Plan
	var starts map[string]bool
	return func() (placement.Plan, map[string]bool) {
		if starts == nil {
			plan, _ = q.planPlacement()
			starts = make(map[string]bool, len(plan.Starts))
			for _, start := range plan.Starts {
				starts[start.Job] = true
			}
		}
		return plan, starts
	}
}

// machineTimer applies a machine's owner-signal and inventory freshness, an
// announced restart's lapse and worker loss.
func (q *Queue) machineTimer(m *Machine, now time.Time) {
	if a := machineAvailability(m); a != nil && a.Available && (a.Mode == "daily" || a.Signals.Laptop) && !hostAvailabilityFresh(m, now) {
		q.touchMachine(m.ID)
		a.Available = false
		a.Reason = ownerSignalsStale
	}
	q.withdrawUnavailable(m)
	if p := m.InventoryProbe; p != nil && (p.State == "ready" || p.State == "partial") && !inventoryObservationFresh(p, now) {
		q.touchMachine(m.ID)
		p.State = "stale"
	}
	unreported := q.unreported[m.ID]
	if q.retainWorkerHandover(m) {
		return // Service replacement cannot turn live custody into a retry.
	}
	restartLapsed := q.settleWorkerRestart(m, now)
	grace := q.restartProtectsWorker(m, now) || q.workerRestartHeld(m, now)
	restartExpired := unreported && !grace
	if m.Gone || grace || !restartExpired && (q.networkQuiet || !q.workerSuspect(m, now) || now.Sub(q.lastContact(m, now)) < q.machineLossTimeout(m.ID)) {
		return
	}
	q.touchMachine(m.ID)
	m.Gone = true
	q.discontinueContactCadence(m.ID)
	q.clearPreemptionPlacements(m.ID, m.Session)
	delete(q.unreported, m.ID)
	reason := queueRestartLossReason
	if !restartExpired {
		quiet := q.machineLossTimeout(m.ID)
		if restartLapsed {
			quiet = max(quiet, q.workerRestartGrace)
		}
		reason = fmt.Sprintf("machine quiet for %s", quiet)
	}
	for _, j := range q.liveJobs() {
		if j.Machine == m.ID && j.Session == m.Session && (j.State == "running" || j.State == "stopping") {
			if j.State == "running" && !restartExpired && !cancelled(j) && !q.launchCapacityPending(j) {
				q.recordHostRun(j, m.LastSeen, true)
			}
			q.settleGone(j, causeWorkerLoss, reason)
		}
	}
}

// A fleet-wide recovery ends once every present worker has reported since.
func (q *Queue) settleNetworkRecovery() {
	if q.s.NetworkRecoveryAt.IsZero() {
		return
	}
	for _, m := range q.s.Machines {
		if !m.Gone && !m.Leaving && m.LastSeen.Before(q.s.NetworkRecoveryAt) {
			return
		}
	}
	q.s.NetworkRecoveryAt = time.Time{}
}
