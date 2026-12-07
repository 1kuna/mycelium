package myce

import (
	"fmt"
	"time"

	"mycelium/internal/placement"
)

// jobDue is the earliest time a job's clock fences can change it, indexed
// when its row commits: wall time, stop, start and execution deadlines,
// give-up and a timed pause.
func (q *Queue) jobDue(j *Job) (due time.Time) {
	at := func(t *time.Time) {
		if t != nil && (due.IsZero() || t.Before(due)) {
			due = *t
		}
	}
	if j == nil || terminal(j.State) {
		return
	}
	live, unstarted := !cancelled(j), j.StartedAt == nil
	switch j.State {
	case "running":
		if live {
			at(wallTimeDeadline(j))
		}
	case "stopping":
		if !j.ReleaseConfirmed && !plannedPriorityStop(j) && (attemptMove(j) == "" || !live) {
			at(j.StopAt)
		}
		if live && unstarted && j.Spec.Priority == "production" {
			at(j.Spec.GiveUpAt)
			if wait := releaseWaitDeadline(j); !wait.IsZero() && j.Spec.StartBy != nil && !absoluteStartBy(j) {
				at(&wait)
			}
		}
	case "queued", "paused":
		if !(j.Spec.childFanOut() && j.FanOut != nil && j.FanOut.Next > 0) {
			at(j.Spec.GiveUpAt)
		}
		if j.Pause != nil && j.Pause.Parent == "" {
			at(j.Pause.Until)
		}
	}
	waiting := j.State == "queued" && j.StartCapacityWaiting || j.Spec.childFanOut() && j.FanOut != nil
	if live && (j.State == "queued" || unstarted) && !(waiting && !absoluteStartBy(j)) && !relativeStartPaused(j) {
		at(j.Spec.StartBy)
	}
	if check := j.Spec.ExtensionCheck; live && check != nil && check.Timeout != "" && !unstarted {
		timeout, _ := time.ParseDuration(check.Timeout) // validated at submission
		end := j.StartedAt.Add(timeout)
		at(&end)
	}
	return
}

// machineDue reports whether a machine's owner-signal or inventory freshness,
// a handover, a restart without a report, or silence past its loss timeout
// may act now.
func (q *Queue) machineDue(m *Machine, now time.Time) bool {
	if a := machineAvailability(m); a != nil && a.Available && (a.Mode == "daily" || a.Signals.Laptop) && !hostAvailabilityFresh(m, now) {
		return true
	}
	if p := m.InventoryProbe; p != nil && (p.State == "ready" || p.State == "partial") && !inventoryObservationFresh(p, now) {
		return true
	}
	if _, ok := q.s.WorkerHandovers[m.ID]; ok {
		return true
	}
	return !m.Gone && (q.unreported[m.ID] || !m.LastSeen.IsZero() && now.Sub(m.LastSeen) >= q.machineLossTimeout(m.ID))
}

// applyDue applies every clock fence due at the member's clock reading, in
// the fleet pass's order. Rows this member touched are timed first, so a
// request's own edits and the job it names are checked at its own reading. A
// job another condition still holds (a quiet network, a pending release)
// stays due.
func (q *Queue) applyDue(assess func(time.Time)) {
	if q.stopping.Load() {
		return
	}
	now := q.clock.Now()
	for id := range q.records.jobs {
		q.records.timers.set(id, q.jobDue(q.s.Jobs[id]))
	}
	var jobs []*Job
	for _, id := range q.records.timers.dueN(now, -1) {
		if j := q.s.Jobs[id]; j != nil {
			jobs = append(jobs, j)
		}
	}
	var machines []*Machine
	for _, m := range q.s.Machines {
		if q.machineDue(m, now) {
			machines = append(machines, m)
		}
	}
	q.settleNetworkRecovery()
	acted := q.expireReservations(now)
	for machine, release := range q.s.BatchReleases {
		if !now.Before(release.Until) {
			delete(q.s.BatchReleases, machine)
			acted = true
		}
	}
	if len(jobs) == 0 && len(machines) == 0 && !acted {
		return
	}
	defer q.memoizeExtensionQualifications(nil)()
	if assess != nil && len(jobs)+len(machines) != 0 {
		assess(now)
	}
	for _, j := range jobs {
		if j.State == "running" && !cancelled(j) && wallTimeExpired(j, now) {
			q.moveAttempt(j, moveOrder{cause: wallTimeLimit, why: wallTimeLimit})
			j.ExecutionCause = wallTimeCause()
		}
	}
	for _, m := range machines {
		q.machineTimer(m, now)
	}
	for _, j := range jobs {
		q.jobTimer(j, now)
		q.records.timers.set(j.ID, q.jobDue(j))
	}
	if acted {
		q.maintainReservations()
	}
	q.settleMaintenance()
	q.refreshHostMemory()
}

// jobTimer applies a job's stop deadline, start deadlines, give-up and timed
// pause. An expired stop deadline orders a kill; it is not release evidence.
func (q *Queue) jobTimer(j *Job, now time.Time) {
	m := q.s.Machines[j.Machine]
	sharedLiveWorker := q.sharedWriter != nil && m != nil && !m.Gone
	if !j.ReleaseConfirmed && !sharedLiveWorker && !q.saveAndExit(j) && (m == nil || m.Devices == nil) && !q.networkQuiet && !q.unreported[j.Machine] && j.State == "stopping" && !plannedPriorityStop(j) && (attemptMove(j) == "" || cancelled(j)) && expired(j.StopAt, now) {
		if cancelled(j) {
			q.finishCancellation(j)
		} else {
			q.retry(j, j.Reason)
		}
	}
	q.settleMaintenance()
	// A queued window's capacity wait and failure reason read the plan.
	var plan placement.Plan
	if j.State == "queued" && j.Spec.StartBy != nil {
		var starts map[string]bool
		plan, starts = q.startPlan()
		q.updateStartCapacity(j, now, plan, starts)
	} else if j.State == "stopping" && j.StartedAt == nil {
		q.updateStartCapacity(j, now, plan, nil)
	}
	q.expireStartDeadline(j, now, plan)
	// Device recovery resolves competing absolute cutoffs before the generic
	// queued/paused expiry.
	if (j.State == "queued" || j.State == "paused") && !(j.Spec.childFanOut() && j.FanOut != nil && j.FanOut.Next > 0) && expired(j.Spec.GiveUpAt, now) {
		q.touchJob(j.ID)
		j.State, j.Reason, j.FinishedAt = "failed", "give-up time reached", &now
	}
	if j.State == "paused" && j.Pause != nil && j.Pause.Parent == "" && expired(j.Pause.Until, now) {
		q.resumeJob(j)
	}
	q.settleMaintenance()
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
