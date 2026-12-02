package myce

import "time"

// Rank reclaim (MY-68). Within one tier, project weight orders new offers.
// When a higher-weight project's job has waited long enough for a host that
// lower-weight resumable work of the same tier holds, that work saves and
// moves through the ordinary priority-preemption path, the higher-ranked job
// takes the room it frees, and the moved job is placed again on any eligible
// host. Non-resumable work is never stopped: the demand waits for it to
// finish. Production, other tiers and owner pauses keep their own rules.
//
// The demand has waited long enough once it has waited at least what the
// move costs the victim (its measured save and cold setup time) and never
// less than one production start window, the queue's existing minimum useful
// retry opportunity. A reclaim therefore never takes more of the lower-ranked
// job's time than the higher-ranked job has already lost, and an ordinary
// handover between attempts finishes inside the window without a stop.

// rankReclaimDemand reports whether j could reclaim anything at all: it is a
// waiting finite job whose project outweighs some other project and whose
// wait has passed the minimum window. It is the cheap part of the check, used
// to keep per-demand plans out of shared planning caches.
func (q *Queue) rankReclaimDemand(j *Job) bool {
	if stored := q.s.Jobs[j.ID]; stored != nil {
		j = stored
	}
	if j.State != "queued" || cancelled(j) || !dependencyReady(j) || !finiteYieldJob(j) || j.WaitingSince.IsZero() ||
		q.clock.Now().Before(j.WaitingSince.Add(ProductionStartTimeout)) {
		return false
	}
	weight := q.weight(j.Spec.Project)
	for name, p := range q.s.Policies {
		if name != j.Spec.Project && p.Weight > 0 && p.Weight < weight {
			return true
		}
	}
	return weight > 1 // Projects without a policy weigh 1.
}

func (q *Queue) rankReclaimVictim(v, d *Job, host string) bool {
	if v.State != "running" || cancelled(v) || !batchReservesCapacity(v) || !finiteYieldJob(v) || !v.Spec.Resumable ||
		q.executionHost(v.Machine) != host || jobClass(v.Spec) == "production" ||
		q.comparePriority(v.Spec, d.Spec) != 0 || q.weight(d.Spec.Project) <= q.weight(v.Spec.Project) ||
		q.preemptionProtected(v.PreemptionCount, v.StartedAt) {
		return false
	}
	stored := d
	if s := q.s.Jobs[d.ID]; s != nil {
		stored = s
	}
	return !q.clock.Now().Before(stored.WaitingSince.Add(q.rankReclaimWait(v)))
}

func (q *Queue) rankReclaimWait(v *Job) time.Duration {
	cost := measuredMoveGrace(v)
	if m := allocationMachine(q.s.Machines[v.Machine], v.AllocatedDevices); m != nil {
		if seconds, known := measuredSetupSeconds(v, m, true); known {
			cost += time.Duration(seconds * float64(time.Second))
		}
	}
	return max(ProductionStartTimeout, cost)
}

// rankReclaimPlan is the ordinary release plan with the eligible lower-ranked
// attempts on m's host allowed to move. Nil when no such plan frees the room.
func (q *Queue) rankReclaimPlan(d *Job, m *Machine) *placementPlan {
	if !q.rankReclaimDemand(d) {
		return nil
	}
	host := hostID(m)
	reclaim := map[string]bool{}
	for _, v := range q.liveJobs() {
		if q.rankReclaimVictim(v, d, host) {
			reclaim[v.ID] = true
		}
	}
	if len(reclaim) == 0 {
		return nil
	}
	p := q.roomPlanWith(d, m, nil, reclaim)
	if p == nil || !q.addDeviceTierStops(p, d) {
		return nil
	}
	moves := false
	for _, v := range p.jobs {
		moves = moves || reclaim[v.ID]
	}
	if !moves {
		return nil
	}
	return p
}

func (q *Queue) stopForRankReclaim(v, d *Job) {
	if !q.rankReclaimVictim(v, d, q.executionHost(v.Machine)) {
		return
	}
	q.moveAttempt(v, moveOrder{cause: priorityPreemptionCause, why: "making room for a higher-ranked project's job " + d.ID,
		stop: q.preemption(d, v.ID), demand: &d.Spec, asker: d.Spec.Priority})
}
