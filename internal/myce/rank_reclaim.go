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
//
// A plan stops only same-tier resumable victims, and only as many as the
// room needs, counting what attempts already stopping for that demand will
// free. While one rank reclaim on a host is in flight (its victims stopping,
// its demand not yet started), no other demand starts another there: that
// room is already promised. A job paused in the same request never triggers
// one.
//
// Starvation guard: a job rank reclaim moved is not moved by rank reclaim
// again until one of its later attempts has run as long as the attempt it
// lost, and at least rankReclaimMinRun. Both lengths are on the queue's clock
// (start acknowledgement to the move), the guard is stored on the job when it
// is moved, and an unstarted offer counts as not yet run, so revoked offers,
// uncharged refusals, restarts and worker clock skew can't shorten it. With a
// sustained higher-weight backlog a job that can run on only one host is
// still interrupted at most twice an hour, and never more often than it runs.
//
// XPU attempts are never victims: their planned stops wait for the payload
// with no kill deadline (an XPU kernel has no provable safe point), so a
// reclaim there could hold the host's single in-flight reclaim forever.

// rankReclaimDemand reports whether j could reclaim anything at all: it is a
// waiting finite job whose project outweighs some other project and whose
// wait has passed the minimum window. It is the cheap part of the check, used
// to keep per-demand plans out of shared planning caches.
func (q *Queue) rankReclaimDemand(j *Job) bool {
	if stored := q.s.Jobs[j.ID]; stored != nil {
		j = stored
	}
	if j.State != "queued" || j.ID == q.rankReclaimPausing || cancelled(j) || !dependencyReady(j) || !finiteYieldJob(j) || j.WaitingSince.IsZero() ||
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
		q.preemptionProtected(v.PreemptionCount, v.StartedAt) || q.rankReclaimProtected(v) ||
		xpuAttempt(q.s.Machines[v.Machine], v) {
		return false
	}
	stored := d
	if s := q.s.Jobs[d.ID]; s != nil {
		stored = s
	}
	return !q.clock.Now().Before(stored.WaitingSince.Add(q.rankReclaimWait(v)))
}

// rankReclaimMinRun is the starvation guard's floor: at most two rank-reclaim
// interruptions an hour for any job. With the measured save and setup costs
// seen in the fleet (a few minutes), that keeps a moved job's loss to a small
// share of its time even under a sustained higher-weight backlog.
const rankReclaimMinRun = 30 * time.Minute

// rankReclaimProtected applies the starvation guard to v's current attempt.
func (q *Queue) rankReclaimProtected(v *Job) bool {
	if v.ReclaimProtectedSeconds <= 0 {
		return false
	}
	if v.StartedAt == nil {
		return true // An unstarted offer hasn't run any of its guard yet.
	}
	run := time.Duration(min(v.ReclaimProtectedSeconds, maxSaveTransfer.Seconds()) * float64(time.Second))
	return q.clock.Now().Before(v.StartedAt.Add(run))
}

// rankReclaimGuard is the run a moved job owes before rank reclaim may move
// it again: the queue-clock length of the attempt it loses, at least
// rankReclaimMinRun.
func (q *Queue) rankReclaimGuard(v *Job) time.Duration {
	ran := time.Duration(0)
	if v.StartedAt != nil {
		ran = max(0, q.clock.Now().Sub(*v.StartedAt))
	}
	return max(rankReclaimMinRun, ran)
}

// rankReclaimInFlight reports a stopping attempt on host that a same-tier
// demand, still waiting, asked to move: a rank reclaim in progress.
func (q *Queue) rankReclaimInFlight(v *Job, host string) (string, bool) {
	stop := priorityStop(v)
	if v.State != "stopping" || stop == nil || stop.Cause != priorityPreemptionCause || q.executionHost(v.Machine) != host ||
		stop.Policy.Index != q.priorityMatch(v.Spec).Index {
		return "", false
	}
	d := q.s.Jobs[stop.Demand]
	return stop.Demand, d != nil && d.State == "queued" && !cancelled(d)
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
	running := 0
	for _, v := range q.liveJobs() {
		if demand, inFlight := q.rankReclaimInFlight(v, host); inFlight {
			if demand != d.ID {
				return nil // The room being freed is already promised.
			}
			reclaim[v.ID] = true // Credit what it will free; never move it twice.
		} else if q.rankReclaimVictim(v, d, host) {
			reclaim[v.ID] = true
			running++
		}
	}
	if running == 0 {
		return nil
	}
	p := q.roomPlanWith(d, m, nil, reclaim)
	if p == nil || !q.addDeviceTierStops(p, d) {
		return nil
	}
	moves := 0
	for _, v := range p.jobs {
		if !reclaim[v.ID] {
			return nil // Rank reclaim never widens the ordinary victim set.
		}
		if v.State == "running" {
			moves++
		}
	}
	if moves == 0 || p.stops != moves {
		return nil // Nothing to move, or a preparation would have to stop.
	}
	return p
}

func (q *Queue) stopForRankReclaim(v, d *Job) {
	if !q.rankReclaimVictim(v, d, q.executionHost(v.Machine)) {
		return
	}
	guard := q.rankReclaimGuard(v)
	if q.moveAttempt(v, moveOrder{cause: priorityPreemptionCause, why: "making room for a higher-ranked project's job " + d.ID,
		stop: q.preemption(d, v.ID), demand: &d.Spec, asker: d.Spec.Priority}) {
		v.ReclaimProtectedSeconds = guard.Seconds()
	}
}
