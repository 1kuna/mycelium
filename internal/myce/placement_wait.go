package myce

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"mycelium/internal/placement"
)

// A fully dispatched parent is an aggregate. Its pieces own any remaining
// placement waits, including when one of them holds an accelerator card.
func fanOutDispatchedHold(j *Job) *Hold {
	if !j.Spec.childFanOut() || j.FanOut == nil || len(j.FanOut.Children) == 0 || j.FanOut.Next < len(j.Spec.FanOut.Pieces) {
		return nil
	}
	detail := fmt.Sprintf("%d/%d pieces accepted", len(j.FanOut.Results), len(j.Spec.FanOut.Pieces))
	if len(j.FanOut.Children) == 1 {
		detail += "; dispatched job " + j.FanOut.Children[0]
	}
	return newHold("fan_out_dispatched", detail)
}

// planVerdict is the plan's reason for j on each machine of the fleet, j
// planned alone as ready work: an empty reason fits there now, a reason that
// Rules() rules the machine out, and anything else is a wait there. Whether a
// machine rules a job out doesn't depend on other work, so the one-job plan
// answers it for a job the fleet plan doesn't hold yet. why is the plan's
// one reason for the job when it can't start now.
func (q *Queue) planVerdict(j *Job) (here map[string]placement.Reason, why placement.Reason) {
	now := q.clock.Now()
	var machines []*Machine
	for _, id := range slices.Sorted(maps.Keys(q.s.Machines)) {
		if m := q.s.Machines[id]; !m.Gone {
			machines = append(machines, m)
		}
	}
	probe := *j
	probe.State = "queued"
	pj := q.plannedJob(&probe, machines, machines, now)
	pj.Upstream, pj.Paused = "", false
	s := placement.Snapshot{Jobs: []placement.Job{pj}, Policy: q.placementPolicy()}
	for _, m := range machines {
		s.Machines = append(s.Machines, q.placementMachine(m, now))
	}
	plan := placement.Place(s, q.clock)
	return plan.Here[j.ID], plan.Waiting[j.ID]
}

// runsSomewhere reports whether some machine doesn't rule the job out, and
// otherwise the plan's reason.
func runsSomewhere(here map[string]placement.Reason, why placement.Reason) (bool, string) {
	for _, r := range here {
		if !r.Rules() {
			return true, ""
		}
	}
	if len(here) == 0 {
		return false, "no known machine targets"
	}
	return false, why.String()
}

// A dead end is a queued job that every machine rules out while one of them
// needs the submitter to fix it: only changing the job clears it, so it
// fails at once with the plan's reason instead of staying queued for days.
// Waits, preparation, owners and machines that can never run it don't.
func (q *Queue) failDeadEnds(plan placement.Plan) {
	now := q.clock.Now()
	for _, id := range slices.Sorted(maps.Keys(plan.Here)) {
		j := q.s.Jobs[id]
		why, dead := q.deadEnd(plan, j)
		if !dead {
			continue
		}
		q.touchJob(j.ID)
		j.State, j.Reason, j.DiagnosticCode, j.FinishedAt = "failed", why.String(), deadEndWait, &now
		for i := range j.Copies {
			j.Copies[i].Recoverable = false
		}
	}
}

// deadEnd is the reason a queued job is a dead end in the plan.
func (q *Queue) deadEnd(plan placement.Plan, j *Job) (placement.Reason, bool) {
	// A fan-out parent is the placement unit until its first piece exists.
	started := j != nil && j.Spec.childFanOut() && j.FanOut != nil && len(j.FanOut.Children) > 0
	if j == nil || j.State != "queued" || cancelled(j) || started || j.Batch != nil || j.Attempt > 0 && !j.ReleaseConfirmed {
		return placement.Reason{}, false
	}
	var why placement.Reason
	here := plan.Here[j.ID]
	for _, m := range slices.Sorted(maps.Keys(here)) {
		r := here[m]
		if !r.Rules() {
			return placement.Reason{}, false
		}
		if why.Kind == "" && r.Kind == placement.NeedsYou {
			why = r
		}
	}
	return why, why.Kind != ""
}

const deadEndWait = "dead_end_wait"

// reportBy is when the machine's next check-in is due from its measured
// cadence: the time a wait for a fresh reading or a release should clear.
func (q *Queue) reportBy(m *Machine) time.Time {
	arrival, _ := q.workerArrival(m, true)
	if arrival.IsZero() {
		return time.Time{}
	}
	return arrival.Add(q.workerArrivalAllowance(m))
}
