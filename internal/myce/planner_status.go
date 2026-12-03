package myce

import (
	"mycelium/internal/placement"
	"mycelium/internal/planner"
)

type queuePlacement struct {
	order int
	hold  *Hold
}

// queueProjection is every waiting job's reason from one plan, and the order
// in which the plan starts the jobs it starts now.
func (q *Queue) queueProjection() map[string]queuePlacement {
	rows := make(map[string]queuePlacement)
	plan := q.statusPlan()
	order := 0
	for _, start := range plan.Starts {
		order++
		rows[start.Job] = queuePlacement{order: order, hold: plannerHold(placement.Reason{Kind: placement.StartingSoon, Code: "starting", Machine: start.Machine})}
	}
	for id, reason := range plan.Waiting {
		rows[id] = queuePlacement{hold: plannerHold(reason)}
	}
	return rows
}

// statusPlan is the plan a read sees: the same function the scheduler
// applies, over the same facts, so status and scheduling can't disagree.
func (q *Queue) statusPlan() placement.Plan {
	facts := q.placementSnapshot()
	plan := placement.Place(facts.snapshot, q.clock)
	for id, why := range facts.waits {
		plan.Waiting[id] = why
	}
	return plan
}

// jobHold is one queued job's reason from the whole plan.
func (q *Queue) jobHold(j *Job) *Hold {
	if j.State != "queued" {
		return nil
	}
	plan := q.statusPlan()
	if r, waiting := plan.Waiting[j.ID]; waiting {
		return plannerHold(r)
	}
	for _, s := range plan.Starts {
		if s.Job == j.ID {
			return plannerHold(placement.Reason{Kind: placement.StartingSoon, Code: "starting", Machine: s.Machine})
		}
	}
	return plannerHold(placement.Reason{Kind: placement.CannotRun, Code: "no_machine", Detail: "no machine can run it"})
}

// Evaluate one named route for placement explanations and read-only probes.
func (q *Queue) plannerTargetWait(j *Job, m *Machine, scan *placementScan) planner.Reason {
	if !q.jobAllowsMachine(j, m.ID) || !q.entryCoverageFits(j, m) {
		return planner.Reason{Kind: planner.CannotRun, Code: "host_requirement"}
	}
	if len(m.Devices) > 1 && m.GPU != "cpu" {
		if scan.groupFences == nil {
			scan.groupFences = make(map[*Machine]*Job)
		}
		if _, known := scan.groupFences[m]; !known {
			scan.groupFences[m] = q.groupDemandFence(m)
		}
	}
	candidate, reason := q.plannerCandidate(j, m, scan, nil)
	if reason.Kind != "" {
		return reason
	}
	if candidate == nil {
		return planner.Reason{Kind: planner.CannotRun}
	}
	work := q.plannerOrder(candidate)
	work.Variants = []planner.Variant{plannerVariant(q, candidate, m)}
	snapshot := planner.Snapshot{Machines: []planner.Machine{q.plannerMachine(m)}, Jobs: []planner.Job{work}}
	return planner.Place(snapshot, q.clock).Waiting[j.ID]
}

// plannerHold is the one renderer of a plan's reason: its kind, who acts
// next and what they do.
func plannerHold(r placement.Reason) *Hold {
	h := &Hold{Kind: waitKinds[r.Kind], Owner: ownerQueue, Reason: string(r.Kind), Detail: r.Detail, Next: r.Next(), Scope: r.Machine, code: r.Code,
		Clears: "the plan finds it room"}
	switch r.Owner() {
	case "you":
		h.Owner = ownerConsumer
	case "machine owner":
		h.Owner = ownerOperator
	}
	switch r.Kind {
	case placement.WaitingUpstream:
		h.Owner, h.Clears, h.Next = ownerProducer, "the upstream job publishes verified output", "check the upstream job"
	case placement.PausedByYou:
		h.Clears = "the pause expires or is lifted"
	case placement.Preparing:
		h.Clears = "the worker finishes preparing software"
	}
	if !r.Until.IsZero() {
		until := r.Until
		h.Expires = &until
	}
	return h
}

// waitKinds are the eight kinds a waiting job's hold can have.
var waitKinds = map[placement.Wait]string{
	placement.StartingSoon: "waiting_for_worker", placement.WaitingForRoom: "waiting_for_room", placement.Preparing: "unprepared",
	placement.WaitingUpstream: "upstream", placement.PausedByYou: "paused", placement.NeedsYou: "needs_you",
	placement.NeedsOwner: "needs_owner", placement.CannotRun: "no_eligible_host",
}

func holdReason(h *Hold) string {
	if h == nil {
		return ""
	}
	if h.Detail != "" {
		return h.Reason + ": " + h.Detail
	}
	return h.Reason
}
