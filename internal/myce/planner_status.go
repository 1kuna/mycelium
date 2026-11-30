package myce

import (
	"fmt"

	"mycelium/internal/planner"
)

func (q *Queue) queueProjection() (map[string]int, map[string]string, map[string]*Hold) {
	order, reasons, holds := map[string]int{}, map[string]string{}, map[string]*Hold{}
	plan := planner.Place(q.projectPlacement(q.plannerReports(), make(map[plannerRoute]plannerOffer)), q.clock)
	for i, start := range plan.Starts {
		order[start.Job] = i + 1
		holds[start.Job] = plannerHold(planner.Reason{Kind: planner.StartingSoon, Machine: start.Machine})
	}
	for id, reason := range plan.Waiting {
		holds[id] = plannerHold(reason)
	}
	for id, c := range q.calls {
		if c.Machine == "" && c.Error == "" {
			holds[id] = q.callWait(c)
		}
	}
	for id, hold := range holds {
		if hold != nil {
			reasons[id] = hold.Reason
		}
	}
	return order, reasons, holds
}

// Resolve supplies one prospective job. A status row normally receives the
// reason from the full plan, with the same renderer for both paths.
func (q *Queue) jobHold(j *Job, _ bool, _ ...*placementScan) *Hold {
	if j.State != "queued" {
		return nil
	}
	snapshot := q.projectPlacement(q.plannerReports(), make(map[plannerRoute]plannerOffer), j)
	plan := planner.Place(snapshot, q.clock)
	if r, waiting := plan.Waiting[j.ID]; waiting {
		return plannerHold(r)
	}
	if len(plan.Starts) > 0 {
		return plannerHold(planner.Reason{Kind: planner.StartingSoon, Machine: plan.Starts[0].Machine})
	}
	return plannerHold(planner.Reason{Kind: planner.CannotRun})
}

func plannerHold(r planner.Reason) *Hold {
	h := &Hold{Owner: ownerQueue, Reason: string(r.Kind), Next: "wait for the next eligible check-in", Clears: "the required capacity becomes available"}
	switch r.Kind {
	case planner.StartingSoon:
		h.Kind = "waiting_for_worker"
	case planner.WaitingForMemory:
		h.Kind = memoryWaitReason
		if r.Measured {
			h.Detail = fmt.Sprintf("%.2f GiB needed, %.2f GiB available", float64(r.Need)/(1<<30), float64(r.Available)/(1<<30))
		}
	case planner.Preparing:
		h.Kind, h.Clears = "unprepared", "the worker finishes preparing software"
	case planner.WaitingUpstream:
		h.Kind, h.Clears, h.Next = "upstream", "the upstream job publishes verified output", "check the upstream job"
	case planner.PausedByYou:
		h.Kind, h.Owner, h.Clears, h.Next = "paused", ownerConsumer, "the pause expires or is lifted", "resume the job when ready"
	case planner.NeedsYou:
		h.Kind, h.Owner, h.Clears, h.Next = "needs_you", ownerConsumer, "the job requirements or inputs are corrected", "review the job inputs and requirements"
	case planner.NeedsOwner:
		h.Kind, h.Owner, h.Clears, h.Next = "needs_owner", ownerOperator, "the worker or its storage returns", "check worker health and storage"
		if r.Pool == "disk" {
			h.Detail = "the worker must have space above its disk floor"
		}
	case planner.CannotRun:
		h.Kind, h.Owner, h.Clears, h.Next = "no_eligible_host", ownerConsumer, "a compatible route becomes available", "run myce resolve to check compatibility"
	}
	h.Scope = r.Machine
	return h
}
