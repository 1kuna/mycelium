package myce

import (
	"fmt"

	"mycelium/internal/planner"
)

func (q *Queue) queueProjection() (map[string]int, map[string]string, map[string]*Hold) {
	order, reasons, holds := map[string]int{}, map[string]string{}, map[string]*Hold{}
	offers := make(map[plannerRoute]plannerOffer)
	snapshot, _ := q.buildPlacement(q.plannerReports(), offers)
	plan := planner.Place(snapshot, q.clock)
	for _, start := range plan.Starts {
		if offers[plannerRoute{start.Job, start.Machine, start.Variant}].prepare {
			holds[start.Job] = plannerHold(planner.Reason{Kind: planner.Preparing, Machine: start.Machine})
			continue
		}
		order[start.Job] = len(order) + 1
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
			reasons[id] = holdReason(hold)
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
	offers := make(map[plannerRoute]plannerOffer)
	snapshot, _ := q.buildPlacement(q.plannerReports(), offers, j)
	plan := planner.Place(snapshot, q.clock)
	if r, waiting := plan.Waiting[j.ID]; waiting {
		return plannerHold(r)
	}
	if len(plan.Starts) > 0 {
		start := plan.Starts[0]
		kind := planner.StartingSoon
		if offers[plannerRoute{start.Job, start.Machine, start.Variant}].prepare {
			kind = planner.Preparing
		}
		return plannerHold(planner.Reason{Kind: kind, Machine: start.Machine})
	}
	return plannerHold(planner.Reason{Kind: planner.CannotRun})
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

func (q *Queue) callWait(c *ModelCall) *Hold {
	wait := planner.Reason{Kind: planner.CannotRun, Code: "model_placement", Detail: "waiting for an eligible worker for model " + c.Model}
	for _, target := range q.plannerMachines() {
		_, observed := q.callRoom(target, c)
		if observed.Kind != planner.CannotRun {
			observed.Machine = target.ID
			wait = planner.EarlierWait(wait, observed)
		}
	}
	return plannerHold(wait)
}

func plannerHold(r planner.Reason) *Hold {
	h := &Hold{Owner: ownerQueue, Reason: string(r.Kind), Next: "wait for the next eligible check-in", Clears: "the required capacity becomes available", code: r.Code}
	switch r.Kind {
	case planner.StartingSoon:
		h.Kind = "waiting_for_worker"
		if r.Pool == "cores" {
			h.Detail = fmt.Sprintf("%d cores needed, %d currently available", r.Need, r.Free)
		}
	case planner.WaitingForMemory:
		h.Kind = memoryWaitReason
		if h.code == "" {
			h.code = memoryWaitReason
		}
		if r.Measured && r.Need > 0 {
			h.Detail = fmt.Sprintf("%.2f GiB needed, %.2f GiB available", float64(r.Need)/(1<<30), float64(r.Available)/(1<<30))
			if r.Pool == "ram" {
				h.Detail = "RAM: " + h.Detail
			}
			if r.Machine != "" {
				h.Detail = r.Machine + ": " + h.Detail
			}
		}
	case planner.Preparing:
		h.Kind, h.Clears = "unprepared", "the worker finishes preparing software"
	case planner.WaitingUpstream:
		h.Kind, h.Owner, h.Clears, h.Next = "upstream", ownerProducer, "the upstream job publishes verified output", "check the upstream job"
	case planner.PausedByYou:
		h.Kind, h.Owner, h.Clears, h.Next = "paused", ownerConsumer, "the pause expires or is lifted", "resume the job when ready"
	case planner.NeedsYou:
		h.Kind, h.Owner, h.Clears, h.Next = "needs_you", ownerConsumer, "the job requirements or inputs are corrected", "review the job inputs and requirements"
	case planner.NeedsOwner:
		h.Kind, h.Owner, h.Clears, h.Next = "needs_owner", ownerOperator, "the worker or its storage returns", "check worker health and storage"
		if r.Pool == "disk" && r.Detail == "" {
			h.Detail = "the worker must have space above its disk floor"
		}
	case planner.CannotRun:
		h.Kind, h.Owner, h.Clears, h.Next = "no_eligible_host", ownerConsumer, "a compatible route becomes available", "run myce resolve to check compatibility"
	}
	if r.Next != "" {
		h.Next = r.Next
	}
	if r.Summary != "" {
		h.Reason = r.Summary
	}
	if r.Detail != "" {
		h.Detail = r.Detail
	}
	if !r.Until.IsZero() {
		h.Expires = &r.Until
	}
	h.Scope = r.Machine
	return h
}

func holdReason(h *Hold) string {
	if h.Detail != "" {
		return h.Reason + ": " + h.Detail
	}
	return h.Reason
}
