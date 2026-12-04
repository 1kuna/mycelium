package myce

import (
	"slices"

	"mycelium/internal/placement"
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
func (q *Queue) statusPlan(extra ...*Job) placement.Plan {
	facts := q.placementSnapshot(extra...)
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
	var extra []*Job
	if q.s.Jobs[j.ID] == nil {
		extra = append(extra, j)
	}
	plan := q.statusPlan(extra...)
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

// targetPlacementWait evaluates a hypothetical job on one selected target.
// The same planner accounts for current attempt custody and memory evidence.
func (q *Queue) targetPlacementWait(j *Job, target *Machine) placement.Reason {
	owner := q.s.Machines[target.ID]
	if owner == nil {
		return placement.Reason{Kind: placement.CannotRun, Code: "no_machine"}
	}
	now := q.clock.Now()
	m := q.placementMachine(owner, now)
	pj := q.placementJob(j, []*Machine{owner}, false, now)
	pj.Needs.Backends = nil
	pj.Needs.Pin.Machine = target.ID
	if target.GPU != "cpu" {
		pj.Needs.Backends = []string{target.GPU}
		pj.Needs.Pin.Device = target.Device
		if owner.Devices == nil {
			pj.Needs.Pin.Device = legacyCard
		}
	}
	pj.History, pj.FamilyRuns, pj.UnifiedProductionFloor = q.learnedRuns(j, []*Machine{owner}, q.currentMemoryEvidence())
	s := placement.Snapshot{Machines: []placement.Machine{m}, Jobs: []placement.Job{pj}, Policy: q.placementPolicy(), Retained: q.placementReleases(m.ID)}
	for _, live := range q.liveJobs() {
		if live.ID != j.ID && live.Machine == m.ID && batchReservesCapacity(live) {
			s.Jobs = append(s.Jobs, q.placementJob(live, []*Machine{owner}, false, now))
		}
	}
	return placement.Place(s, q.clock).Waiting[j.ID]
}

// qualificationPlacement uses the same capacity rules with permanent room.
func (q *Queue) qualificationPlacement(j *Job, target *Machine) (placement.Start, placement.Reason) {
	if j.Spec.Needs.cpuOnly() {
		target = startView(target, nil, true)
	}
	now := q.clock.Now()
	m := q.placementMachine(target, now)
	m.Gone, m.Disabled, m.Silent, m.Builder, m.Preparing = false, false, false, false, nil
	m.OccupiedCores, m.OccupiedSlots = 0, 0
	ram := max(m.RAM.Capacity, target.FreeHostMemoryGB)
	if m.RAM.Allowance > 0 {
		ram = min(ram, m.RAM.Allowance)
	}
	m.RAM = placement.Pool{Capacity: ram, Allowance: m.RAM.Allowance, Reading: &ram, Free: ram, Declared: m.RAM.Declared, Measured: m.RAM.Measured}
	devices := targetDevices(target)
	m.Cards = slices.DeleteFunc(m.Cards, func(c placement.Card) bool {
		return target.GPU == "cpu" || c.Backend != target.GPU || target.Devices != nil && !slices.Contains(devices, c.ID)
	})
	for i := range m.Cards {
		card := &m.Cards[i]
		card.Off, card.Unknown, card.Stale = false, false, false
		card.Free, card.Reading = card.Capacity, &card.Capacity
	}
	pj := q.placementJob(j, nil, false, now)
	pj.Environment, pj.Upstream, pj.Paused = "", "", false
	pj.Needs.Pin.Machine, pj.Needs.Pin.Device = target.ID, ""
	pj.Needs.Backends = nil
	if target.GPU != "cpu" {
		pj.Needs.Backends = []string{target.GPU}
	}
	pj.Needs.MinRAM = max(pj.Needs.MinRAM, memoryMemberFloor(j, target))
	pj.History, pj.FamilyRuns, pj.UnifiedProductionFloor = q.learnedRuns(j, []*Machine{target}, q.currentMemoryEvidence())
	s := placement.Snapshot{Machines: []placement.Machine{m}, Jobs: []placement.Job{pj}, Policy: q.placementPolicy()}
	p := placement.Place(s, q.clock)
	if len(p.Starts) > 0 {
		return p.Starts[0], placement.Reason{}
	}
	return placement.Start{}, p.Waiting[j.ID]
}

func memoryMemberFloor(j *Job, target *Machine) float64 {
	main, sidecars := j.Spec.Run.MemoryGB, j.Spec.Run.Sidecars
	floor := main
	for _, sidecar := range sidecars {
		floor = max(floor, sidecar.MemoryGB)
	}
	if extension := qualifiedExtension(j, target); extension != nil {
		if v := extension.variant(machineTarget(target)); v != nil {
			floor = max(floor, v.Execution.Main.MemoryGB)
			for _, sidecar := range v.Execution.Sidecars {
				floor = max(floor, sidecar.MemoryGB)
			}
		}
	}
	return floor
}
