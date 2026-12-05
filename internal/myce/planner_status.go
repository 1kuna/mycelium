package myce

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"mycelium/internal/placement"
)

// A single publication owns the fleet plan, the facts a hypothetical can
// extend, and the index used by every job projection. Nothing mutates it.
type publishedPlacement struct {
	plan           placement.Plan
	snapshot       placement.Snapshot
	starts         map[string]int
	generation     uint64
	at, validUntil time.Time
}

func (p *publishedPlacement) age(now time.Time) *float64 {
	return placementAge(p.stamp().at, now)
}

type placementStamp struct {
	generation uint64
	at         time.Time
	refreshing bool
}

func (p *publishedPlacement) stamp() placementStamp {
	if p == nil {
		return placementStamp{}
	}
	return placementStamp{p.generation, p.at, p == refreshingPlan}
}

func placementAge(at, now time.Time) *float64 {
	if at.IsZero() {
		return nil
	}
	age := max(0, now.Sub(at).Seconds())
	return &age
}

func (q *Queue) readPlan(ctx context.Context) *publishedPlacement {
	if index := q.readIndex(ctx); index != nil {
		return index.capture.plan
	}
	return q.publishedPlan.Load()
}

var refreshingPlan = &publishedPlacement{}

func (q *Queue) planCurrent(p *publishedPlacement, now time.Time) bool {
	return p != nil && p.generation == q.planGeneration.Load() &&
		(p.validUntil.IsZero() || now.Before(p.validUntil))
}

func (q *Queue) pinFreshRead(ctx context.Context) context.Context {
	if _, pinned := ctx.Value(pinnedReadKey{}).(*publishedReadIndex); pinned {
		return ctx
	}
	for {
		index := q.publishedReads.Load()
		if index == nil || index.capture.plan == nil || q.planCurrent(index.capture.plan, q.clock.Now()) {
			return pinRead(ctx, index)
		}
		if q.awaitPlanRefresh(ctx) {
			continue
		}
		if ctx.Err() == context.DeadlineExceeded {
			// The refresh wait used the deadline. Render the bounded, immutable
			// capture with a refresh reason so no stale placement can escape.
			ctx = context.WithoutCancel(ctx)
		}
		next, capture := *index, *index.capture
		capture.plan = refreshingPlan
		next.capture = &capture
		return pinRead(ctx, &next)
	}
}

func (q *Queue) awaitPlanRefresh(ctx context.Context) bool {
	done := q.requestPlanRefresh()
	if done == nil {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-done:
		return true
	}
}

// The writer can refresh the plan over the same durable queue publication.
func (q *Queue) refreshPlacement() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.stopping.Load() && q.publishPlacement() {
		q.publishWaitStates()
		if index := q.publishedReads.Load(); index != nil {
			next, capture := *index, *index.capture
			capture.plan = q.publishedPlan.Load()
			next.capture = &capture
			q.publishedReads.Store(&next)
		}
	}
}

// Called once the writer's data is durable. Keep the writer turn during the
// solve, so the published read capture and the plan have matching facts.
func (q *Queue) publishPlacement() bool {
	now := q.clock.Now()
	if q.planCurrent(q.publishedPlan.Load(), now) {
		return false
	}
	next := &publishedPlacement{generation: q.planGeneration.Load(), at: now}
	deadline := func(t time.Time) {
		if t.After(now) && (next.validUntil.IsZero() || t.Before(next.validUntil)) {
			next.validUntil = t
		}
	}
	facts := q.placementSnapshot(now)
	next.snapshot = facts.snapshot
	next.snapshot.Revision = next.generation
	q.placementDeadlines(now, deadline)
	_ = q.withoutQueueMutex(func() error {
		facts.snapshot = next.snapshot
		next.plan = facts.place(observationClock{now})
		if q.observeReplan != nil {
			q.observeReplan()
		}
		next.starts = make(map[string]int, len(next.plan.Starts))
		for i, start := range next.plan.Starts {
			next.starts[start.Job] = i + 1
		}
		return nil
	})
	deadline(next.plan.ValidUntil)
	for id, reason := range next.plan.Waiting {
		deadline(reason.Until)
		if j := q.s.Jobs[id]; j != nil {
			next.plan.Waiting[id] = safePlacementReason(j, reason)
		}
	}
	q.publishedPlan.Store(next)
	return true
}

// Time-only changes to the queue facts lowered by placementSnapshot.
func (q *Queue) placementDeadlines(now time.Time, deadline func(time.Time)) {
	deadline(q.restartUntil)
	for _, m := range q.s.Machines {
		if m.Gone || m.Replacement != nil {
			continue
		}
		if arrival, _ := q.workerArrival(m, true); !arrival.IsZero() {
			deadline(arrival.Add(q.workerArrivalAllowance(m)))
		}
		if a := machineAvailability(m); a != nil && !a.CheckedAt.IsZero() {
			deadline(a.CheckedAt.Add(a.Probe.freshness()))
		}
		if h := m.HostHealth; h != nil && h.Probe != nil && q.hostHealthEvidenceValid(m, now) {
			if h.delivery != nil && q.mu.control != nil {
				deadline(now.Add(h.Probe.freshness() - time.Duration(h.delivery.ageSeconds*float64(time.Second)) - q.hostHealthServiceElapsed(m)))
			} else {
				deadline(m.LastSeen.Add(h.Probe.freshness() - time.Duration(h.AgeSeconds*float64(time.Second))))
			}
		}
		if report := m.MemoryShadow; report != nil && !report.sampledAt.IsZero() {
			deadline(report.sampledAt.Add(report.freshFor))
		}
		for key, sample := range q.hostMemorySamples[m.ID] {
			if key.session == m.Session {
				deadline(sample.at.Add(sample.freshFor()))
				deadline(sample.deviceAt.Add(deviceMemorySampleFreshFor))
			}
		}
		for _, volume := range m.DiskVolumes {
			age := volume.AgeSeconds
			if slices.Contains(volume.Roots, "checkpoint") && volume.ProbeAgeSeconds != nil && volume.Retained {
				age = *volume.ProbeAgeSeconds
			}
			deadline(m.DiskReceivedAt.Add(checkpointAvailabilityStallBudget - time.Duration(max(0, age)*float64(time.Second))))
		}
		if p := m.SharedHostPressure; q.sharedPressureFresh(m) {
			reportAt := p.ReceivedAt.Add(time.Duration(p.AgeSeconds * float64(time.Second)))
			if p.Probe != nil {
				window := max(p.CadenceSeconds, p.Probe.freshness().Seconds()+p.DeliverySeconds)
				deadline(reportAt.Add(time.Duration(window * float64(time.Second))))
			} else {
				deadline(maxTime(reportAt, q.lastContact(m, now)).Add(p.Probe.freshness() - time.Duration(p.AgeSeconds*float64(time.Second))))
				deadline(p.ReceivedAt.Add(p.Probe.freshness() + legacyPressureDeliveryAllowance))
			}
		}
	}
	for _, j := range q.liveJobs() {
		if j.Pause != nil && j.Pause.Until != nil {
			deadline(*j.Pause.Until)
		}
		if j.Spec.GiveUpAt != nil {
			deadline(*j.Spec.GiveUpAt)
		}
		if j.Spec.StartBy != nil {
			deadline(*j.Spec.StartBy)
		}
		for _, backoff := range j.ProductionBackoff {
			deadline(backoff.Until)
		}
		if remaining, ok := q.productionRemaining(j); ok {
			deadline(now.Add(time.Duration(remaining * float64(time.Second))))
		}
	}
	for _, reservation := range q.s.Reservations {
		if reservation.active() {
			deadline(reservation.ExpiresAt)
		}
	}
}

func startingReason(machine, code, detail string) placement.Reason {
	return placement.Reason{Kind: placement.StartingSoon, Code: code, Machine: machine, Detail: detail}
}

func (p *publishedPlacement) order(id string) int {
	if p == nil {
		return 0
	}
	return p.starts[id]
}

func (p *publishedPlacement) reason(id string) placement.Reason {
	if p == refreshingPlan {
		return startingReason("", "plan_refreshing", "placement plan is being refreshed")
	}
	if p != nil {
		if waiting, ok := p.plan.Waiting[id]; ok {
			return waiting
		}
		if order := p.order(id); order != 0 {
			return startingReason(p.plan.Starts[order-1].Machine, "starting", "")
		}
	}
	return startingReason("", "not_yet_planned", "not yet planned")
}

func safePlacementReason(j *Job, reason placement.Reason) placement.Reason {
	// Failed preparation evidence can contain worker paths and build output.
	// The shared status reason carries its outcome and action without the log.
	switch reason.Code {
	case "deterministically_failed":
		reason.Detail = "environment preparation failed; repair the worker and retry its build, or submit changed recipe inputs"
	case "waiting_for_builder":
		if reason.Recipe != "" {
			reason.Detail = "environment preparation will retry"
		}
	}
	if key := j.Spec.Environment.Key(); key != "" {
		reason.Detail = strings.ReplaceAll(reason.Detail, key, "required software")
	}
	return reason
}

// Resolve owns a detached queue. Extend only the immutable snapshot's jobs
// slice and use the same captured clock as the existing fleet facts.
func (q *Queue) hypotheticalHold(j *Job) *Hold {
	if reason, held := q.queueWait(j); held {
		return plannerHold(reason)
	}
	p := q.publishedPlan.Load()
	if p == nil {
		return plannerHold(p.reason(j.ID))
	}
	snapshot := p.snapshot
	machines := slices.Collect(maps.Values(q.s.Machines))
	slices.SortFunc(machines, func(a, b *Machine) int { return strings.Compare(a.ID, b.ID) })
	machines = slices.DeleteFunc(machines, func(m *Machine) bool { return m.Gone })
	job := q.placementJob(j, machines, false, p.at)
	job.History, job.FamilyRuns, job.UnifiedProductionFloor = q.learnedRuns(j, machines, q.currentMemoryEvidence())
	snapshot.Jobs = append(slices.Clone(snapshot.Jobs), job)
	slices.SortFunc(snapshot.Jobs, func(a, b placement.Job) int { return strings.Compare(a.ID, b.ID) })
	plan := placement.Place(snapshot, observationClock{p.at})
	if reason, ok := plan.Waiting[j.ID]; ok {
		return plannerHold(safePlacementReason(j, reason))
	}
	return plannerHold(startingReason("", "starting", ""))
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
	if r.Code == checkpointInputExpiryDue {
		h.Next = checkpointInputReplacement
		h.Clears = "the job is replaced with one using a durable input"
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
