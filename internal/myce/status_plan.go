package myce

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/internal/placement"
)

// publishedPlan is one complete fleet-wide plan, immutable once stored. Every
// status, wait, run and history read takes its job reasons from it; readers
// never plan.
type publishedPlan struct {
	generation uint64 // The committed read generation it was solved from; 0 for a live solve.
	solve      uint64 // Solve sequence, so an older solve never replaces a newer one.
	at         time.Time
	validUntil time.Time // The earliest time a time-only input can change it.
	facts      placementFacts
	plan       placement.Plan
	order      map[string]int // Start order, from 1.
}

// Fair-share decay and sampled memory growth move with time continuously and
// have no boundary to wait for. A plan older than one host memory sample
// window is re-solved, so neither drifts further than a sample would.
const planMaxAge = hostMemorySampleFreshFor

// How long a read with no deadline of its own waits for a solve before it
// answers "refresh in progress": one refresh period of the status page.
const planReadWait = 5 * time.Second

// planSolver keeps one plan per committed generation for the newest
// planGenerations generations, and runs one solve per generation at a time
// for every reader waiting on it.
type planSolver struct {
	mu      sync.Mutex
	solving map[uint64]chan struct{}
	plans   map[uint64]*publishedPlan
	solves  atomic.Uint64
}

// A read pinned to an older generation lags only by the commits that land
// while it runs; four generations let overlapping reads share one solve each
// while holding at most four fleet snapshots.
const planGenerations = 4

// planRead is the plan one read uses. Refreshing means the solve for the
// read's generation missed the read's deadline; it then carries no plan.
type planRead struct {
	plan       *publishedPlan
	refreshing bool
}

// planGeneration is the committed generation behind a published read; 0
// when there is none to solve from (simulation, or before the first
// publication), and plans copy the live queue instead.
func (q *Queue) planGeneration(index *publishedReadIndex) uint64 {
	if q.simulation || index == nil || index.capture == nil || index.capture.generation == nil {
		return 0
	}
	return index.capture.generation.seq
}

// transportDeadlineKey carries a caller's negotiated transport deadline.
type transportDeadlineKey struct{}

// readWait is how long a read may wait on work it shares with others (a
// solve, another read's cache refresh): half of what its context or
// transport deadline leaves, so the other half answers; at most planReadWait.
func readWait(ctx context.Context) time.Duration {
	wait := planReadWait
	for _, deadline := range []time.Time{contextDeadline(ctx), transportDeadline(ctx)} {
		if !deadline.IsZero() {
			wait = min(wait, time.Until(deadline)/2)
		}
	}
	return max(0, wait)
}

// readPlan returns the plan solved from the generation the read pins, so its
// reasons describe the same committed facts as the read's rows. The queue
// solves once per generation; the caller only waits, for readWait.
func (q *Queue) readPlan(ctx context.Context) planRead {
	timer := time.NewTimer(readWait(ctx))
	defer timer.Stop()
	index := q.readIndex(ctx)
	generation, asked := q.planGeneration(index), q.plans.solves.Load()
	for {
		if p := q.plans.plan(generation); p != nil && q.clock.Now().Before(p.validUntil) && (generation != 0 || p.solve > asked) {
			return planRead{plan: p}
		}
		select {
		case <-q.startPlanSolve(index):
		case <-timer.C:
			return planRead{refreshing: true}
		case <-ctx.Done():
			return planRead{refreshing: true}
		}
	}
}

func contextDeadline(ctx context.Context) time.Time {
	d, _ := ctx.Deadline()
	return d
}

func transportDeadline(ctx context.Context) time.Time {
	d, _ := ctx.Value(transportDeadlineKey{}).(time.Time)
	return d
}

func (s *planSolver) plan(generation uint64) *publishedPlan {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.plans[generation]
}

// publishPlan starts the new generation's solve after a commit, so readers
// usually find it ready. Fixtures without a serving queue solve on demand.
func (q *Queue) publishPlan() {
	if q.readWarm.enabled.Load() {
		q.startPlanSolve(q.publishedReads.Load())
	}
}

// startPlanSolve solves index's generation once for every waiting reader and
// keeps the result among the newest planGenerations.
func (q *Queue) startPlanSolve(index *publishedReadIndex) <-chan struct{} {
	generation, s := q.planGeneration(index), &q.plans
	s.mu.Lock()
	defer s.mu.Unlock()
	if done := s.solving[generation]; done != nil {
		return done
	}
	if s.solving == nil {
		s.solving, s.plans = map[uint64]chan struct{}{}, map[uint64]*publishedPlan{}
	}
	done := make(chan struct{})
	s.solving[generation] = done
	go func() {
		p := q.solvePlan(index)
		s.mu.Lock()
		if old := s.plans[generation]; p != nil && (old == nil || old.solve < p.solve) {
			s.plans[generation] = p
			kept := slices.Sorted(maps.Keys(s.plans))
			for _, g := range kept[:max(0, len(kept)-planGenerations)] {
				delete(s.plans, g)
			}
		}
		delete(s.solving, generation)
		s.mu.Unlock()
		close(done)
	}()
	return done
}

// solvePlan plans index's committed generation (or a copy of the live queue)
// at the current clock, outside q.mu. Nil when its inputs cannot be read.
func (q *Queue) solvePlan(index *publishedReadIndex) *publishedPlan {
	p := &publishedPlan{solve: q.plans.solves.Add(1), at: q.clock.Now(), generation: q.planGeneration(index), order: map[string]int{}}
	var source *Queue
	var err error
	if p.generation == 0 {
		source, _, err = q.liveSource(context.Background(), "", liveCopy{collections: true})
	} else {
		source, err = index.capture.detachedQueue(context.Background(), p.at, q, func(g *readGeneration) (state, *queueRecords, error) {
			s, err := g.liveInputs(context.Background())
			return s, nil, err
		})
	}
	if err != nil {
		return nil
	}
	source.clock = frozenClock(p.at)
	p.plan, p.facts = source.placementPlan()
	for i, start := range p.plan.Starts {
		p.order[start.Job] = i + 1
	}
	p.validUntil = source.planDeadline(p)
	return p
}

// planDeadline is the first time a time-only input of p changes: a worker's
// contact allowance or loss timeout, a memory sample's freshness, a
// cooldown, a stop deadline or a reason's expiry; at most planMaxAge.
func (q *Queue) planDeadline(p *publishedPlan) time.Time {
	now := p.at
	until := now.Add(planMaxAge)
	at := func(t time.Time) {
		if t.After(now) && t.Before(until) {
			until = t
		}
	}
	for _, m := range q.s.Machines {
		if m.Gone || m.LastSeen.IsZero() {
			continue
		}
		if arrival, _ := q.workerArrival(m, true); !arrival.IsZero() {
			at(arrival.Add(q.workerArrivalAllowance(m)))
		}
		at(q.contactTime(m, now, true).Add(q.machineLossTimeout(m.ID)))
		if r := m.MemoryShadow; r != nil && !r.sampledAt.IsZero() {
			at(r.sampledAt.Add(r.freshFor))
		}
		for _, s := range q.hostMemorySamples[m.ID] {
			at(s.at.Add(s.freshFor()))
			at(s.deviceAt.Add(deviceMemorySampleFreshFor))
		}
	}
	for _, j := range p.facts.snapshot.Jobs {
		for _, t := range j.Needs.AvoidUntil {
			at(t)
		}
		for _, a := range j.Attempts {
			at(a.StopDeadline)
		}
	}
	for _, r := range p.plan.Waiting {
		at(r.Until)
	}
	return until
}

// freshPlan is the latest generation's plan when it is still valid, without
// waiting for a solve; a detached view reads its queue's.
func (q *Queue) freshPlan() *publishedPlan {
	owner := cmp.Or(q.planOwner, q)
	generation := owner.planGeneration(owner.publishedReads.Load())
	if p := owner.plans.plan(generation); generation != 0 && p != nil && owner.clock.Now().Before(p.validUntil) {
		return p
	}
	return nil
}

// placementPlan is the fleet plan over this queue's facts at its clock.
func (q *Queue) placementPlan() (placement.Plan, placementFacts) {
	facts := q.placementSnapshot()
	plan := placement.Place(facts.snapshot, q.clock)
	maps.Copy(plan.Waiting, facts.waits)
	return plan, facts
}

// hold is a queued job's reason from the plan.
func (r planRead) hold(j *Job) *Hold {
	if j.State != "queued" {
		return nil
	}
	if r.refreshing || r.plan == nil {
		return &Hold{Kind: "waiting_for_worker", Owner: ownerQueue, Reason: "refresh in progress", Clears: "the queue finishes planning", Next: "wait", code: "refreshing"}
	}
	return r.plan.hold(j.ID)
}

func (p *publishedPlan) hold(id string) *Hold {
	if why, waiting := p.plan.Waiting[id]; waiting {
		return planHold(why)
	}
	if n := p.order[id]; n > 0 {
		return planHold(placement.Reason{Kind: placement.StartingSoon, Code: "starting", Machine: p.plan.Starts[n-1].Machine})
	}
	return &Hold{Kind: "waiting_for_worker", Owner: ownerQueue, Reason: "not yet planned", Clears: "the next plan includes it", Next: "wait", code: "not_planned"}
}

// age is how old the plan a read used is, at the read's clock.
func (r planRead) age(now time.Time) (float64, bool) {
	if r.plan == nil {
		return 0, r.refreshing
	}
	return max(0, now.Sub(r.plan.at).Seconds()), r.refreshing
}

// planKinds is the plan's table: each plan kind's public hold kind, who
// acts next, what clears it and the one action.
var planKinds = map[placement.Wait]holdKind{
	placement.StartingSoon:    {ownerQueue, "waiting_for_worker", "the plan finds it room", "wait"},
	placement.WaitingForRoom:  {ownerQueue, "waiting_for_room", "the plan finds it room", "wait"},
	placement.Preparing:       {ownerQueue, "unprepared", "the worker finishes preparing software", "wait"},
	placement.WaitingUpstream: {ownerProducer, "upstream", "the upstream job publishes verified output", "check the upstream job"},
	placement.PausedByYou:     {ownerConsumer, "paused", "the pause expires or is lifted", "resume the job"},
	placement.NeedsYou:        {ownerConsumer, "needs_you", "the plan finds it room", "fix the job and resubmit it"},
	placement.NeedsOwner:      {ownerOperator, "needs_owner", "the plan finds it room", "turn the machine or card back on"},
	placement.CannotRun:       {ownerConsumer, "no_eligible_host", "the plan finds it room", "change what the job needs, or add a machine that can run it"},
}

// planHold renders a plan reason through the plan's table: the plan's words
// are the reason, its evidence the detail, its machine the scope.
func planHold(r placement.Reason) *Hold {
	row := planKinds[r.Kind]
	h := holdKind{row.owner, string(r.Kind), row.clears, row.next}.hold(row.reason, r.Detail)
	h.Scope, h.code = r.Machine, r.Code
	if !r.Until.IsZero() {
		h.Expires = &r.Until
	}
	return h
}

// pauseHold is a paused job's lifecycle hold, from its own pause record.
func pauseHold(j *Job) *Hold {
	p := j.Pause
	if p == nil {
		return nil
	}
	var h *Hold
	switch {
	case p.ModelSnapshotResumeMissing != nil:
		h = newHold(modelSnapshotResumeHold, p.Reason)
		h.Reason = p.ModelSnapshotResumeMissing.Error()
		if p.ModelSnapshotResumeMissing.Identity == "" {
			h.Next = "ask the worker owner to restore the verified model snapshot and checkpoint-attempt receipt on the checkpoint writer, then run myce resume JOB_ID; to start over, submit with a new submission key"
		}
	case p.CheckpointFloor != nil:
		h = newHold(checkpointFloorMissingHold, p.Reason)
		h.Reason = p.CheckpointFloor.Error()
	case p.NativeIsolation:
		h = newHold(nativeIsolationSetup, p.Reason)
		h.Reason = p.Reason
	default:
		h = newHold("paused", p.Reason)
		if p.Reason != "" {
			h.Reason = "paused: " + p.Reason
		}
	}
	h.Next = strings.ReplaceAll(h.Next, "JOB_ID", j.ID)
	h.Expires = p.Until
	return h
}

// hypotheticalHold plans j, which the queue does not hold, on a copy of the
// published snapshot at the current clock. view supplies j's facts.
func (q *Queue) hypotheticalHold(ctx context.Context, view *Queue, j *Job) *Hold {
	if why, held := view.queueWait(j); held {
		return planHold(why)
	}
	read := q.readPlan(ctx)
	if read.refreshing || read.plan == nil {
		return read.hold(j)
	}
	now := view.clock.Now()
	machines := slices.DeleteFunc(slices.Collect(maps.Values(view.s.Machines)), func(m *Machine) bool { return m.Gone })
	slices.SortFunc(machines, func(a, b *Machine) int { return strings.Compare(a.ID, b.ID) })
	previous := view.memoryPlanning
	view.memoryPlanning = newMemoryPlanningCache()
	pj := view.placementJob(j, machines, false, now)
	pj.History, pj.FamilyRuns, pj.UnifiedProductionFloor = view.learnedRuns(j, machines, view.currentMemoryEvidence())
	view.memoryPlanning = previous
	s := read.plan.facts.snapshot
	s.Jobs = append(slices.Clone(s.Jobs), pj)
	plan := placement.Place(s, frozenClock(now))
	if why, waiting := plan.Waiting[j.ID]; waiting {
		return planHold(why)
	}
	for _, start := range plan.Starts {
		if start.Job == j.ID {
			return planHold(placement.Reason{Kind: placement.StartingSoon, Code: "starting", Machine: start.Machine})
		}
	}
	return planHold(placement.Reason{Kind: placement.CannotRun, Code: "no_machine", Detail: "no machine can run it"})
}
