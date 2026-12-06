package myce

import (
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

// A host memory sample feeding the plan stops counting as fresh this long
// after it arrives, and contact and fair-share decay have no single boundary.
// Re-solving at that window keeps a plan no staler than the samples it used.
const planMaxAge = hostMemorySampleFreshFor

// How long a read with no deadline of its own waits for a solve before it
// answers "refresh in progress": one refresh period of the status page.
const planReadWait = 5 * time.Second

type planSolver struct {
	mu      sync.Mutex
	done    chan struct{} // Closed when the solve in progress finishes.
	solves  atomic.Uint64
	current atomic.Pointer[publishedPlan]
}

// planRead is the plan one read uses. Refreshing means the solve for the
// current generation missed the read deadline.
type planRead struct {
	plan       *publishedPlan
	refreshing bool
}

// The committed generation a solve would read now; 0 when planning must
// copy the live queue (simulation, or before the first publication). Records
// installed without a commit are newer than the plan until one publishes them.
func (q *Queue) planGeneration() uint64 {
	index := q.publishedReads.Load()
	if q.simulation || index == nil || index.capture == nil || index.capture.generation == nil {
		return 0
	}
	return index.capture.generation.seq
}

// readPlan returns the plan for the current generation. The queue's solver
// computes it; the caller only waits, until its own deadline or planReadWait.
func (q *Queue) readPlan(ctx context.Context) planRead {
	wait := planReadWait
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline))
	}
	timer := time.NewTimer(max(0, wait))
	defer timer.Stop()
	generation, asked := q.planGeneration(), q.plans.solves.Load()
	for {
		p := q.plans.current.Load()
		if p != nil && q.clock.Now().Before(p.validUntil) &&
			(generation != 0 && p.generation >= generation || generation == 0 && p.solve > asked) {
			return planRead{plan: p}
		}
		done := q.startPlanSolve()
		select {
		case <-done:
		case <-timer.C:
			return planRead{plan: q.plans.current.Load(), refreshing: true}
		case <-ctx.Done():
			return planRead{plan: q.plans.current.Load(), refreshing: true}
		}
	}
}

// publishPlan starts a solve after a commit, so readers usually find the
// plan already current. Fixtures without a serving queue solve on demand.
func (q *Queue) publishPlan() {
	if q.readWarm.enabled.Load() {
		q.startPlanSolve()
	}
}

func (q *Queue) startPlanSolve() <-chan struct{} {
	s := &q.plans
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done != nil {
		return s.done
	}
	done := make(chan struct{})
	s.done = done
	go func() {
		q.solvePlan()
		s.mu.Lock()
		s.done = nil
		s.mu.Unlock()
		close(done)
	}()
	return done
}

func (q *Queue) solvePlan() {
	solve := q.plans.solves.Add(1)
	now := q.clock.Now()
	generation := q.planGeneration()
	var source *Queue
	var err error
	if generation == 0 {
		source, _, err = q.liveSource(context.Background(), "", liveCopy{collections: true})
	} else {
		index := q.publishedReads.Load()
		generation = index.capture.generation.seq
		source, err = index.capture.detachedQueue(context.Background(), now, q, func(g *readGeneration) (state, *queueRecords, error) {
			s, err := g.liveInputs(context.Background())
			return s, nil, err
		})
	}
	if err != nil {
		return
	}
	source.clock = observationClock{now}
	p := &publishedPlan{generation: generation, solve: solve, at: now, validUntil: now.Add(planMaxAge), order: map[string]int{}}
	p.plan, p.facts = source.placementPlan()
	for i, start := range p.plan.Starts {
		p.order[start.Job] = i + 1
	}
	for _, r := range p.plan.Waiting {
		if r.Until.After(now) && r.Until.Before(p.validUntil) {
			p.validUntil = r.Until
		}
	}
	for {
		old := q.plans.current.Load()
		if old != nil && old.solve > solve || q.plans.current.CompareAndSwap(old, p) {
			return
		}
	}
}

// publishedPlanNow is the newest plan without waiting for a solve; a
// detached view reads its queue's.
func (q *Queue) publishedPlanNow() *publishedPlan {
	if q.planOwner != nil {
		return q.planOwner.plans.current.Load()
	}
	return q.plans.current.Load()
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
		return &Hold{Kind: "waiting_for_worker", Owner: ownerQueue, Reason: "refresh in progress", Clears: "the queue finishes planning", Next: "wait"}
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
	return &Hold{Kind: "waiting_for_worker", Owner: ownerQueue, Reason: "not yet planned", Clears: "the next plan includes it", Next: "wait"}
}

// age is how old the plan a read used is, at the read's clock.
func (r planRead) age(now time.Time) (float64, bool) {
	if r.plan == nil {
		return 0, r.refreshing
	}
	return max(0, now.Sub(r.plan.at).Seconds()), r.refreshing
}

// planKinds are the eight public kinds of a waiting job's hold.
var planKinds = map[placement.Wait]string{
	placement.StartingSoon: "waiting_for_worker", placement.WaitingForRoom: "waiting_for_room", placement.Preparing: "unprepared",
	placement.WaitingUpstream: "upstream", placement.PausedByYou: "paused", placement.NeedsYou: "needs_you",
	placement.NeedsOwner: "needs_owner", placement.CannotRun: "no_eligible_host",
}

// planHold is the one renderer of a plan reason: its public kind, who acts
// next and what they do.
func planHold(r placement.Reason) *Hold {
	h := &Hold{Kind: planKinds[r.Kind], Owner: ownerQueue, Reason: string(r.Kind), Detail: r.Detail, Next: r.Next(), Scope: r.Machine, code: r.Code,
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
	plan := placement.Place(s, observationClock{now})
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
