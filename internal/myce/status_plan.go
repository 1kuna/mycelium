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
// status, wait, run and history read takes its job reasons from it, and the
// writer applies it (applyPlan); neither plans.
type publishedPlan struct {
	at         time.Time
	validUntil time.Time // The earliest time a time-only input can change it.
	plan       placement.Plan
	facts      placementFacts
	order      map[string]int // Start order, from 1.
	effects    bool           // Its fleet-wide actions would change its source state.
}

// Fair-share decay and sampled memory growth move with time continuously and
// have no boundary to wait for. A plan older than one host memory sample
// window is re-solved, so neither drifts further than a sample would.
const planMaxAge = hostMemorySampleFreshFor

// How long a read with no deadline of its own waits for a solve before it
// answers "refresh in progress": one refresh period of the status page.
const planReadWait = 5 * time.Second

// planSolver shares in-flight solves and retains the newest completed plans.
type planSolver struct {
	mu     sync.Mutex
	plans  map[planKey]*planSolve
	latest *publishedPlan // The completed plan of the newest state.
	solves atomic.Uint64
}

type planKey struct {
	generation, contact uint64
	source              *Queue // Identity of the publication, including contact-only republishes.
}

func (q *Queue) planKey(index *publishedReadIndex, revision uint64) planKey {
	if generation := q.planGeneration(index); generation != 0 {
		return planKey{generation, revision, index.capture.source}
	}
	return planKey{}
}

type planContactKey struct{}

func (q *Queue) frozenStatusContact() *Queue {
	view := &Queue{clock: q.clock, s: q.s, lossTimeouts: q.lossTimeouts}
	q.freezeContactView(view)
	view.contactRevision.Store(q.contactRevision.Load())
	return view
}

func (q *Queue) pinStatusContact(ctx context.Context) context.Context {
	index := q.readIndex(ctx)
	if q.planGeneration(index) == 0 || ctx.Value(planContactKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, planContactKey{}, index.capture.statusContactInputs(q, q.clock.Now()).frozenStatusContact())
}

type planSolve struct {
	at   time.Time
	done chan struct{}
	plan *publishedPlan // Read under planSolver.mu or after done closes.
}

// Retain four completed plans so overlapping reads can share recent solves.
const planGenerations = 4

// planRead is the plan one read uses. Refreshing means the solve for the
// read's generation missed the read's deadline; it then carries no plan.
type planRead struct {
	plan       *publishedPlan
	refreshing bool
}

// planGeneration is the committed generation behind a published read; 0
// when there is none to solve from (before the first publication), and plans
// copy the live queue instead.
func (q *Queue) planGeneration(index *publishedReadIndex) uint64 {
	if index == nil || index.capture == nil || index.capture.generation == nil {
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
// reasons describe the same committed facts as the read's rows. Each read
// takes one result and waits at most readWait for it.
func (q *Queue) readPlan(ctx context.Context) planRead {
	ctx = q.pinStatusContact(q.pinStatusRead(ctx))
	contact, _ := ctx.Value(planContactKey{}).(*Queue)
	at := q.clock.Now()
	if contact != nil {
		at = contact.clock.Now()
	}
	solve := q.startPlanSolve(q.readIndex(ctx), contact)
	select {
	case <-solve.done:
	default:
		timer := time.NewTimer(readWait(ctx))
		defer timer.Stop()
		select {
		case <-solve.done:
		case <-timer.C:
			return planRead{refreshing: true}
		case <-ctx.Done():
			return planRead{refreshing: true}
		}
	}
	if p := solve.plan; p != nil && at.Before(p.validUntil) {
		return planRead{plan: p}
	}
	return planRead{refreshing: true}
}

func contextDeadline(ctx context.Context) time.Time {
	d, _ := ctx.Deadline()
	return d
}

func transportDeadline(ctx context.Context) time.Time {
	d, _ := ctx.Value(transportDeadlineKey{}).(time.Time)
	return d
}

// publishPlan starts the new generation's solve after a commit, so readers
// usually find it ready. Fixtures without a serving queue solve on demand.
func (q *Queue) publishPlan() {
	if q.readWarm.enabled.Load() {
		index := q.publishedReads.Load()
		if q.planGeneration(index) != 0 {
			q.startPlanSolve(index, nil)
		}
	}
}

// Readers keep the solve they joined. Eviction only affects future lookups,
// so even an evicted pin can use its own result after a single solve.
func (q *Queue) startPlanSolve(index *publishedReadIndex, contact *Queue) *planSolve {
	key, s := planKey{}, &q.plans
	at := q.clock.Now()
	if q.planGeneration(index) != 0 {
		inputs := cmp.Or(contact, index.capture.contactInputs)
		key = q.planKey(index, inputs.contactRevision.Load())
		at = inputs.clock.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	existing := s.plans[key]
	// A later reader may have refreshed the plan while this capture was
	// projecting its rows. Keep that newer cached result and solve locally.
	cache := existing == nil || !at.Before(existing.at)
	if cache && existing != nil && (existing.plan == nil || at.Before(existing.plan.validUntil)) {
		return existing
	}
	if s.plans == nil {
		s.plans = map[planKey]*planSolve{}
	}
	solve := &planSolve{at: at, done: make(chan struct{})}
	if cache {
		s.plans[key] = solve
	}
	go func() {
		p := q.solvePlan(index, contact)
		s.mu.Lock()
		solve.plan = p
		if p != nil && key.generation != 0 && (s.latest == nil || p.plan.Revision >= s.latest.plan.Revision) {
			s.latest = p
		}
		if p == nil || key.generation == 0 {
			if s.plans[key] == solve {
				delete(s.plans, key)
			}
		} else {
			var completed []planKey
			for g, entry := range s.plans {
				if entry.plan != nil {
					completed = append(completed, g)
				}
			}
			slices.SortFunc(completed, func(a, b planKey) int {
				return cmp.Or(cmp.Compare(a.generation, b.generation), cmp.Compare(a.contact, b.contact))
			})
			for _, g := range completed[:max(0, len(completed)-planGenerations)] {
				delete(s.plans, g)
			}
		}
		close(solve.done)
		s.mu.Unlock()
	}()
	return solve
}

// solvePlan plans index's committed generation (or a copy of the live queue)
// at the current clock, outside q.mu. Nil when its inputs cannot be read.
func (q *Queue) solvePlan(index *publishedReadIndex, contact *Queue) *publishedPlan {
	q.plans.solves.Add(1)
	p := &publishedPlan{at: q.clock.Now(), order: map[string]int{}}
	var source *Queue
	var err error
	if q.planGeneration(index) == 0 {
		source, _, err = q.liveSource(context.Background(), "", liveCopy{collections: true})
	} else {
		if contact == nil {
			contact = index.capture.contactInputs.frozenStatusContact()
		}
		p.at = contact.clock.Now()
		ctx := context.WithValue(context.Background(), planContactKey{}, contact)
		source, err = index.capture.detachedQueue(ctx, p.at, func(g *readGeneration) (state, *queueRecords, error) {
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
	p.validUntil = source.statusDeadline(p.facts.snapshot.Jobs, p.plan.Waiting)
	p.effects = source.planEffects(p.plan, p.facts.snapshot)
	return p
}

// awaitPlan is the plan of the newest publication, at least as new as the
// caller's own commit; nil when the caller's context ends first.
func (q *Queue) awaitPlan(ctx context.Context) *publishedPlan {
	solve := q.startPlanSolve(q.publishedReads.Load(), nil)
	select {
	case <-solve.done:
		return solve.plan
	case <-ctx.Done():
		return nil
	}
}

// latestPlan is the newest completed plan, nil before the first.
func (q *Queue) latestPlan() *publishedPlan {
	q.plans.mu.Lock()
	defer q.plans.mu.Unlock()
	return q.plans.latest
}

// statusDeadline is the first time a time-only input of status changes: a worker's
// contact allowance or loss timeout, a memory sample's freshness, a
// cooldown, a stop deadline or a reason's expiry; at most planMaxAge.
func (q *Queue) statusDeadline(jobs []placement.Job, waiting map[string]placement.Reason) time.Time {
	now := q.clock.Now()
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
	for _, j := range jobs {
		for _, t := range j.Needs.AvoidUntil {
			at(t)
		}
		for _, a := range j.Attempts {
			at(a.StopDeadline)
		}
	}
	for _, r := range waiting {
		at(r.Until)
	}
	return until
}

// placementPlan is the fleet plan over this queue's facts at its clock.
func (q *Queue) placementPlan(extra ...*Job) (placement.Plan, placementFacts) {
	facts := q.placementSnapshot(planScope{}, extra...)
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

// Resolve's detached view owns both the inventory and the hypothetical plan.
func hypotheticalHold(plan placement.Plan, id string) *Hold {
	if why, waiting := plan.Waiting[id]; waiting {
		return planHold(why)
	}
	for _, start := range plan.Starts {
		if start.Job == id {
			return planHold(placement.Reason{Kind: placement.StartingSoon, Code: "starting", Machine: start.Machine})
		}
	}
	return planHold(placement.Reason{Kind: placement.CannotRun, Code: "no_machine", Detail: "no machine can run it"})
}
