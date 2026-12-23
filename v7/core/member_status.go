package core

import (
	"cmp"
	"context"
	"errors"
	"io"
	"math"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// viewBuild admits one full view build at a time, before any paged pin, so
// many status and admission callers can never hold every read slot.
var viewBuild = make(chan struct{}, 1)

func (m *Member) View(ctx context.Context) (out contract.View, err error) {
	select {
	case viewBuild <- struct{}{}:
		defer func() { <-viewBuild }()
	case <-ctx.Done():
		return out, ctx.Err()
	}
	err = m.bulkRead(ctx, func(v *paged.View) error {
		q, _, err := m.projection(v, true)
		if err != nil {
			return err
		}
		if err := m.exec.extensions.read(v, q.Queue); err != nil {
			return err
		}
		if q.obs, err = m.exec.finishedRuns(v); err != nil {
			return err
		}
		m.mu.Lock()
		contact := m.contact
		m.mu.Unlock()
		q.heardFrom(contact)
		q.mu.Lock()
		out, err = q.view(q.clock.Now(), v.Root().Sequence)
		if !m.exec.returned {
			out.PipelineRestriction = pipelineRestriction
		}
		return err
	})
	return out, err
}

func (m *Member) IdleRelease(ctx context.Context, engines []contract.IdleEngine) contract.IdleRelease {
	var out contract.IdleRelease
	var base paged.Root
	err := m.bulkRead(ctx, func(v *paged.View) error {
		q, _, err := m.projection(v, true)
		if err != nil {
			return err
		}
		base = v.Root()
		out = q.idleRelease(ctx, engines, func() bool { return m.exec.data.Current() == base })
		return nil
	})
	if err != nil || m.exec.data.Current() != base {
		return contract.IdleRelease{}
	}
	return out
}

func (m *Member) PreviewReplicas(ctx context.Context, request contract.ReplicaPreviewRequest) (out contract.ReplicaPreview, err error) {
	err = m.bulkRead(ctx, func(v *paged.View) error {
		view, state, err := m.projection(v, true)
		if err != nil {
			return err
		}
		q := view.Queue
		if err := m.exec.extensions.read(v, q); err != nil {
			return err
		}
		if err := materializeStagingKeys(v, q, state.keys, state.staging); err != nil {
			return err
		}
		q.cfg.Variants = q.submissionCompiler(func(keys []string) error {
			return materializeStagingKeys(v, q, keys, state.staging)
		})
		out, err = q.previewReplicas(ctx, request, v.Root().Sequence)
		return err
	})
	return out, err
}

func (m *Member) CapacityHistory(from, through time.Time) (out []contract.CapacityMiss, err error) {
	err = m.bulkRead(context.Background(), func(v *paged.View) error {
		var err error
		out, err = queueView{pin: v}.capacityHistory(from, through)
		return err
	})
	return out, err
}

func (m *Member) Reliability(from, through time.Time) (out contract.Reliability, err error) {
	err = m.bulkRead(context.Background(), func(v *paged.View) error {
		var err error
		out, err = queueView{pin: v}.reliability(from, through)
		return err
	})
	return out, err
}

func (m *Member) EventSequence() uint64 {
	root, err := m.Barrier(context.Background(), m.LeaderTerm())
	if err != nil {
		return 0
	}
	return root.Sequence
}

func (m *Member) Events(ctx context.Context, after uint64) (contract.EventStream, error) {
	term := m.LeaderTerm()
	if _, err := m.Barrier(ctx, term); err != nil {
		return contract.EventStream{}, err
	}
	leadership, err := m.Leadership(term)
	if err != nil {
		return contract.EventStream{}, err
	}
	cursor := paged.Key{Space: paged.Event}
	// Replay the whole cursor commit after an interrupted delivery.
	if after > 0 {
		cursor.Seq, cursor.Ordinal = after-1, math.MaxUint64
	}
	out := make(chan contract.Event)
	ended := make(chan error, 1)
	streamCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(leadership, cancel)
	go func() {
		defer close(out)
		defer close(ended)
		defer cancel()
		defer stop()
		var seq uint64
		index := 0
		_, err := m.exec.data.Subscribe(streamCtx, cursor, func(ctx context.Context, v *paged.View, row paged.Record) (bool, error) {
			if v.Root().Term != term || m.LeaderTerm() != term {
				return false, shared.ErrUnavailable
			}
			var e contract.Event
			if err := readJSON(v, row.Key, &e); err != nil {
				return false, err
			}
			if seq != row.Seq {
				seq, index = row.Seq, 0
			}
			e.Index = index
			select {
			case out <- e:
				index++
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		})
		if ctx.Err() == nil {
			if leadership.Err() != nil {
				err = shared.ErrUnavailable
			}
			ended <- err
		}
	}()
	return contract.EventStream{Events: out, Errors: ended}, nil
}

// Only wait readers share this cache. A new published plan is decoded
// once, even when many long polls wake together.
type waitPlanCache struct {
	mu       sync.Mutex
	term     uint64
	digest   [32]byte
	plan     contract.Plan
	jobs     [2][32]byte
	families map[string]accepted
}

func (c *waitPlanCache) read(v *paged.View) (contract.Plan, error) {
	r, err := v.Seek(planKey)
	if err == io.EOF || err == nil && r.Key != planKey {
		return contract.Plan{}, nil
	}
	if err != nil {
		return contract.Plan{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	term := v.Root().Term
	if c.term != term || c.digest != r.Digest {
		h, err := readPlan(v, term)
		if err != nil {
			return contract.Plan{}, err
		}
		c.term, c.digest, c.plan = term, r.Digest, h.Plan
	}
	return c.plan, nil
}

// Only terminal state is needed to tally finished pieces. A check-in
// changing machine samples leaves both job ranges unchanged.
func (c *waitPlanCache) finishedPieces(v *paged.View, parent *pagedJob) (accepted, error) {
	stamp, indexed, err := rowStamp(v, store.Jobs, math.MinInt64, math.MaxInt64)
	if err != nil {
		return accepted{}, err
	}
	c.mu.Lock()
	if indexed && stamp == c.jobs {
		if tally, ok := c.families[parent.ID]; ok {
			c.mu.Unlock()
			return tally, nil
		}
	}
	c.mu.Unlock()
	tally := newAccepted()
	for _, id := range parent.Children {
		child, err := loadControl(v, id)
		if err != nil {
			return accepted{}, err
		}
		if child.State.Terminal() {
			tally.count(&child.Job)
		}
	}
	if indexed {
		c.mu.Lock()
		if stamp != c.jobs || c.families == nil {
			c.jobs = stamp
			c.families = map[string]accepted{}
		}
		c.families[parent.ID] = tally
		c.mu.Unlock()
	}
	return tally, nil
}

func (idx *deliveryIndex) waitJob(v *paged.View, id string) (*pagedJob, error) {
	j, err := loadControl(v, id)
	if err != nil {
		return nil, err
	}
	report, err := idx.report(v, j)
	if err != nil {
		return nil, err
	}
	j.Spec.Name = cmp.Or(j.Spec.Name, report.Spec.Name)
	j.Spec.Deadline, j.Spec.ExpectedMinutes, j.Spec.Logs = report.Spec.Deadline, report.Spec.ExpectedMinutes, report.Spec.Logs
	if j.Pause != nil && report.Pause != nil && j.PauseRevision == report.PauseRevision {
		j.Pause.Reason = report.Pause.Reason
	}
	if j.OriginalReason {
		j.Reason = report.Reason
	}
	if j.OriginalNeeds {
		j.NeedsYou = report.NeedsYou
	}
	if j.OriginalDiagnostic {
		j.Diagnostic = report.Diagnostic
	}
	if !j.WorkerUpdated && j.SpecRef >= 1<<63 {
		j.LastHold, j.PieceHolds = report.LastHold, report.PieceHolds
		j.Checkpoint = report.Checkpoint
		if j.StartBuildWait != nil {
			j.StartBuildWait = report.StartBuildWait
		}
	}
	return j, restoreReport(v, j)
}

// Resolve only the requested families. The plan supplies explanations,
// while state, custody and build progress come from the same pin.
func (m *Member) waitAt(v *paged.View, r contract.WaitRequest) (contract.WaitReply, bool, error) {
	q := queueView{Queue: queueImage(m.config), pin: v}
	q.clock = contract.NewFakeClock(m.clock.Now())
	ids := slices.Clone(r.IDs)
	var havePlan bool
	var retained []int
	// load adds a job with what its wait state depends on: the attempt it
	// runs, its unfinished pieces and the job it waits for.
	var load func(id string) (*pagedJob, *store.PagedAttempt, error)
	load = func(id string) (*pagedJob, *store.PagedAttempt, error) {
		j, err := m.exec.deliveries.waitJob(v, id)
		if err != nil {
			return nil, nil, err
		}
		q.jobs[id] = &j.Job
		if !j.State.Terminal() && len(j.Children) > 0 {
			tally, err := m.exec.waitPlan.finishedPieces(v, j)
			if err != nil {
				return nil, nil, err
			}
			q.pieces[id] = tally
			for _, child := range j.Children {
				if tally.done[child] {
					continue
				}
				if _, _, err := load(child); err != nil {
					return nil, nil, err
				}
			}
		}
		if waitingForDependency(&j.Job) && q.jobs[j.Spec.After.Job] == nil {
			if _, _, err := load(j.Spec.After.Job); err != nil && !errors.Is(err, paged.ErrMissing) {
				return nil, nil, err
			}
		}
		if j.Attempt == 0 {
			return j, nil, nil
		}
		a, ok, err := readAttemptControl(v, contract.AttemptRef{Job: id, Attempt: j.Attempt})
		if err != nil || !ok {
			return j, nil, err
		}
		if a.Live() {
			q.attempts[store.AttemptID(a.Ref)] = &a.Attempt
			if err := q.loadMachine(a.Machine); err != nil {
				return nil, nil, err
			}
		}
		return j, &a, nil
	}
	for i, id := range ids {
		full, err := resolveJob(v, id)
		if err != nil {
			return contract.WaitReply{}, false, err
		}
		ids[i] = full
		j, a, err := load(full)
		if err != nil {
			return contract.WaitReply{}, false, err
		}
		if !j.State.Terminal() && !havePlan {
			q.plan, err = m.exec.waitPlan.read(v)
			if err != nil {
				return contract.WaitReply{}, false, err
			}
			q.obs, err = m.exec.finishedRuns(v)
			if err != nil {
				return contract.WaitReply{}, false, err
			}
			havePlan = true
		}
		if a != nil && q.checkDiagnostics(&j.Job) && (a.KeptFiles != 0 || len(a.Kept) > 0) {
			retained = append(retained, i)
		}
		if build := j.StartBuildWait; build != nil {
			if err := q.loadMachine(build.Machine); err != nil {
				return contract.WaitReply{}, false, err
			}
		}
	}
	// Reply holds and advice can escape to callers. Keep their pointers
	// independent of the immutable plan shared by other waiters.
	reasons := q.plan.Reasons
	q.plan.Reasons = make(map[string]contract.Reason, len(q.jobs))
	for id := range q.jobs {
		if reason, ok := reasons[id]; ok {
			reason.VariantAdvice = slices.Clone(reason.VariantAdvice)
			if reason.By != nil {
				reason.By = tptr(*reason.By)
			}
			q.plan.Reasons[id] = reason
		}
	}
	reply, moved, err := q.waitStates(ids, r.After)
	if err != nil {
		return contract.WaitReply{}, false, err
	}
	for _, i := range retained {
		row := &reply.Jobs[i]
		if row.Next == "" {
			row.Next = (contract.AttemptRef{Job: row.ID, Attempt: q.jobs[row.ID].Attempt}).KeptFileAction()
		}
	}
	return reply.WaitReply, moved, nil
}

// loadMachine adds a worker and its latest check-in to a pinned view.
func (q queueView) loadMachine(id string) error {
	if q.machines[id] != nil {
		return nil
	}
	w := new(machine)
	ok, err := readWorkerRow(q.pin, store.Machines, id, &w.rec)
	if err != nil || !ok {
		return err
	}
	if err := w.restoreSample(q.pin, q.pin.Root().Term, false); err != nil {
		return err
	}
	q.machines[id] = w
	return nil
}

func (m *Member) Wait(ctx context.Context, r contract.WaitRequest) (contract.WaitReply, error) {
	if err := validateWait(r); err != nil {
		return contract.WaitReply{}, err
	}
	term := m.LeaderTerm()
	var seq uint64
	var reply contract.WaitReply
	var moved bool
	read := func(v *paged.View) error {
		if term != v.Root().Term {
			return shared.ErrUnavailable
		}
		var err error
		seq = v.Root().Sequence
		reply, moved, err = m.waitAt(v, r)
		return err
	}
	if err := m.bulkRead(ctx, read); err != nil || moved || r.Seconds <= 0 {
		return reply, err
	}
	ids, err := waitForJobs(ctx, m.clock, m.Events, seq, r, reply)
	if err != nil {
		return contract.WaitReply{}, err
	}
	r.IDs = ids
	err = m.bulkRead(ctx, read)
	return reply, err
}

// heardFrom counts a check-in from when it reached the queue, as loss
// deadlines do. A check-in still waiting for its decision means the queue
// is late, not that the machine is silent.
func (q *Queue) heardFrom(contact *Queue) {
	if contact == nil {
		return
	}
	contact.contactMu.Lock()
	defer contact.contactMu.Unlock()
	for id, c := range contact.contacts {
		if m := q.machines[id]; m != nil && c.arrived.After(m.lastSeen) {
			m.lastSeen = c.arrived
		}
	}
}
