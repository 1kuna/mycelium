package core

import (
	"container/list"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"runtime/trace"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// The terminal owner publishes through the same executor and projection as
// a quorum. Its exclusive writer binding replaces agreement after retirement.
type memberOwner interface {
	LeaderTerm() uint64
	Leader() uint64
	Leadership(uint64) (context.Context, error)
	LeadershipChanged() <-chan struct{}
	FirstLeader() <-chan struct{}
	Done() <-chan struct{}
	Close() error
	Barrier(context.Context, uint64) (paged.Root, error)
	Decide(context.Context, uint64, command.Input, *io.SectionReader, command.Facts, bool, func() error) (shared.Candidate, paged.Root, error)
}

type terminalOwner struct {
	clock     contract.Clock
	writer    decisionWriter
	collector sync.WaitGroup
	start     sync.Once
	exec      *executor
	ctx       context.Context
	stop      context.CancelFunc
	ready     chan struct{}
	id, term  uint64
}

// Give waiting foreground work priority over maintenance, as the shared
// owner does. Under continuous foreground load, admit one bounded
// maintenance turn between bursts so the cleanup backlog can drain.
const returnedControlBurst = 8

type decisionWriter struct {
	mu         sync.Mutex
	active     bool
	foreground list.List
	background list.List
	controls   int
}

func (w *decisionWriter) acquire(ctx context.Context, background bool) error {
	w.mu.Lock()
	if err := ctx.Err(); err != nil {
		w.mu.Unlock()
		return err
	}
	if !w.active {
		w.admit(background)
		w.mu.Unlock()
		return nil
	}
	queue := &w.foreground
	if background {
		queue = &w.background
	}
	ready := make(chan struct{})
	entry := queue.PushBack(ready)
	w.mu.Unlock()

	select {
	case <-ready:
		if err := ctx.Err(); err != nil {
			w.release()
			return err
		}
		return nil
	case <-ctx.Done():
		w.mu.Lock()
		select {
		case <-ready:
			w.handoff()
		default:
			queue.Remove(entry)
		}
		w.mu.Unlock()
		return ctx.Err()
	}
}

func (w *decisionWriter) admit(background bool) {
	w.active = true
	if background {
		w.controls = 0
	} else {
		w.controls = min(w.controls+1, returnedControlBurst)
	}
}

// Hand the turn directly to a queued caller. A busy submitter can
// otherwise reenter while a check-in is still waking from the last turn.
func (w *decisionWriter) handoff() {
	queue := &w.foreground
	background := w.background.Len() != 0 && (w.foreground.Len() == 0 || w.controls >= returnedControlBurst)
	if background {
		queue = &w.background
	}
	if next := queue.Front(); next != nil {
		w.admit(background)
		close(queue.Remove(next).(chan struct{}))
	} else {
		w.active = false
	}
}

func (w *decisionWriter) release() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handoff()
}

func OpenReturnedMember(ctx context.Context, id store.ReplicaID, root paged.Root, seal contract.TerminalSeal, profile contract.QueueCluster, dir, scratch string, limits paged.Limits, config Config, alerts func(contract.View) []contract.Alert, install orderedInstaller) (*Member, *paged.Store, error) {
	m, data, err := openReturned(ctx, id.Member, root, seal, profile, dir, scratch, limits, config, alerts, install)
	if err != nil {
		return nil, nil, err
	}
	owner := m.memberOwner.(*terminalOwner)
	m.exec.retentionSource = id
	m.exec.returned, m.exec.places, m.exec.watch = true, config.Planner, config.Watch
	m.exec.startupEdits = make(map[paged.Key]bool)
	owner.collector.Go(func() { data.RunCollection(owner.ctx) })
	return m, data, nil
}

// StartServing starts the contact grace and rebuilds disposable state after
// the listener opens. Check-ins and submits already have ordered storage.
func (m *Member) StartServing() {
	owner, ok := m.memberOwner.(*terminalOwner)
	if !ok || !m.exec.returned {
		return
	}
	owner.start.Do(func() {
		m.mu.Lock()
		m.contact.contactMu.Lock()
		// Allow a full window to reconnect. Ordered decisions still use
		// the persisted opening time for this term.
		m.contact.openedAt = m.clock.Now()
		m.contact.contactMu.Unlock()
		m.mu.Unlock()

		owner.collector.Go(func() {
			for owner.ctx.Err() == nil {
				if err := owner.restoreProjections(); err == nil {
					return
				} else if owner.ctx.Err() == nil {
					log.Printf("queue: startup projection rebuild: %v", err)
				}
				select {
				case <-owner.ctx.Done():
				case <-owner.clock.After(time.Second):
				}
			}
		})
	})
}

func (o *terminalOwner) restoreProjections() error {
	p, err := o.loadProjections()
	if err != nil {
		return err
	}
	return o.publishPlanner(p)
}

func (o *terminalOwner) loadProjections() (*plannerState, error) {
	e := o.exec
	if e.importedRecipes.Load() == nil {
		if err := e.data.ReadTick(o.ctx, e.primeImportedRecipes); err != nil {
			return nil, err
		}
	}
	if err := e.data.ReadTick(o.ctx, e.finished.refresh); err != nil {
		return nil, err
	}
	var p *plannerState
	err := e.data.ReadTick(o.ctx, func(v *paged.View) error {
		var err error
		p, err = loadPlanner(v, o.term)
		return err
	})
	return p, err
}

func (o *terminalOwner) publishPlanner(p *plannerState) error {
	e := o.exec
	for {
		if err := o.writer.acquire(o.ctx, true); err != nil {
			return err
		}
		if len(e.startupEdits) == 0 {
			root := e.data.Current()
			p.index = root.Index
			err := e.data.PrimeProjection(root, p)
			if err == nil {
				e.startupEdits = nil
			}
			o.writer.release()
			return err
		}
		pending := e.startupEdits
		e.startupEdits = make(map[paged.Key]bool)
		o.writer.release()
		if err := e.data.ReadTick(o.ctx, func(v *paged.View) error {
			var err error
			p, err = p.advance(v, slices.Collect(maps.Keys(pending)), o.term, true, nil)
			return err
		}); err != nil {
			// The next build reads a new complete snapshot, which already
			// includes the edits we drained before this read failed.
			return err
		}
	}
}

// The signed retirement root and the physical writer binding must both
// match before startup can access a writer.
func openReturned(ctx context.Context, id uint64, root paged.Root, seal contract.TerminalSeal, profile contract.QueueCluster, dir, scratch string, limits paged.Limits, config Config, alerts func(contract.View) []contract.Alert, install orderedInstaller) (*Member, *paged.Store, error) {
	if seal.Root != root.Digest || seal.Term != root.Term || seal.Index != root.Index || seal.Sequence != root.Sequence || hex.EncodeToString(root.Cluster[:]) != profile.Cluster || id == 0 || !seal.Valid(profile.SealKey, profile.Cluster, 1) || config.Clock == nil || alerts == nil || install == nil {
		return nil, nil, shared.ErrInvalidBootstrap
	}
	data, err := paged.OpenWriter(dir, limits, root)
	if err != nil {
		return nil, nil, err
	}
	if err := data.PrepareIndex(ctx); err != nil {
		data.Close()
		return nil, nil, err
	}
	e := newCommandExecutor(data, scratch, alerts, install)
	ctx, stop := context.WithCancel(ctx)
	owner := &terminalOwner{clock: config.Clock, exec: e, ctx: ctx, stop: stop, ready: make(chan struct{}), id: id, term: seal.Term}
	close(owner.ready)
	m := &Member{memberOwner: owner, config: config, exec: e, clock: config.Clock, cluster: profile.Cluster, seal: &seal}
	if err := data.ReadControl(ctx, func(v *paged.View) error {
		return readWorkerJSON(v, readinessKey, &m.opened)
	}); err != nil && !errors.Is(err, paged.ErrMissing) {
		stop()
		return nil, nil, errors.Join(err, data.Close())
	}
	m.contact = queueImage(Config{Clock: config.Clock})
	m.contact.openedAt = config.Clock.Now()
	m.demand = demandReader{clock: config.Clock, data: data, dir: scratch, cluster: profile.Cluster, generation: seal.Generation, barrier: m.transferBarrier}
	return m, data, nil
}

func (o *terminalOwner) LeaderTerm() uint64 {
	if o.ctx.Err() != nil {
		return 0
	}
	return o.term
}
func (o *terminalOwner) Leader() uint64 { return o.id }
func (o *terminalOwner) Leadership(term uint64) (context.Context, error) {
	if term == 0 || term != o.LeaderTerm() {
		return nil, shared.ErrUnavailable
	}
	return o.ctx, nil
}
func (o *terminalOwner) LeadershipChanged() <-chan struct{} { return o.ctx.Done() }
func (o *terminalOwner) FirstLeader() <-chan struct{}       { return o.ready }
func (o *terminalOwner) Done() <-chan struct{}              { return o.ctx.Done() }
func (o *terminalOwner) Close() error {
	o.stop()
	o.start.Do(func() {})
	o.collector.Wait()
	if err := o.writer.acquire(context.Background(), false); err != nil {
		return err
	}
	o.writer.release()
	return nil
}
func (o *terminalOwner) Barrier(ctx context.Context, term uint64) (paged.Root, error) {
	if err := ctx.Err(); err != nil {
		return paged.Root{}, err
	}
	if _, err := o.Leadership(term); err != nil {
		return paged.Root{}, err
	}
	return o.exec.data.Current(), nil
}

func (o *terminalOwner) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (candidate shared.Candidate, root paged.Root, err error) {
	// Measure real elapsed time independently of the scheduling clock.
	elapsed := contract.SystemClock{}
	queued := elapsed.Now()
	cleanup := o.exec.data.Stats().Cleanup
	if err := o.writer.acquire(ctx, background); err != nil {
		return shared.Candidate{}, o.exec.data.Current(), err
	}
	defer o.writer.release()
	defer func() {
		if err == nil {
			o.exec.data.CaptureReply(ctx)
		}
	}()
	admitted := elapsed.Now()
	initialSync := o.exec.data.Stats().Sync
	var applying time.Time
	defer func() {
		// The returned owner has no quorum phase. A duplicate or a
		// failed preparation ends before publication starts.
		end := elapsed.Now()
		stats := o.exec.data.Stats()
		d := &candidate.Timing
		d.Wait = admitted.Sub(queued)
		d.Sync = stats.Sync - initialSync
		d.Cleanup = stats.Cleanup - cleanup
		if applying.IsZero() {
			d.Prepare = end.Sub(admitted)
		} else {
			d.Prepare = applying.Sub(admitted)
			d.Apply = end.Sub(applying)
		}
	}()
	base, err := o.Barrier(ctx, term)
	if err != nil {
		return shared.Candidate{}, base, err
	}
	prune, err := prunePreparation(ctx, base)
	if err != nil {
		return shared.Candidate{}, base, err
	}
	f.BaseIndex, f.BaseTerm, f.BaseRoot, f.Sequence = base.Index, base.Term, base.Digest, base.Sequence
	f.Index, f.Term, f.Verdict = base.Index+1, term, 1
	if in.Op == command.Plan || in.Op == command.Tick || in.Op == command.Replicas || in.Op == command.PipelinePull || in.Op == command.PipelineSettle {
		f.Clock = o.clock.Now().UnixNano()
	}
	prepare := trace.StartRegion(ctx, "queue decision prepare")
	x, prior, err := o.exec.beginPrepared(ctx, in, src, f, false, prune)
	prepare.End()
	if err != nil {
		return shared.Candidate{}, base, err
	}
	if prior != nil {
		raw, err := json.Marshal(prior)
		return shared.Candidate{Duplicate: true, Result: raw}, base, err
	}
	if (in.Op == command.PipelinePull || in.Op == command.PipelineSettle) && len(x.request.pipelineEdits) == 0 {
		// An empty poll, a replayed lease, or an acknowledged settlement
		// can answer from the pinned base without another durable receipt.
		raw, err := json.Marshal(decisionReceipt{Result: x.request.result})
		return shared.Candidate{Duplicate: true, Result: raw}, base, err
	}
	if in.Op == command.Prune {
		var result pruneResult
		if result.emptyScan(x.request.value) {
			raw, err := json.Marshal(result)
			return shared.Candidate{Result: raw}, base, err
		}
	}
	execute := trace.StartRegion(ctx, "queue decision execute")
	final, err := x.finishPrivate(ctx)
	execute.End()
	if err != nil {
		return shared.Candidate{}, base, err
	}
	if fence != nil {
		if err := fence(); err != nil {
			return shared.Candidate{}, base, err
		}
	}
	if _, err := o.Leadership(term); err != nil {
		return shared.Candidate{}, base, err
	}
	applying = elapsed.Now()
	if err := x.commit(ctx, in, final); err != nil {
		return shared.Candidate{}, base, err
	}
	return shared.Candidate{Facts: final, Seal: x.seal, Receipt: x.key}, o.exec.data.Current(), nil
}
