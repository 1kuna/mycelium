package core

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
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
	mu        sync.Mutex
	collector sync.WaitGroup
	exec      *executor
	ctx       context.Context
	stop      context.CancelFunc
	ready     chan struct{}
	id, term  uint64
}

func OpenReturnedMember(ctx context.Context, id uint64, root paged.Root, seal contract.TerminalSeal, profile contract.QueueCluster, dir, scratch string, limits paged.Limits, config Config, alerts func(contract.View) []contract.Alert, install orderedInstaller) (*Member, *paged.Store, error) {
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
	if err := e.prime(ctx, config.Clock); err != nil {
		stop()
		return nil, nil, errors.Join(err, data.Close())
	}
	owner.collector.Go(func() { data.RunCollection(ctx) })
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
	o.collector.Wait()
	o.mu.Lock()
	o.mu.Unlock()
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

var errPlanSuperseded = errors.New("plan superseded before the writer turn")

func (o *terminalOwner) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, _ bool, fence func() error) (shared.Candidate, paged.Root, error) {
	if in.Op != command.Tick && in.Op != command.Plan {
		return o.commitDecision(ctx, term, in, src, f, fence, nil)
	}
	prepared, _ := ctx.Value(proposalKey{}).(proposal)
	if prepared.event != in.Event {
		prepared = proposal{}
	}
	for {
		base, err := o.Barrier(ctx, term)
		if err != nil {
			return shared.Candidate{}, base, err
		}
		if prepared.base != base || prepared.event != in.Event {
			// Equivalent heartbeat samples can advance the root without
			// changing placement. Check that possibility on a pinned
			// reader before competing for the writer turn.
			same := false
			if prepared.plan != nil && prepared.plan.validation != nil {
				choices := f
				choices.Term = term
				same, err = prepared.plan.validation.matches(ctx, o.exec, base, choices)
			}
			if err == nil && !same {
				prepared, err = o.exec.eventProposal(ctx, in, f, term, base)
			}
			if errors.Is(err, paged.ErrBase) && o.exec.data.Current() != base {
				continue
			}
			if err != nil {
				return shared.Candidate{}, base, err
			}
			prepared.base = base
		}
		proposed := context.WithValue(ctx, proposalKey{}, prepared)
		candidate, root, err := o.commitDecision(proposed, term, in, src, f, fence, &prepared.base)
		if err != errPlanSuperseded {
			return candidate, root, err
		}
	}
}

func (o *terminalOwner) commitDecision(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, fence func() error, proposedBase *paged.Root) (candidate shared.Candidate, root paged.Root, err error) {
	queued := o.clock.Now()
	cleanup := o.exec.data.Stats().Cleanup
	o.mu.Lock()
	defer o.mu.Unlock()
	admitted := o.clock.Now()
	initialSync := o.exec.data.Stats().Sync
	var applying time.Time
	defer func() {
		// The returned owner has no quorum phase. A duplicate or a
		// failed preparation ends before publication starts.
		end := o.clock.Now()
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
	if proposedBase != nil && *proposedBase != base {
		return shared.Candidate{}, base, errPlanSuperseded
	}
	f.BaseIndex, f.BaseTerm, f.BaseRoot, f.Sequence = base.Index, base.Term, base.Digest, base.Sequence
	f.Index, f.Term, f.Verdict = base.Index+1, term, 1
	x, prior, err := o.exec.begin(ctx, in, src, f, false)
	if err != nil {
		return shared.Candidate{}, base, err
	}
	if prior != nil {
		raw, err := json.Marshal(prior)
		return shared.Candidate{Duplicate: true, Result: raw}, base, err
	}
	final, err := x.finishPrivate(ctx)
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
	applying = o.clock.Now()
	if err := x.publish(ctx, in, final); err != nil {
		return shared.Candidate{}, base, err
	}
	return shared.Candidate{Facts: final, Seal: x.seal, Receipt: x.key}, o.exec.data.Current(), nil
}
