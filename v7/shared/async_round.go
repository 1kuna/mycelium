package shared

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/quorum"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

// The owner serializes a call from ReadIndex through publication. It
// keeps the spool alive until the private worker returns, even if the
// caller has already stopped waiting.
type decisionCall struct {
	queued, admitted, preparedAt time.Time
	initial                      paged.Stats
	ctx                          context.Context
	term                         uint64
	input                        command.Input
	src                          *io.SectionReader
	choices                      command.Facts
	fence                        func() error
	done                         chan decisionReply
}

type decisionReply struct {
	root      paged.Root
	candidate Candidate
	err       error
}

type privateResult struct {
	entry          pb.Entry
	pin            *segmentPin
	candidate      Candidate
	storageFailure bool
	err            error
}

type asyncRound struct {
	*asyncStorage
	program   CommandProgram
	debt      replayWindow
	boot      [16]byte
	counter   uint64
	call      *decisionCall
	barrier   []byte
	readIndex uint64
	result    *privateResult
	work      chan privateResult
	stop      context.CancelFunc
	// A successful send reserves peer work, never a vote or Raft match.
	preparePeer func(uint64, pb.Entry) error
}

func (r *asyncRound) leader(term uint64) bool {
	status := r.owner.raw.BasicStatus()
	return term != 0 && status.Term == term && status.RaftState == raft.StateLeader && r.applied.Term == term && !r.progress.stopped()
}

func (r *asyncRound) admit(c *decisionCall) error {
	if r.call != nil || r.work != nil || r.owner.pending != nil || !r.leader(c.term) || r.boot == [16]byte{} || r.counter == ^uint64(0) {
		return ErrUnavailable
	}
	if err := c.ctx.Err(); err != nil {
		return err
	}
	if c.src != nil && !r.index.admit(r.owner.log.last) {
		return ErrUnavailable
	}
	r.counter++
	r.call = c
	c.admitted = time.Now()
	c.initial = r.program.Data.Stats()
	base := r.program.Data.Current()
	key := append([]byte(nil), base.Cluster[:]...)
	key = binary.BigEndian.AppendUint64(key, r.progress.cfg.Member)
	key = append(key, r.boot[:]...)
	r.barrier = binary.BigEndian.AppendUint64(key, r.counter)
	r.owner.raw.ReadIndex(r.barrier)
	return nil
}

func (r *asyncRound) read(state raft.ReadState) {
	if r.call != nil && r.readIndex == 0 && bytes.Equal(r.barrier, state.RequestCtx) && r.leader(r.call.term) {
		r.readIndex = state.Index
	}
}

func (r *asyncRound) startPrivate(base paged.Root) {
	c := r.call
	ctx, cancel := context.WithCancel(c.ctx)
	r.stop = cancel
	out := make(chan privateResult, 1)
	r.work = out
	r.privateBusy = true
	p := r.progress
	p.mu.Lock()
	p.private = p.cfg.Clock.Now()
	p.agreement = p.private.Add(p.cfg.CommitTimeout)
	p.mu.Unlock()
	ctx = context.WithValue(ctx, stepObserver{}, func() { p.advance(&p.private) })
	r.workers.Go(func() {
		result := r.execute(ctx, c, base)
		out <- result
	})
}

func (r *asyncRound) execute(ctx context.Context, c *decisionCall, base paged.Root) privateResult {
	f := c.choices
	f.BaseIndex, f.BaseTerm, f.BaseRoot, f.Sequence = base.Index, base.Term, base.Digest, base.Sequence
	f.Index, f.Term = base.Index+1, c.term
	f.Verdict = 1
	candidate, err := r.program.Prepare(ctx, c.input, c.src, f)
	if err != nil || candidate.Duplicate {
		return privateResult{candidate: candidate, storageFailure: storageFault(err), err: err}
	}
	f = candidate.Facts
	b, err := commandBinding(base, c.input, f)
	if err != nil {
		return privateResult{err: err}
	}
	if err := checkSeal(b, f, candidate.Seal); err != nil {
		return privateResult{err: err}
	}
	StepCompleted(ctx)
	entry, pin, err := r.owner.member.files.stageLocal(ctx, r.progress.cfg.Member, base.Cluster, r.boot, c.input, c.src, f)
	if err != nil {
		return privateResult{storageFailure: ctx.Err() == nil, err: err}
	}
	StepCompleted(ctx)
	if err := r.program.Data.Confirm(ctx, b, candidate.Seal); err != nil {
		pin.Close()
		return privateResult{storageFailure: ctx.Err() == nil && !errors.Is(err, paged.ErrBusy), err: err}
	}
	return privateResult{candidate: candidate, entry: entry, pin: pin}
}

func (r *asyncRound) prepared(result privateResult) error {
	r.stop()
	r.stop = nil
	r.work = nil
	r.privateBusy = false
	p := r.progress
	p.mu.Lock()
	stopped := p.check(p.cfg.Clock.Now())
	p.private = time.Time{}
	p.mu.Unlock()
	r.result = &result
	r.call.preparedAt = time.Now()
	if stopped || result.storageFailure {
		return errors.Join(ErrWithdrawn, result.err)
	}
	if err := r.submitDurable(); err != nil {
		return err
	}
	r.arm()
	if result.err != nil || result.candidate.Duplicate {
		if !r.leader(r.call.term) {
			return r.finish(ErrUnavailable)
		}
		return r.finish(result.err)
	}
	if !r.leader(r.call.term) {
		return r.finish(ErrUnavailable)
	}
	if err := r.owner.reserve(result.entry.Data); err != nil {
		return err
	}
	pending := r.owner.pending
	if err := pending.confirm(pending.leader, pending.want); err != nil {
		return err
	}
	if err := r.call.ctx.Err(); err != nil {
		return r.reject(err)
	}
	for peer := range pending.voters.IDs() {
		if peer != pending.leader {
			if err := r.preparePeer(peer, result.entry); err != nil {
				r.owner.raw.ReportUnreachable(peer)
			}
		}
	}
	return nil
}

func (r *asyncRound) confirm(peer uint64, ack confirmation) error {
	pending := r.owner.pending
	if pending == nil || pending.resolved || r.call == nil || !r.leader(ack.Term) || pending.confirm(peer, ack) != nil {
		return nil
	}
	if pending.voters.VoteResult(pending.votes) != quorum.VoteWon {
		return nil
	}
	if r.progress.stopped() {
		return ErrWithdrawn
	}
	err := r.owner.orderPinned(r.result.pin, func() error {
		if err := r.call.ctx.Err(); err != nil {
			return err
		}
		if r.call.fence != nil {
			if err := r.call.fence(); err != nil {
				return err
			}
		}
		if r.progress.stopped() {
			return ErrWithdrawn
		}
		return r.debt.reserve(pending)
	})
	if errors.Is(err, ErrWithdrawn) {
		return err
	}
	if err != nil {
		return r.reject(err)
	}
	r.clearAgreement()
	return nil
}

func (r *asyncRound) clearAgreement() {
	r.progress.mu.Lock()
	r.progress.agreement = time.Time{}
	r.progress.mu.Unlock()
}

func (r *asyncRound) reject(err error) error {
	if abandon := r.owner.abandon(); abandon != nil {
		return errors.Join(err, abandon)
	}
	return r.finish(err)
}

// Never make a reply depend on the presence of a waiting caller.
func (r *asyncRound) finish(err error) error {
	r.clearAgreement()
	reply := decisionReply{err: err}
	if err == nil {
		reply.root = r.program.Data.Current()
		if r.result != nil {
			reply.candidate = r.result.candidate
		}
	}
	c := r.call
	if err == nil {
		r.program.Data.CaptureReply(c.ctx)
	}
	if !c.queued.IsZero() {
		stats := r.program.Data.Stats()
		timing := &reply.candidate.Timing
		timing.Wait = c.admitted.Sub(c.queued)
		timing.Sync = stats.Sync - c.initial.Sync
		timing.Cleanup = stats.Cleanup - c.initial.Cleanup
		if !c.preparedAt.IsZero() {
			timing.Prepare = c.preparedAt.Sub(c.admitted)
			if r.appliedAt.After(c.preparedAt) {
				timing.Agreement = r.appliedAt.Sub(c.preparedAt)
				timing.Apply = time.Since(r.appliedAt)
			}
		}
	}
	if r.result != nil && r.result.pin != nil {
		pin := r.result.pin
		r.workers.Go(func() { pin.Close() })
	}
	r.call.done <- reply
	r.call = nil
	r.readIndex = 0
	r.barrier = nil
	r.result = nil
	return nil
}

func (r *asyncRound) advance() error {
	c := r.call
	if c == nil {
		return nil
	}
	if r.progress.stopped() {
		return ErrWithdrawn
	}
	if !r.leader(c.term) {
		if r.work != nil {
			r.stop()
			return nil
		}
		return r.finish(ErrUnavailable)
	}
	if r.work != nil {
		return nil
	}
	if r.result != nil {
		entry := r.result.entry
		if r.applied.Index < entry.Index {
			if pending := r.owner.pending; pending != nil && !pending.resolved && c.ctx.Err() != nil {
				return r.reject(c.ctx.Err())
			}
			return nil
		}
		if r.program.Data.Current() != r.result.candidate.Seal.Root {
			return paged.ErrBase
		}
		return r.finish(nil)
	}
	if err := c.ctx.Err(); err != nil {
		return r.finish(err)
	}
	if r.readIndex == 0 || r.applied.Index < r.readIndex {
		return nil
	}
	base := r.program.Data.Current()
	if base.Position != r.applied || base.Index != r.owner.log.last || base.Index != r.owner.raw.BasicStatus().Commit {
		return nil
	}
	if c.src == nil {
		return r.finish(nil)
	}
	r.startPrivate(base)
	return nil
}
