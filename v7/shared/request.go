package shared

import (
	"bytes"
	"context"
	"crypto/sha256"
	"time"

	"mycelium/v7/files"
	"mycelium/v7/store"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Reply carries a read result or the outcome from a durable receipt.
// Replayed tells callers to suppress any one-shot actions on a retry.
type Reply struct {
	Value    []byte
	Seq      uint64
	Replayed bool
}

// Request is admitted by the Raft owner. Only Wait runs on the caller's
// goroutine. Cancellation can abandon a reply, never an admitted proposal.
type Request struct {
	ctx     context.Context
	stopped <-chan struct{}
	lost    <-chan struct{}
	ready   chan struct{}
	op      *store.Operation
	reply   Reply
	err     error

	// Owner only, until ready closes.
	term, readIndex, proposal uint64
	token                     []byte
	deadline                  time.Time
	fn                        func(*store.Tx) ([]byte, error)
	receipt                   store.Receipt
	publish                   func(uint64)
}

func (r *Request) Wait() (Reply, error) {
	select {
	case <-r.ctx.Done():
	case <-r.stopped:
	case <-r.lost:
	case <-r.ready:
	}
	// A buffered read has already passed ReadIndex and local apply.
	// Write replies, including replayed receipts, still require the term.
	lost := r.lost
	if r.op == nil {
		lost = nil
	}
	select {
	case <-r.ctx.Done():
		return Reply{}, r.ctx.Err()
	case <-r.stopped:
		return Reply{}, ErrWithdrawn
	case <-lost:
		return Reply{}, ErrUnavailable
	default:
	}
	select {
	case <-r.ready:
		return r.reply, r.err
	default:
		return Reply{}, ErrUnavailable
	}
}

type queueState struct {
	*store.DB
	decisions   *files.DecisionStore
	lost        chan struct{}
	pending     *Request
	unconfirmed int
}

func (q *queueState) apply(e pb.Entry) error {
	// Barriers are empty. An inline batch always has a checksum plus a
	// nonempty body, so exactly one digest unambiguously names a batch.
	data := e.Data
	if len(data) == sha256.Size {
		batch, err := q.decisions.Read([sha256.Size]byte(data))
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return files.ErrIntegrity
		}
		data = batch
	}
	receipt, err := q.ApplyEntry(store.Position{Index: e.Index, Term: e.Term}, data)
	if p := q.pending; err == nil && p != nil && p.proposal == e.Index && p.term == e.Term {
		p.receipt = receipt
	}
	return err
}

// publish runs after the SQLite apply transaction has closed. Only the
// leader that prepared this exact decision has private copies to install.
func (q *queueState) publish(e pb.Entry) error {
	p := q.pending
	if p == nil || p.proposal != e.Index {
		return nil
	}
	if p.term != e.Term || p.receipt.Operation != *p.op {
		return ErrWithdrawn
	}
	if p.publish != nil {
		p.publish(p.receipt.Seq)
		p.publish = nil
	}
	return nil
}

func (q *queueState) stepDown() {
	if q.lost != nil {
		close(q.lost)
		q.lost, q.pending, q.unconfirmed = nil, nil, 0
	}
}

func (q *queueState) finish(reply Reply, err error) {
	p := q.pending
	q.pending = nil
	if err == nil {
		p.reply = reply
	}
	p.err = err
	p.fn = nil
	close(p.ready)
}

func (q *queueState) expire(now time.Time) {
	if p := q.pending; p != nil && p.proposal == 0 {
		if err := p.ctx.Err(); err != nil {
			q.finish(Reply{}, err)
		} else if !now.Before(p.deadline) {
			q.finish(Reply{}, context.DeadlineExceeded)
		}
	}
}

// Read starts a fresh safe ReadIndex before opening a SQLite snapshot.
func (n *Node) Read(ctx context.Context, term uint64, fn func(*store.Tx) ([]byte, error)) (*Request, error) {
	return n.admit(ctx, term, nil, fn, nil)
}

// Write runs fn only after a fresh read barrier, so even retry receipts,
// refusals and conflicts come from current state. The owner keeps driving
// Tick and Step while the caller waits for the committed result.
func (n *Node) Write(ctx context.Context, term uint64, op store.Operation, fn func(*store.Tx) ([]byte, error)) (*Request, error) {
	return n.admit(ctx, term, &op, fn, nil)
}

func (n *Node) admit(ctx context.Context, term uint64, op *store.Operation, fn func(*store.Tx) ([]byte, error), publish func(uint64)) (*Request, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q := n.queue
	if q == nil || fn == nil || term == 0 || term != n.LeaderTerm() || n.log.last != n.log.hard.Commit {
		return nil, ErrUnavailable
	}
	now := n.cfg.Clock.Now()
	q.expire(now)
	// Raft retains cancelled ReadIndex contexts until a quorum responds
	// or the term ends. Bound those too if only empty heartbeats get back.
	const maxUnconfirmed = 64
	if q.pending != nil || q.unconfirmed >= maxUnconfirmed {
		return nil, ErrUnavailable
	}
	if q.lost == nil {
		q.lost = make(chan struct{})
	}
	p := &Request{
		ctx: ctx, stopped: n.progress.done, lost: q.lost, ready: make(chan struct{}),
		term: term, token: n.nextContext(), deadline: now.Add(n.cfg.CommitTimeout), op: op, fn: fn, publish: publish,
	}
	q.pending = p
	q.unconfirmed++
	if err := n.run(func() error {
		n.raw.ReadIndex(p.token)
		return nil
	}); err != nil {
		return nil, err
	}
	return p, nil
}

// Called after persistence, local apply and Advance. A proposal admitted
// here generates another Ready in the same owner turn. No owner lock or
// SQLite transaction spans the quorum wait.
func (n *Node) advanceRequest(states []raft.ReadState) {
	q := n.queue
	q.unconfirmed = max(0, q.unconfirmed-len(states))
	q.expire(n.cfg.Clock.Now())
	p := q.pending
	if p == nil {
		return
	}
	if n.LeaderTerm() != p.term {
		q.stepDown()
		return
	}
	if p.proposal != 0 {
		if n.applied >= p.proposal {
			q.finish(Reply{Value: p.receipt.Outcome, Seq: p.receipt.Seq}, nil)
		}
		return
	}
	for _, state := range states {
		if bytes.Equal(state.RequestCtx, p.token) {
			p.readIndex = state.Index
		}
	}
	if p.readIndex == 0 || n.applied < p.readIndex {
		return
	}
	if p.op == nil {
		var value []byte
		err := q.Read(func(tx *store.Tx) error {
			var err error
			value, err = p.fn(tx)
			return err
		})
		q.expire(n.cfg.Clock.Now())
		if q.pending != nil && !n.progress.stopped() {
			q.finish(Reply{Value: value, Seq: q.Seq()}, err)
		}
		return
	}
	batch, existing, err := q.Prepare(*p.op, p.fn)
	// Bound every queue proposal to one frame, including change rows and
	// receipts. Prepare has released both the queue and SQLite writer locks.
	if err == nil && len(batch) > maxAppendFrame-appendHeaderBytes {
		var digest [sha256.Size]byte
		digest, err = q.decisions.Put(p.ctx, batch)
		batch = digest[:]
	}
	q.expire(n.cfg.Clock.Now())
	if q.pending == nil || n.progress.stopped() {
		return
	}
	if err != nil {
		q.finish(Reply{}, err)
		return
	}
	if existing != nil {
		q.finish(Reply{Value: existing.Outcome, Seq: existing.Seq, Replayed: true}, nil)
		return
	}
	if err := n.order(p.term, batch); err != nil {
		q.finish(Reply{}, err)
		return
	}
	p.proposal = n.log.last + 1
}
