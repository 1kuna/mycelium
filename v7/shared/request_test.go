package shared

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"
	"time"

	"mycelium/v7/files"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

func neverExecute(*store.Tx) ([]byte, error) {
	panic("executed a fenced or duplicate request")
}

func (m *network) untilProposed(r *Request) {
	m.t.Helper()
	for r.proposal == 0 {
		if len(m.queue) == 0 {
			m.t.Fatal("did not reach proposal admission")
		}
		p := m.queue[0]
		m.queue = m.queue[1:]
		if err := m.deliver(p); err != nil {
			m.t.Fatal(err)
		}
	}
	pending(m.t, r)
}

func pending(t *testing.T, r *Request) {
	t.Helper()
	select {
	case <-r.ready:
		t.Fatalf("premature reply: %+v, %v", r.reply, r.err)
	default:
	}
}

func TestLargeDecisionReplay(t *testing.T) {
	m := queueCluster(t)
	leader := m.campaign()
	op := store.Operation{ID: "large"}
	value := bytes.Repeat([]byte("x"), 1<<20)
	r, err := leader.Write(t.Context(), leader.LeaderTerm(), op, func(tx *store.Tx) ([]byte, error) {
		return value, tx.Put(store.Settings, op.ID, true)
	})
	if err != nil {
		t.Fatal(err)
	}
	m.untilProposed(r)
	entries, err := leader.log.Entries(r.proposal, r.proposal+1, maxAppendFrame)
	if err != nil || len(entries) != 1 || len(entries[0].Data) != sha256.Size {
		t.Fatalf("large receipt was not ordered by digest: %v", err)
	}
	// One voter loses access between append and apply. It must stop at
	// the previous sequence, then replay the committed digest on restart.
	follower := m.peers[2].node
	follower.queue.decisions, err = files.OpenDecisions(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	for len(m.queue) > 0 && err == nil {
		p := m.queue[0]
		m.queue = m.queue[1:]
		err = m.deliver(p)
	}
	if !errors.Is(err, os.ErrNotExist) || !follower.progress.stopped() ||
		follower.log.hard.Commit != r.proposal || follower.applied != r.proposal-1 || follower.queue.Seq() != 1 {
		t.Fatalf("missing decision advanced follower or failed to withdraw: %v", err)
	}
	m.drain()
	if got, err := r.Wait(); err != nil || !bytes.Equal(got.Value, value) {
		t.Fatalf("healthy majority lost receipt: %v", err)
	}
	m.stop(2)
	m.start(2)
	for _, peer := range m.peers[1:] {
		n := peer.node
		_, receipt, err := n.queue.Prepare(op, neverExecute)
		if err != nil || n.applied != r.proposal || receipt == nil || receipt.Seq != 2 ||
			!bytes.Equal(receipt.Outcome, value) {
			t.Fatalf("member %d lost the committed decision: %v", peer.id.Member, err)
		}
	}
}

func TestDecisionStorageFailure(t *testing.T) {
	m := queueCluster(t)
	leader := m.campaign()
	last := leader.log.last
	full, err := files.OpenDecisions(t.TempDir(), ^uint64(0))
	if err != nil {
		t.Fatal(err)
	}
	leader.queue.decisions = full
	r, err := leader.Write(t.Context(), leader.LeaderTerm(), store.Operation{ID: "large"}, func(tx *store.Tx) ([]byte, error) {
		return make([]byte, maxAppendFrame), tx.Put(store.Settings, "failed", true)
	})
	if err != nil {
		t.Fatal(err)
	}
	m.drain()
	if _, err := r.Wait(); err == nil || leader.log.last != last || leader.queue.Seq() != 1 {
		t.Fatalf("ordered decision despite storage failure: %v", err)
	}
	// A small control transaction can still commit without shared storage.
	r, err = leader.Write(t.Context(), leader.LeaderTerm(), store.Operation{ID: "control"}, queueJob)
	if err != nil {
		t.Fatal(err)
	}
	m.drain()
	if reply, err := r.Wait(); err != nil || reply.Seq != 2 {
		t.Fatalf("storage failure blocked control: %v", err)
	}
}

func TestLeaderDecisionAndRetry(t *testing.T) {
	m := queueCluster(t)
	ctx := t.Context()
	leader := m.peers[1].node
	if err := leader.Campaign(); err != nil {
		t.Fatal(err)
	}
	op := store.Operation{ID: "once", Digest: sha256.Sum256([]byte("request"))}
	for _, r := range m.peers[1:] {
		if _, err := r.node.Read(ctx, 2, neverExecute); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("read before leadership barrier: %v", err)
		}
	}
	m.drain()
	term := leader.LeaderTerm()
	for _, r := range m.peers[2:] {
		if _, err := r.node.Write(ctx, term, op, neverExecute); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("nonleader accepted a write: %v", err)
		}
	}
	if err := leader.Propose(term, []byte("bypass")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("raw proposal bypassed queue admission: %v", err)
	}
	calls := 0
	r, err := leader.Write(ctx, term, op, func(tx *store.Tx) ([]byte, error) {
		calls++
		return []byte("ok"), tx.Put(store.Settings, "once", true)
	})
	if err != nil || calls != 0 {
		t.Fatalf("ran before a quorum: %v calls=%d", err, calls)
	}
	m.untilProposed(r)
	if calls != 1 || leader.queue.Seq() != 1 {
		t.Fatal("proposal escaped rollback")
	}
	if _, err := leader.Write(ctx, term, op, neverExecute); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("concurrent writer admitted: %v", err)
	}
	leader.queue.Subscribe(func(store.Commit) { pending(t, r) })
	m.drain()
	if result, err := r.Wait(); err != nil || result.Seq != 2 || string(result.Value) != "ok" || result.Replayed {
		t.Fatalf("first write: %+v %v", result, err)
	}
	conflict := op
	conflict.Digest[0] ^= 1
	r, err = leader.Write(ctx, term, conflict, neverExecute)
	if err != nil {
		t.Fatal(err)
	}
	pending(t, r)
	m.drain()
	if _, err := r.Wait(); !errors.Is(err, store.ErrOperationConflict) || leader.queue.Seq() != 2 {
		t.Fatalf("conflicting retry: %v", err)
	}
}

func TestCancelledProposalKeepsItsPlace(t *testing.T) {
	m := queueCluster(t)
	n := m.campaign()
	op := store.Operation{ID: "cancelled"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r, err := n.Write(ctx, n.LeaderTerm(), op, func(*store.Tx) ([]byte, error) { return []byte("receipt only"), nil })
	if err != nil {
		t.Fatal(err)
	}
	m.untilProposed(r)
	cancel()
	if _, err := r.Wait(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// The uncommitted log alone would reject another writer. Run expiry
	// and check ownership directly before delivering any append replies.
	if err := n.Tick(); err != nil {
		t.Fatal(err)
	}
	if n.queue.pending != r {
		t.Fatal("cancellation released the pending proposal before commit")
	}
	pending(t, r)
	if _, err := n.Write(t.Context(), n.LeaderTerm(), op, neverExecute); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("discarded an unresolved proposal: %v", err)
	}
	m.drain()
	if n.queue.pending != nil || r.receipt.Operation != op {
		t.Fatal("commit did not settle the cancelled proposal")
	}
	retry, err := n.Write(t.Context(), n.LeaderTerm(), op, neverExecute)
	if err != nil {
		t.Fatal(err)
	}
	pending(t, retry)
	m.drain()
	if result, err := retry.Wait(); err != nil || !result.Replayed || result.Seq != 2 || string(result.Value) != "receipt only" {
		t.Fatalf("lost reply: %+v %v", result, err)
	}
}

// Keep exactly one voter's reply to the outstanding read barrier.
func (m *network) holdReadAck() packet {
	m.t.Helper()
	for _, request := range m.queue {
		if request.kind == pb.MsgHeartbeat && request.to == 2 {
			m.queue = nil
			if err := m.deliver(request); err != nil {
				m.t.Fatal(err)
			}
			for _, p := range m.queue {
				if p.kind == pb.MsgHeartbeatResp {
					m.queue = nil
					return p
				}
			}
		}
	}
	m.t.Fatal("missing read heartbeat response")
	return packet{}
}

func TestReadIndexWaitsForLocalApply(t *testing.T) {
	m := queueCluster(t)
	n := m.campaign()
	calls := 0
	r, err := n.Read(t.Context(), n.LeaderTerm(), func(*store.Tx) ([]byte, error) {
		calls++
		return []byte("current"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Hold the local apply watermark one entry behind the real quorum
	// response. Draining the network leaves no second ReadState to retry.
	committed := n.log.hard.Commit
	n.applied = committed - 1
	m.drain()
	if r.readIndex != committed || calls != 0 {
		t.Fatalf("read index %d, applied %d, callback calls %d", r.readIndex, n.applied, calls)
	}
	pending(t, r)
	n.applied = committed
	n.advanceRequest(nil)
	if calls != 1 || n.queue.pending != nil {
		t.Fatal("catching up did not complete the waiting read exactly once")
	}
	if result, err := r.Wait(); err != nil || string(result.Value) != "current" {
		t.Fatalf("read after apply: %+v %v", result, err)
	}
}

func TestReadIndexFreshness(t *testing.T) {
	m := queueCluster(t)
	n := m.campaign()
	first, err := n.Read(t.Context(), n.LeaderTerm(), neverExecute)
	if err != nil {
		t.Fatal(err)
	}
	stale := m.holdReadAck()
	m.clock.Advance(n.cfg.CommitTimeout)
	if err := n.Tick(); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Wait(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired read: %v", err)
	}
	m.queue = nil
	read := func(tx *store.Tx) ([]byte, error) {
		var value bool
		if _, err := tx.Get(store.Settings, "first", &value); err != nil || !value {
			return nil, errors.New("missing seed row")
		}
		return []byte("current"), nil
	}
	for _, stage := range []string{"retry", "restart"} {
		if stage == "restart" {
			for id := uint64(1); id <= 5; id++ {
				m.stop(id)
			}
			for id := uint64(1); id <= 5; id++ {
				m.start(id)
			}
			m.advance(1)
			n = m.campaign()
		}
		r, err := n.Read(t.Context(), n.LeaderTerm(), read)
		if err != nil || bytes.Equal(first.token, r.token) {
			t.Fatalf("%s did not get a fresh challenge: %v", stage, err)
		}
		fresh := m.holdReadAck()
		// Inject directly even if the old transport has since closed.
		if err := n.Step(stale.link.from, stale.data); err != nil {
			t.Fatal(err)
		}
		pending(t, r)
		if err := m.deliver(fresh); err != nil {
			t.Fatal(err)
		}
		if result, err := r.Wait(); err != nil || string(result.Value) != "current" || result.Seq != 1 {
			t.Fatalf("%s read: %+v %v", stage, result, err)
		}
	}
}

func TestMinorityCannotServeReceipt(t *testing.T) {
	m := queueCluster(t)
	n := m.campaign()
	op := store.Operation{ID: "held"}
	first, err := n.Write(t.Context(), n.LeaderTerm(), op, func(*store.Tx) ([]byte, error) { return []byte("action"), nil })
	if err != nil {
		t.Fatal(err)
	}
	m.drain()
	select {
	case <-first.ready:
	default:
		t.Fatal("missed buffered reply")
	}
	read, err := n.Read(t.Context(), n.LeaderTerm(), func(*store.Tx) ([]byte, error) {
		return []byte("confirmed"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	m.drain()
	m.drop = func(p packet) bool {
		return (p.link.from == 2 || p.link.from == 3) != (p.to == 2 || p.to == 3)
	}
	retry, err := n.Write(t.Context(), n.LeaderTerm(), op, neverExecute)
	if err != nil {
		t.Fatal(err)
	}
	m.drain()
	pending(t, retry)
	m.advance(30)
	if got, err := read.Wait(); err != nil || string(got.Value) != "confirmed" || got.Seq != 2 {
		t.Fatalf("lost confirmed read: %+v %v", got, err)
	}
	for _, r := range []*Request{first, retry} {
		if _, err := r.Wait(); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("lost term served a reply: %v", err)
		}
	}
}

func TestBlockedPreparationFencesCaller(t *testing.T) {
	m := queueCluster(t)
	n := m.campaign()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	r, err := n.Write(ctx, n.LeaderTerm(), store.Operation{ID: "blocked"}, func(tx *store.Tx) ([]byte, error) {
		close(entered)
		<-release
		return []byte("late"), tx.Put(store.Settings, "late", true)
	})
	if err != nil {
		t.Fatal(err)
	}
	ack := m.holdReadAck()
	done := make(chan error, 1)
	go func() { done <- m.deliver(ack) }()
	defer func() {
		close(release)
		if err := <-done; !errors.Is(err, ErrWithdrawn) {
			t.Fatalf("blocked owner resumed: %v", err)
		}
		if n.queue.Seq() != 1 || n.log.last != n.log.hard.Commit {
			t.Fatal("withdrawn writer proposed a late decision")
		}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("never reached preparation")
	}
	m.clock.Advance(n.cfg.LocalTimeout)
	if _, err := r.Wait(); !errors.Is(err, ErrWithdrawn) {
		t.Fatalf("caller waited for the blocked owner: %v", err)
	}
	next := m.successor()
	newRequest, err := next.Write(ctx, next.LeaderTerm(), store.Operation{ID: "healthy"}, func(*store.Tx) ([]byte, error) {
		return []byte("healthy"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	m.drain()
	if result, err := newRequest.Wait(); err != nil || string(result.Value) != "healthy" {
		t.Fatalf("new decision before unblocking: %+v %v", result, err)
	}
}

func TestMismatchedAppliedReceiptWithdraws(t *testing.T) {
	m := queueCluster(t)
	n := m.campaign()
	r, err := n.Write(t.Context(), n.LeaderTerm(), store.Operation{ID: "op"}, func(*store.Tx) ([]byte, error) {
		return []byte("action"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	m.untilProposed(r)
	r.publish = func(uint64) { t.Fatal("published a mismatched receipt") }
	apply := n.cfg.Apply
	n.cfg.Apply = func(e pb.Entry) error {
		if err := apply(e); err != nil {
			return err
		}
		r.receipt.Digest[0] ^= 1
		return nil
	}
	for len(m.queue) > 0 && err == nil {
		p := m.queue[0]
		m.queue = m.queue[1:]
		err = m.deliver(p)
	}
	if !errors.Is(err, ErrWithdrawn) || n.queue.Seq() != 2 {
		t.Fatalf("mismatched apply: %v", err)
	}
	if reply, err := r.Wait(); !errors.Is(err, ErrWithdrawn) || reply.Value != nil {
		t.Fatalf("mismatched result escaped: %+v %v", reply, err)
	}
}
