package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Leader is the private queue image for one elected term. The driver owns
// the databases and outlives this image. Never expose the inner Queue as a
// standalone authority or reuse it after a leadership change.
type Leader struct {
	q             *Queue
	driver        *shared.Driver
	term          uint64
	applied       uint64        // queue sequence of the memory image, guarded by q.mu
	changed       chan struct{} // closed on publication, guarded by q.mu
	lost, stopped <-chan struct{}
	scheduler     store.Operation // internal receipt stream, guarded by q.planMu
	replanPending bool            // guarded by q.mu
}

// queueAuthority includes the file store callbacks and cold index reads
// wired directly by the node, in addition to the API and scheduler.
type queueAuthority interface {
	contract.Queue
	FileReused(context.Context, contract.FileRef) (bool, error)
	RecordStoreRefusal(machine, stage, remedy string, bytes uint64) error
	IndexedFile(sha string) (contract.FileRef, bool, error)
	OldestFiles() ([]contract.FileRef, error)
}

var _ queueAuthority = (*Queue)(nil)

var errIncompleteLeader = errors.New("core: replicated queue does not implement every authority operation")

// OpenLeader rebuilds from a local SQLite snapshot without blocking the
// Raft owner. A fresh quorum barrier must confirm the same term and version.
func OpenLeader(ctx context.Context, cfg Config, d *shared.Driver) (*Leader, error) {
	term := d.LeaderTerm()
	if term == 0 {
		return nil, shared.ErrUnavailable
	}
	if _, complete := any((*Leader)(nil)).(queueAuthority); !complete {
		return nil, errIncompleteLeader
	}
	return loadLeader(ctx, cfg, d, term)
}

func loadLeader(ctx context.Context, cfg Config, d *shared.Driver, term uint64) (*Leader, error) {
	q, err := newQueue(cfg)
	if err != nil {
		return nil, err
	}
	l := &Leader{q: q, driver: d, term: term, scheduler: store.Operation{ID: schedulerID, Session: newID()}}
	if err := d.LocalSnapshot(func(tx *store.Tx) error {
		seq, err := tx.Sequence()
		if err != nil {
			return err
		}
		l.applied = seq
		if err := q.load(tx); err != nil {
			return err
		}
		return q.loadCheckins(tx)
	}); err != nil {
		return nil, err
	}
	barrier, err := l.read(ctx, func(*store.Tx) ([]byte, error) { return nil, nil })
	if err != nil {
		return nil, err
	}
	l.lost, l.stopped = barrier.Lost, barrier.Stopped
	q.openedAt = q.clock.Now()
	return l, nil
}

func (l *Leader) checkImage(tx *store.Tx) error {
	seq, err := tx.Sequence()
	if err != nil {
		return err
	}
	if seq != l.applied {
		return shared.ErrUnavailable
	}
	return nil
}

// currentView matches published memory with a quorum-backed snapshot.
// project takes ownership of q.mu and releases it before any bulk work.
func currentView[T any](ctx context.Context, l *Leader, project func(queueView) (T, error)) (T, error) {
	var out T
	err := l.driver.CurrentSnapshot(ctx, l.term, func(tx *store.Tx) error {
		l.q.mu.Lock()
		if err := l.checkImage(tx); err != nil {
			l.q.mu.Unlock()
			return err
		}
		var err error
		out, err = project(boundView(l.q, tx))
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

func (l *Leader) View(ctx context.Context) (contract.View, error) {
	return currentView(ctx, l, func(q queueView) (contract.View, error) {
		return q.view(q.clock.Now(), l.applied)
	})
}

func (l *Leader) CapacityHistory(from, through time.Time) ([]contract.CapacityMiss, error) {
	return currentView(context.Background(), l, func(q queueView) ([]contract.CapacityMiss, error) {
		q.mu.Unlock()
		return q.capacityHistory(from, through)
	})
}

// A caller waiting behind publication must leave q.mu free for the owner,
// including after cancellation.
func (l *Leader) read(ctx context.Context, fn func(*store.Tx) ([]byte, error)) (shared.Reply, error) {
	return l.driver.Read(ctx, l.term, func(tx *store.Tx) ([]byte, error) {
		l.q.mu.Lock()
		defer l.q.mu.Unlock()
		if err := l.checkImage(tx); err != nil {
			return nil, err
		}
		return fn(tx)
	})
}

func (l *Leader) write(ctx context.Context, priority shared.Priority, op store.Operation, decide func(decision) ([]byte, error)) (shared.Reply, error) {
	return l.commit(ctx, priority, op, decide, nil)
}

// commit publishes volatile inputs alongside the installed rows, even
// when the caller cancelled after proposal or only a receipt changed.
func (l *Leader) commit(ctx context.Context, priority shared.Priority, op store.Operation, decide func(decision) ([]byte, error), publish func()) (shared.Reply, error) {
	// Reserve internal receipts even before the first operation in a stream.
	if op.Round == 0 && (strings.HasPrefix(op.ID, checkinPrefix) || strings.HasPrefix(op.ID, completePrefix) || op.ID == schedulerID || op.ID == fileCallbackID) {
		return shared.Reply{}, fieldErr(contract.CodeRequestInvalid, "operation_id", "reserved for internal queue operations")
	}
	var pending *txn
	return l.driver.Write(ctx, l.term, priority, op, func(tx *store.Tx) ([]byte, error) {
		l.q.mu.Lock()
		defer l.q.mu.Unlock()
		if err := l.checkImage(tx); err != nil {
			return nil, err
		}
		change := func(fn func(*txn) error) error {
			staged, err := l.q.stage(func(w *txn) error {
				w.preparing = tx
				return fn(w)
			})
			if err != nil || staged == nil {
				return err
			}
			staged.preparing = nil
			pending = staged
			return staged.persist(tx)
		}
		return decide(decision{boundView(l.q, tx), change})
	}, func(seq uint64) {
		l.q.mu.Lock()
		defer l.q.mu.Unlock()
		if pending != nil {
			pending.install()
		}
		if publish != nil {
			publish()
		}
		l.publishSequence(seq)
	})
}

func boundView(q *Queue, tx *store.Tx) queueView {
	return queueView{q, func(fn func(*store.Tx) error) error { return fn(tx) }}
}

// Hash the same wire request the owner will execute, including the method.
// Decode into fresh storage so cancellation can return the caller's buffers.
func ownRequest[T any](ctx context.Context, method string, request T) (store.Operation, T, error) {
	var owned T
	data, err := json.Marshal(request)
	if err != nil {
		return store.Operation{}, owned, err
	}
	id, _ := ctx.Value(operationIDKey{}).(string)
	op := store.Operation{ID: id, Digest: sha256.Sum256(append([]byte(method+"/"), data...))}
	err = json.Unmarshal(data, &owned)
	return op, owned, err
}

type operationIDKey struct{}

// WithOperationID binds a replicated mutation to its caller's stable retry ID.
func WithOperationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, operationIDKey{}, id)
}

func (l *Leader) Setting(ctx context.Context, key string) ([]byte, error) {
	reply, err := l.read(ctx, func(tx *store.Tx) ([]byte, error) { return readSetting(tx, key) })
	return reply.Value, err
}

func (l *Leader) SetSetting(ctx context.Context, key string, value []byte) error {
	// The caller may reuse its buffer once cancellation wakes it.
	value = bytes.Clone(value)
	change, err := settingChange(key, value)
	if err != nil {
		return err
	}
	id, _ := ctx.Value(operationIDKey{}).(string)
	h := sha256.New()
	fmt.Fprintf(h, "setting/%d/%s", len(key), key)
	h.Write(value)
	op := store.Operation{ID: id}
	copy(op.Digest[:], h.Sum(nil))
	_, err = l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		return nil, d.change(change)
	})
	return err
}
