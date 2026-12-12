package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"

	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Leader is the private queue image for one elected term. The driver owns
// the databases and outlives this image. Never expose the inner Queue as a
// standalone authority or reuse it after a leadership change.
type Leader struct {
	q       *Queue
	driver  *shared.Driver
	term    uint64
	applied uint64 // queue sequence of the memory image, guarded by q.mu
}

// OpenLeader rebuilds from a local SQLite snapshot without blocking the
// Raft owner. A fresh quorum barrier must confirm the same term and version.
func OpenLeader(ctx context.Context, cfg Config, d *shared.Driver) (*Leader, error) {
	term := d.LeaderTerm()
	if term == 0 {
		return nil, shared.ErrUnavailable
	}
	q, err := newQueue(cfg)
	if err != nil {
		return nil, err
	}
	l := &Leader{q: q, driver: d, term: term}
	if err := d.LocalSnapshot(func(tx *store.Tx) error {
		seq, err := tx.Sequence()
		if err != nil {
			return err
		}
		l.applied = seq
		return q.load(tx)
	}); err != nil {
		return nil, err
	}
	if _, err := l.read(ctx, func(*store.Tx) ([]byte, error) { return nil, nil }); err != nil {
		return nil, err
	}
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

// Only owner callbacks acquire q.mu. A caller waiting behind publication
// must leave the mutex free for the owner, including after cancellation.
func (l *Leader) read(ctx context.Context, fn func(*store.Tx) ([]byte, error)) ([]byte, error) {
	reply, err := l.driver.Read(ctx, l.term, func(tx *store.Tx) ([]byte, error) {
		l.q.mu.Lock()
		defer l.q.mu.Unlock()
		if err := l.checkImage(tx); err != nil {
			return nil, err
		}
		return fn(tx)
	})
	return reply.Value, err
}

func (l *Leader) write(ctx context.Context, priority shared.Priority, op store.Operation, change func(*txn) error) error {
	var pending *txn
	_, err := l.driver.Write(ctx, l.term, priority, op, func(tx *store.Tx) ([]byte, error) {
		l.q.mu.Lock()
		defer l.q.mu.Unlock()
		if err := l.checkImage(tx); err != nil {
			return nil, err
		}
		w, err := l.q.stage(change)
		if err != nil || w == nil {
			return nil, err
		}
		pending = w
		return nil, w.persist(tx)
	}, func(seq uint64) {
		l.q.mu.Lock()
		defer l.q.mu.Unlock()
		if pending != nil {
			pending.install()
		}
		l.applied = seq
	})
	return err
}

type operationIDKey struct{}

// WithOperationID binds a replicated mutation to its caller's stable retry ID.
func WithOperationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, operationIDKey{}, id)
}

func (l *Leader) Setting(ctx context.Context, key string) ([]byte, error) {
	return l.read(ctx, func(tx *store.Tx) ([]byte, error) { return readSetting(tx, key) })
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
	return l.write(ctx, shared.Control, op, change)
}
