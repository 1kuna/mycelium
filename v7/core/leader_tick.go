package core

import (
	"context"
	"errors"
	"time"

	"mycelium/v7/shared"
	"mycelium/v7/store"
)

const schedulerID = "scheduler"

// Each term image owns a fresh stream. A cancelled proposal may still
// commit, so consume its number even on error. The caller holds planMu.
func (l *Leader) nextSchedule() store.Operation {
	l.scheduler.Round++
	return l.scheduler
}

var errLearnAgain = errors.New("observations changed during learning")

// Tick commits expiry before planning against the resulting custody.
// Check-ins can commit between batches and throughout learning.
func (l *Leader) Tick(ctx context.Context) error {
	q := l.q
	q.planMu.Lock()
	defer q.planMu.Unlock()
	var lost []machineLoss
	_, err := l.commit(ctx, shared.Control, l.nextSchedule(), func(d decision) ([]byte, error) {
		var err error
		lost, err = d.stageTick()
		return nil, err
	}, func() { q.publishLosses(lost) })
	if err != nil {
		return err
	}
	logLosses(lost)
	if err := q.pruneWith(leaderPruner{l, ctx}); err != nil {
		return err
	}
	return l.plan(ctx)
}

// A refused reservation need not wait for the next tick. Start the pass
// from publication, even if the caller has already lost its reply. Never
// wait for the scheduler or for learning on the Raft owner.
func (l *Leader) requestReplan() {
	if l.replanPending {
		return
	}
	l.replanPending = true
	go l.replan()
}

// Consume the pending bit only after acquiring the scheduler. All
// refusals queued behind a stalled pass share the next snapshot.
func (l *Leader) replan() {
	l.q.planMu.Lock()
	defer l.q.planMu.Unlock()
	l.q.mu.Lock()
	l.replanPending = false
	l.q.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), busyPeriod)
	defer cancel()
	_ = l.plan(ctx) // the next tick retries if this term could not commit
}

// The caller holds planMu across learning and the scheduler proposal.
func (l *Leader) plan(ctx context.Context) error {
	q := l.q
	for {
		q.refreshEstimator()
		var publish func()
		_, err := l.commit(ctx, shared.Background, l.nextSchedule(), func(d decision) ([]byte, error) {
			if q.cfg.Learn != nil && q.estAt != len(q.obs) {
				return nil, errLearnAgain
			}
			var err error
			publish, err = d.stagePlan()
			return nil, err
		}, func() { publish() })
		if err != errLearnAgain {
			return err
		}
	}
}

// Pruning only touches durable history. Give each bounded batch its own
// turn behind control traffic and keep the queue mutex free for readers.
type leaderPruner struct {
	l   *Leader
	ctx context.Context
}

func (p leaderPruner) Read(fn func(*store.Tx) error) error {
	_, err := currentView(p.ctx, p.l, func(v queueView) (struct{}, error) {
		v.mu.Unlock()
		return struct{}{}, v.read(fn)
	})
	return err
}

var errNoPruning = errors.New("no expired rows")

func (p leaderPruner) Write(fn func(*store.Tx) error) (uint64, error) {
	l := p.l
	reply, err := l.driver.Write(p.ctx, l.term, shared.Background, l.nextSchedule(), func(tx *store.Tx) ([]byte, error) {
		l.q.mu.Lock()
		err := l.checkImage(tx)
		l.q.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if err := fn(tx); err != nil {
			return nil, err
		}
		if !tx.HasEffects() {
			return nil, errNoPruning
		}
		return nil, nil
	}, func(seq uint64) {
		l.q.mu.Lock()
		l.publishSequence(seq)
		l.q.mu.Unlock()
	})
	if err == errNoPruning {
		return 0, nil
	}
	return reply.Seq, err
}

func (p leaderPruner) Prune(before time.Time, limit int) (int64, error) {
	var n int64
	_, err := p.Write(func(tx *store.Tx) (err error) {
		n, err = tx.Prune(before, limit)
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}
