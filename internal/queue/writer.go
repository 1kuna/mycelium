package queue

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/internal/planner"
)

type Clock = planner.Clock

var (
	ErrClosed      = errors.New("queue writer closed")
	ErrApplyPanic  = errors.New("queue write callback panicked")
	ErrCommit      = errors.New("queue group commit failed")
	ErrReadMutated = errors.New("published queue record was modified")
)

type Codec[T any] struct {
	Clone       func(*T) *T
	Encode      func(Key, *T, *T) ([]Statement, error)
	Index       func(*T) JobIndex
	Retain      func(Key, *T) bool                // Durable rows omitted from the live view.
	Finish      func(*Tx[T], iter.Seq[Key]) error // Edits derived from the final group.
	Restore     func(*Tx[T], Key, *T)             // Rebuild timers from a durable row.
	Fingerprint func(*T) [32]byte                 // Enables the published-row check in tests.
}

type Config[T any] struct {
	Store   *Store
	Clock   Clock
	Codec   Codec[T]
	Initial map[Key]*T
	Project Project[T]
}

type request[T any] struct {
	ctx   context.Context
	apply func(*Tx[T]) error
	done  chan error
}

type Queue[T any] struct {
	store    *Store
	clock    Clock
	codec    Codec[T]
	view     atomic.Pointer[View[T]]
	checksum map[Key][32]byte

	inboxMu sync.Mutex
	inbox   []request[T]
	closing bool
	wake    chan struct{}
	done    chan struct{}

	deadlines deadlines[T]
	planner   *planning[T]
}

func New[T any](config Config[T]) *Queue[T] {
	q := &Queue[T]{
		store: config.Store, clock: config.Clock, codec: config.Codec,
		wake: make(chan struct{}, 1), done: make(chan struct{}),
		deadlines: deadlines[T]{pending: make(map[TimerKey]*deadline[T])},
	}
	initial := make(map[Key]*T, len(config.Initial))
	for key, value := range config.Initial {
		if value != nil && (q.codec.Retain == nil || q.codec.Retain(key, value)) {
			initial[key] = q.codec.Clone(value)
		}
	}
	view := emptyView[T]().next(initial, q.codec.Index, nil, false)
	if q.codec.Fingerprint != nil {
		q.checksum = make(map[Key][32]byte)
		q.updateChecksums(initial)
	}
	q.view.Store(view)
	if q.codec.Restore != nil {
		tx := &Tx[T]{queue: q, view: view, now: q.clock.Now(), edits: newEdits[T]()}
		for key, value := range initial {
			q.codec.Restore(tx, key, value)
		}
		for _, timer := range tx.timers {
			q.deadlines.set(timer)
		}
	}
	if config.Project != nil {
		q.planner = q.startPlanner(config.Project)
	}
	go q.runWriter()
	return q
}

func (q *Queue[T]) View() *View[T] { return q.view.Load() }

func (q *Queue[T]) Write(ctx context.Context, apply func(*Tx[T]) error) error {
	request := request[T]{ctx: ctx, apply: apply, done: make(chan error, 1)}
	if err := q.enqueue(request); err != nil {
		return err
	}
	return <-request.done
}

func (q *Queue[T]) enqueue(request request[T]) error {
	if err := request.ctx.Err(); err != nil {
		return err
	}
	q.inboxMu.Lock()
	if q.closing {
		q.inboxMu.Unlock()
		return ErrClosed
	}
	q.inbox = append(q.inbox, request)
	q.inboxMu.Unlock()
	signal(q.wake)
	return nil
}

func (q *Queue[T]) Tick(ctx context.Context) error {
	return q.Write(ctx, func(*Tx[T]) error { return nil })
}

func (q *Queue[T]) Close() {
	q.inboxMu.Lock()
	q.closing = true
	q.inboxMu.Unlock()
	signal(q.wake)
	<-q.done
	if q.planner != nil {
		q.planner.stop()
		<-q.planner.done
	}
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func (q *Queue[T]) takeInbox() ([]request[T], bool) {
	q.inboxMu.Lock()
	defer q.inboxMu.Unlock()
	requests := q.inbox
	q.inbox = nil
	return requests, q.closing
}

func (q *Queue[T]) runWriter() {
	defer close(q.done)
	var due, failed bool
	for {
		requests, closing := q.takeInbox()
		if len(requests) > 0 || due {
			failed = q.writeGroup(requests) != nil
			due = false
		}
		if closing {
			return
		}
		var timer *time.Timer
		var elapsed <-chan time.Time
		// A failed commit leaves the deadlines pending. The next request or
		// explicit Tick can retry it without an idle retry loop on disk error.
		if at := q.deadlines.next(); !at.IsZero() && !failed {
			timer = time.NewTimer(at.Sub(q.clock.Now()))
			elapsed = timer.C
		}
		select {
		case <-q.wake:
		case <-elapsed:
			due = true
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (q *Queue[T]) writeGroup(requests []request[T]) (result error) {
	now, view := q.clock.Now(), q.View()
	group := newEdits[T]()
	due := q.deadlines.take(now)
	accepted := make([]request[T], 0, len(requests))
	defer func() {
		if result != nil {
			for _, item := range due {
				q.deadlines.set(item)
			}
		}
		for _, request := range accepted {
			request.done <- result
		}
	}()
	for _, item := range due {
		if _, superseded := group.timers[item.key]; superseded {
			continue
		}
		if err := q.apply(view, &group, now, item.apply); err != nil {
			for _, request := range requests {
				request.done <- fmt.Errorf("%w: %w", ErrCommit, err)
			}
			return fmt.Errorf("%w: %w", ErrCommit, err)
		}
	}
	for _, request := range requests {
		if err := request.ctx.Err(); err != nil {
			request.done <- err
		} else if err := q.apply(view, &group, now, request.apply); err != nil {
			request.done <- err
		} else {
			accepted = append(accepted, request)
		}
	}

	if len(group.rows) != 0 && q.codec.Finish != nil {
		if err := q.apply(view, &group, now, func(tx *Tx[T]) error {
			return q.codec.Finish(tx, maps.Keys(group.rows))
		}); err != nil {
			return fmt.Errorf("%w: %w", ErrCommit, err)
		}
	}
	if err := q.verifyPublished(view); err != nil {
		return err
	}
	writes, err := q.encode(view, group.rows)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrCommit, err)
	}
	var next *View[T]
	published := group.rows
	if q.codec.Retain != nil {
		published = maps.Clone(group.rows)
		for key, value := range group.rows {
			if value != nil && !q.codec.Retain(key, value) {
				published[key] = nil
			}
		}
	}
	if len(group.rows) != 0 || len(group.planChanges) != 0 || group.planChangeAll {
		next = view.next(published, q.codec.Index, group.planChanges, group.planChangeAll)
	}
	if len(writes) > 0 || len(accepted) > 0 {
		if err := q.store.Commit(context.Background(), writes); err != nil {
			return fmt.Errorf("%w: %w", ErrCommit, err)
		}
	}
	for _, timer := range group.timers {
		q.deadlines.set(timer)
	}
	if next != nil {
		q.updateChecksums(published)
		q.view.Store(next)
		close(view.changed)
	}
	if q.planner != nil && (len(group.planChanges) != 0 || group.planChangeAll || q.planner.expired(now)) {
		signal(q.planner.wake)
	}
	return nil
}

func (q *Queue[T]) apply(view *View[T], group *edits[T], now time.Time, apply func(*Tx[T]) error) (err error) {
	defer func() {
		if recover() != nil {
			err = ErrApplyPanic
		}
	}()
	tx := &Tx[T]{queue: q, view: view, group: group, edits: newEdits[T](), now: now}
	if err := apply(tx); err != nil {
		return err
	}
	tx.accept()
	return nil
}

func (q *Queue[T]) encode(view *View[T], rows map[Key]*T) ([]Statement, error) {
	var batch []Statement
	for key, value := range rows {
		before, _ := view.Get(key)
		part, err := q.codec.Encode(key, before, value)
		if err != nil {
			return nil, err
		}
		batch = append(batch, part...)
	}
	return batch, nil
}

func (q *Queue[T]) verifyPublished(view *View[T]) error {
	for key, want := range q.checksum {
		value, _ := view.Get(key)
		if q.codec.Fingerprint(value) != want {
			return ErrReadMutated
		}
	}
	return nil
}

func (q *Queue[T]) updateChecksums(rows map[Key]*T) {
	if q.checksum == nil {
		return
	}
	for key, value := range rows {
		if value == nil {
			delete(q.checksum, key)
		} else {
			q.checksum[key] = q.codec.Fingerprint(value)
		}
	}
}
