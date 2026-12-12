package core

import (
	"context"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Capture the next wake under the same lock as the snapshot sequence.
// Publication never waits for readers, even when one stops draining Events.
func (l *Leader) nextChange() <-chan struct{} {
	if l.changed == nil {
		l.changed = make(chan struct{})
	}
	return l.changed
}

// The caller holds q.mu and has installed all changes for seq.
func (l *Leader) publishSequence(seq uint64) {
	l.applied = seq
	if l.changed != nil {
		close(l.changed)
		l.changed = nil
	}
}

// Wait resolves prefixes once. Recheck the full IDs against a fresh
// snapshot on each wake, even if retention already pruned the change.
func (l *Leader) Wait(ctx context.Context, r contract.WaitRequest) (contract.WaitReply, error) {
	if err := validateWait(r); err != nil {
		return contract.WaitReply{}, err
	}
	ids := r.IDs
	var timer <-chan time.Time
	for last := r.Seconds <= 0; ; {
		var changed <-chan struct{}
		reply, err := currentView(ctx, l, func(q queueView) (contract.WaitReply, error) {
			defer q.mu.Unlock()
			reply, moved, err := q.waitStates(ids, r.After)
			if err == nil && !moved && !last {
				changed = l.nextChange()
			}
			return reply, err
		})
		if err != nil || changed == nil {
			return reply, err
		}
		if timer == nil {
			ids = make([]string, len(reply.Jobs))
			for i, job := range reply.Jobs {
				ids[i] = job.ID
			}
			timer = l.q.clock.After(time.Duration(r.Seconds) * time.Second)
		}
		select {
		case <-changed:
		case <-timer:
			last = true
		case <-ctx.Done():
			return contract.WaitReply{}, ctx.Err()
		case <-l.lost:
			return contract.WaitReply{}, shared.ErrUnavailable
		case <-l.stopped:
			return contract.WaitReply{}, shared.ErrWithdrawn
		}
	}
}

// EventSequence is a starting cursor for Events. The interface has no
// error return. On failure start from zero so a retry skips no events.
// Events always confirms its own barrier, including for a zero cursor.
func (l *Leader) EventSequence() uint64 {
	reply, err := l.read(context.Background(), func(*store.Tx) ([]byte, error) { return nil, nil })
	if err != nil {
		return 0
	}
	return reply.Seq
}

type eventPage struct {
	events  []contract.Event
	after   uint64
	changed <-chan struct{}
}

// Read whole commits so a cursor never splits one sequence. Receipt-only
// decisions have no change rows. At the end of retained history, skip
// through the matched sequence and sleep on its publication signal.
func (l *Leader) eventPage(ctx context.Context, after uint64) (eventPage, error) {
	const limit = 16
	return currentView(ctx, l, func(q queueView) (eventPage, error) {
		through := l.applied
		page := eventPage{after: max(after, through), changed: l.nextChange()}
		q.mu.Unlock()
		if after >= through {
			return page, nil
		}
		err := q.read(func(tx *store.Tx) error {
			commits, err := tx.Changes(after, limit)
			if err != nil {
				return err
			}
			for _, c := range commits {
				batch := events(c)
				for i := range batch {
					batch[i].Index = i
				}
				page.events = append(page.events, batch...)
			}
			if len(commits) == limit && commits[limit-1].Seq < through {
				page.after = commits[limit-1].Seq
				page.changed = nil // more history to check before sleeping
			}
			return nil
		})
		return page, err
	})
}

// EventStreamError distinguishes a lost serving term from a caller
// cancelling its subscription. It never needs a new read on the old leader.
func (l *Leader) EventStreamError() error {
	select {
	case <-l.lost:
		return shared.ErrUnavailable
	case <-l.stopped:
		return shared.ErrWithdrawn
	default:
		return nil
	}
}

const eventRetry = 250 * time.Millisecond

// Events releases the SQLite snapshot before sending to the reader.
// A reconnect can follow delivery of only part of the cursor commit.
// Replay that whole commit with stable indexes. Within a subscription
// every completed page resumes strictly after its last whole commit.
func (l *Leader) Events(ctx context.Context, cursor uint64) (<-chan contract.Event, error) {
	if cursor > 0 {
		cursor--
	}
	page, err := l.eventPage(ctx, cursor)
	if err != nil {
		return nil, err
	}
	out := make(chan contract.Event)
	go func() {
		defer close(out)
		for {
			for _, event := range page.events {
				select {
				case out <- event:
				case <-ctx.Done():
					return
				case <-l.lost:
					return
				case <-l.stopped:
					return
				}
			}
			if page.changed != nil {
				select {
				case <-page.changed:
				case <-ctx.Done():
					return
				case <-l.lost:
					return
				case <-l.stopped:
					return
				}
			}
			// An expired ReadIndex or a snapshot racing publication can
			// fail without ending this term. Keep the completed cursor
			// until a fresh barrier and matching snapshot both succeed.
			for {
				next, err := l.eventPage(ctx, page.after)
				if err == nil {
					page = next
					break
				}
				select {
				case <-l.q.clock.After(eventRetry):
				case <-ctx.Done():
					return
				case <-l.lost:
					return
				case <-l.stopped:
					return
				}
			}
		}
	}()
	return out, nil
}
