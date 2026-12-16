package core

import (
	"context"
	"math"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
)

// viewBuild admits one full view build at a time, before any paged pin, so
// many status and admission callers can never hold every read slot.
var viewBuild = make(chan struct{}, 1)

func (m *Member) View(ctx context.Context) (out contract.View, err error) {
	select {
	case viewBuild <- struct{}{}:
		defer func() { <-viewBuild }()
	case <-ctx.Done():
		return out, ctx.Err()
	}
	err = m.bulkRead(ctx, func(v *paged.View) error {
		q, err := m.projection(v)
		if err != nil {
			return err
		}
		if err := m.exec.extensions.read(v, q.Queue); err != nil {
			return err
		}
		m.mu.Lock()
		contact := m.contact
		alert := m.activationAlert
		m.mu.Unlock()
		q.heardFrom(contact)
		q.mu.Lock()
		out, err = q.view(q.clock.Now(), v.Root().Sequence)
		if alert.Code != "" {
			out.Alerts = append(out.Alerts, alert)
		}
		return err
	})
	return out, err
}

func (m *Member) IdleRelease(engines []contract.IdleEngine) contract.IdleRelease {
	var out contract.IdleRelease
	var base paged.Root
	err := m.bulkRead(context.Background(), func(v *paged.View) error {
		q, err := m.projection(v)
		if err != nil {
			return err
		}
		base = v.Root()
		out = q.IdleRelease(engines)
		return nil
	})
	if err != nil || m.exec.data.Current() != base {
		return contract.IdleRelease{}
	}
	return out
}

func (m *Member) CapacityHistory(from, through time.Time) (out []contract.CapacityMiss, err error) {
	err = m.bulkRead(context.Background(), func(v *paged.View) error {
		var err error
		out, err = queueView{pin: v}.capacityHistory(from, through)
		return err
	})
	return out, err
}

func (m *Member) EventSequence() uint64 {
	root, err := m.Barrier(context.Background(), m.LeaderTerm())
	if err != nil {
		return 0
	}
	return root.Sequence
}

func (m *Member) Events(ctx context.Context, after uint64) (<-chan contract.Event, error) {
	term := m.LeaderTerm()
	if _, err := m.Barrier(ctx, term); err != nil {
		return nil, err
	}
	leadership, err := m.Leadership(term)
	if err != nil {
		return nil, err
	}
	cursor := paged.Key{Space: paged.Event}
	// Replay the whole cursor commit after an interrupted delivery.
	if after > 0 {
		cursor.Seq, cursor.Ordinal = after-1, math.MaxUint64
	}
	out := make(chan contract.Event)
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(leadership, cancel)
	go func() {
		defer close(out)
		defer cancel()
		defer stop()
		var seq uint64
		index := 0
		m.exec.data.Subscribe(ctx, cursor, func(ctx context.Context, v *paged.View, row paged.Record) (bool, error) {
			if v.Root().Term != term || m.LeaderTerm() != term {
				return false, shared.ErrUnavailable
			}
			var e contract.Event
			if err := readJSON(v, row.Key, &e); err != nil {
				return false, err
			}
			if seq != row.Seq {
				seq, index = row.Seq, 0
			}
			e.Index = index
			index++
			select {
			case out <- e:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		})
	}()
	return out, nil
}

func (m *Member) Wait(ctx context.Context, r contract.WaitRequest) (contract.WaitReply, error) {
	if err := validateWait(r); err != nil {
		return contract.WaitReply{}, err
	}
	term := m.LeaderTerm()
	var seq uint64
	var reply contract.WaitReply
	var moved bool
	read := func(v *paged.View) error {
		if term != v.Root().Term {
			return shared.ErrUnavailable
		}
		q, err := m.projection(v)
		if err != nil {
			return err
		}
		seq = v.Root().Sequence
		reply, moved, err = q.waitStates(r.IDs, r.After)
		return err
	}
	if err := m.bulkRead(ctx, read); err != nil || moved || r.Seconds <= 0 {
		return reply, err
	}
	ids, err := waitForJobs(ctx, m.clock, m.Events, seq, r, reply)
	if err != nil {
		return contract.WaitReply{}, err
	}
	r.IDs = ids
	err = m.bulkRead(ctx, read)
	return reply, err
}

// heardFrom counts a check-in from when it reached the queue, as loss
// deadlines do. A check-in still waiting for its decision means the queue
// is late, not that the machine is silent.
func (q *Queue) heardFrom(contact *Queue) {
	if contact == nil {
		return
	}
	contact.contactMu.Lock()
	defer contact.contactMu.Unlock()
	for id, c := range contact.contacts {
		if m := q.machines[id]; m != nil && c.arrived.After(m.lastSeen) {
			m.lastSeen = c.arrived
		}
	}
}
