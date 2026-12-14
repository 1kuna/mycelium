package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

var _ contract.Queue = (*Member)(nil)

func (m *Member) IndexedFile(sha string) (contract.FileRef, bool, error) {
	var row store.File
	var found bool
	err := m.read(context.Background(), func(v *paged.View) error {
		var err error
		found, err = pagedRow(v, store.Files, sha, &row)
		return err
	})
	return row.FileRef, found, err
}

func (m *Member) OldestFiles() ([]contract.FileRef, error) {
	var files []store.File
	err := m.bulkRead(context.Background(), func(v *paged.View) error {
		return planRows(v, store.Files, func(pin *paged.View, n int64) error {
			var row store.File
			if err := readWorkerJSON(pin, store.Column(store.Files, n, "data"), &row); err != nil {
				return err
			}
			files = append(files, row)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(files, func(a, b store.File) int {
		if c := a.Seen.Compare(b.Seen); c != 0 {
			return c
		}
		return strings.Compare(a.SHA256, b.SHA256)
	})
	refs := make([]contract.FileRef, len(files))
	for i, f := range files {
		refs[i] = f.FileRef
	}
	return refs, nil
}

func (m *Member) RecordStoreRefusal(machine, stage, remedy string, bytes uint64) error {
	return m.request(context.Background(), command.Request{Op: command.RecordStoreRefusal, First: machine, Second: stage, Third: remedy, RefusedBytes: bytes}, nil, 0, true, nil)
}

// SweepTarget is checked again by the file owner while it serializes
// removals across terms. A late request cannot name a subsequent upload.
type SweepTarget struct {
	Ref                           contract.FileRef
	Generation, Revision, Ordinal uint64
}

func (m *Member) CheckRemoval(ctx context.Context, target SweepTarget) error {
	return m.read(ctx, func(v *paged.View) error {
		s, err := readSweep(v)
		if err != nil {
			return err
		}
		if s.Revision == 0 || s.Revision != target.Revision || s.Recorded+1 != target.Ordinal || s.Pending == condemnBatch {
			return command.ErrConflict
		}
		var item sweepItem
		if err := readJSON(v, maintenanceKey(sweepItems, target.Ordinal), &item); err != nil {
			return err
		}
		if item.File.FileRef != target.Ref || item.Generation != target.Generation {
			return command.ErrConflict
		}
		return nil
	})
}

// Resume the existing sweep before selecting any new names. An interrupted
// unlink is repeated against its still-fenced name, including after election.
func (m *Member) SweepFiles(ctx context.Context, before time.Time, remove func(context.Context, contract.FileRef) error) error {
	m.sweep.Lock()
	defer m.sweep.Unlock()
	term := m.LeaderTerm()
	var state sweepState
	if err := m.read(ctx, func(v *paged.View) error {
		var err error
		state, err = readSweep(v)
		return err
	}); err != nil {
		return err
	}
	if state.Revision == 0 {
		if err := m.orderEvent(ctx, term, command.Event{Op: command.CondemnFiles, Cutoff: before.UnixNano()}, nil); err != nil {
			return err
		}
	}
	var first error
	for {
		if err := m.read(ctx, func(v *paged.View) error {
			var err error
			state, err = readSweep(v)
			return err
		}); err != nil {
			return err
		}
		event, err := m.exec.nextUnlink(ctx, func(ctx context.Context, ref contract.FileRef, generation uint64) error {
			if m.LeaderTerm() != term {
				return shared.ErrUnavailable
			}
			if m.config.RemoveFenced != nil {
				return m.config.RemoveFenced(ctx, SweepTarget{ref, generation, state.Revision, state.Recorded + 1})
			}
			return remove(ctx, ref)
		})
		if errors.Is(err, shared.ErrUnavailable) {
			return err
		}
		if event.Op != command.FinishFileSweep {
			if errors.Is(err, io.EOF) {
				return first
			}
			return err
		}
		if first == nil {
			first = err
		}
		if err := m.orderEvent(ctx, term, event, nil); err != nil {
			return err
		}
	}
}

// timersDue runs the tick's timer pass on a pinned read, outside the
// executor. Building that image took seconds under the executor lock every
// second, and check-ins queued behind it (12-14). Only a tick that changes
// something is ordered; the decision recomputes it at its own base, and a
// timer that comes due after this read is caught by the next tick.
func (m *Member) timersDue(ctx context.Context, term uint64) (bool, error) {
	f, err := m.choices(term, 0)
	if err != nil {
		return false, err
	}
	f.Term = term
	var due bool
	err = m.bulkRead(ctx, func(v *paged.View) error {
		// A decision advances the finished-job index as it begins, so the
		// index can trail this view by the last decision. Bring it to the
		// view, or a job that decision submitted is missed until the next.
		if err := m.exec.finished.advanceBuilt(v); err != nil {
			return err
		}
		q, p, _, err := m.exec.planImage(v, f)
		if err != nil {
			return err
		}
		a := &adminCommand{op: command.Tick, planning: p}
		if err := a.prepareTick(q, f); err != nil {
			return err
		}
		due = len(a.value.([]byte)) != 0
		return nil
	})
	return due, err
}

func (m *Member) Tick(ctx context.Context) error {
	term := m.LeaderTerm()
	_, err := m.choices(term, 0)
	if err != nil {
		return err
	}
	m.mu.Lock()
	q := m.contact
	current := m.opened.Term
	m.mu.Unlock()
	if q == nil || current != term {
		return shared.ErrUnavailable
	}
	machines := map[string]*machine{}
	rows := map[string]uint64{}
	rounds := map[string]uint64{}
	err = m.bulkRead(ctx, func(v *paged.View) error {
		return planRows(v, store.Machines, func(pin *paged.View, n int64) error {
			host := new(machine)
			if err := readWorkerJSON(pin, store.Column(store.Machines, n, "data"), &host.rec); err != nil {
				return err
			}
			if err := host.restoreSample(pin, term, false); err != nil {
				return err
			}
			id := host.rec.ID
			// A loss event names the machine by its key, as decisions decode it.
			machines[id], rows[id] = host, store.AfterRow(store.Machines, n).Seq
			var receipt decisionReceipt
			key := checkinPrefix + id
			err := readWorkerJSON(pin, workerKey(workerReceipt, key), &receipt)
			if errors.Is(err, paged.ErrMissing) {
				var legacy store.Receipt
				if _, err := readWorkerRow(pin, "receipts", key, &legacy); err != nil {
					return err
				}
				rounds[id] = legacy.Round
				return nil
			}
			if err != nil {
				return err
			}
			if receipt.Round == nil {
				return paged.ErrCorrupt
			}
			rounds[id] = receipt.Round.Round
			return nil
		})
	})
	if err != nil {
		return err
	}
	q.mu.Lock()
	q.machines = machines
	for id, host := range machines {
		q.bindContact(&host.rec)
		q.contactMu.Lock()
		c := q.contacts[id]
		c.round = rounds[id]
		q.contacts[id] = c
		q.contactMu.Unlock()
	}
	q.mu.Unlock()
	for id, host := range machines {
		if host.lost {
			continue
		}
		var due command.Event
		err := q.admitLoss(id, rows[id], func(event command.Event) error { due = event; return nil })
		if errors.Is(err, command.ErrConflict) {
			continue
		}
		if err != nil {
			return err
		}
		err = m.orderEvent(ctx, term, due, func() error {
			return q.admitLoss(id, rows[id], func(current command.Event) error {
				if current != due {
					return command.ErrConflict
				}
				return nil
			})
		})
		if err != nil && !errors.Is(err, command.ErrConflict) {
			return fmt.Errorf("machine %s event %d: %w", id, due.Op, err)
		}
	}
	timers, err := m.timersDue(ctx, term)
	if err != nil {
		return fmt.Errorf("tick check: %w", err)
	}
	if timers {
		if err := m.orderEvent(ctx, term, command.Event{Op: command.Tick}, nil); err != nil {
			return fmt.Errorf("tick decision: %w", err)
		}
	}
	// Reconstruct historical recipes on a pinned reader before taking
	// the returned writer. Planning reads the tail at its actual base.
	if m.seal != nil && m.exec.observations.Load() == nil {
		if err := m.bulkRead(ctx, func(v *paged.View) error {
			return m.exec.readObservations(v, &Queue{})
		}); err != nil {
			return err
		}
	}
	now := m.clock.Now()
	m.mu.Lock()
	due := m.planned.IsZero() || now.Sub(m.planned) >= memberPlanEvery
	m.mu.Unlock()
	if !due {
		return nil
	}
	if err := m.orderEvent(ctx, term, command.Event{Op: command.Plan}, nil); err != nil {
		return fmt.Errorf("plan decision: %w", err)
	}
	m.mu.Lock()
	m.planned = now
	m.mu.Unlock()
	return nil
}
