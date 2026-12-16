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
		for {
			if err := m.renewFileRetention(ctx); err != nil {
				return err
			}
			err := m.orderEvent(ctx, term, command.Event{Op: command.CondemnFiles, Cutoff: before.UnixNano()}, nil)
			if errors.Is(err, errFileRenewalPending) {
				continue // a completion handed over another range after the drain
			}
			if err != nil {
				return err
			}
			break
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

// Only order a timer turn when the committed image contains a due edit.
// Admission computes it again against the latest published control state.
func (m *Member) timersDue(ctx context.Context, term uint64) (bool, error) {
	f, err := m.choices(term, 0)
	if err != nil {
		return false, err
	}
	f.Term = term
	check := func(q *Queue, p *planExecution) (bool, error) {
		a := &adminCommand{op: command.Tick, planning: p}
		if err := a.prepareTick(q, f); err != nil {
			return false, err
		}
		return len(a.value.([]byte)) != 0, nil
	}
	if state := m.exec.control.Load(); state != nil {
		q, p, _ := controlPlanImage(state, f)
		return check(q, p)
	}
	var due bool
	err = m.readFrom(ctx, m.exec.data.ReadTick, func(v *paged.View) error {
		q, p, _, err := m.exec.planImage(v, f)
		if err != nil {
			return err
		}
		due, err = check(q, p)
		return err
	})
	return due, err
}

func restoreMachineRound(v *paged.View, host *machine) error {
	var receipt decisionReceipt
	key := checkinPrefix + host.rec.ID
	err := readWorkerJSON(v, workerKey(workerReceipt, key), &receipt)
	if errors.Is(err, paged.ErrMissing) {
		var legacy store.Receipt
		if _, err := readWorkerRow(v, "receipts", key, &legacy); err != nil {
			return err
		}
		host.round = legacy.Round
		return nil
	}
	if err != nil {
		return err
	}
	if receipt.Round == nil {
		return paged.ErrCorrupt
	}
	host.round = receipt.Round.Round
	return nil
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
	if state := m.exec.control.Load(); state != nil {
		for row, host := range state.hosts {
			clone := *host
			machines[host.rec.ID], rows[host.rec.ID] = &clone, store.AfterRow(store.Machines, row).Seq
		}
	} else {
		err = m.readFrom(ctx, m.exec.data.ReadTick, func(v *paged.View) error {
			return planRows(v, store.Machines, func(pin *paged.View, n int64) error {
				host := new(machine)
				if err := readWorkerJSON(pin, store.Column(store.Machines, n, "data"), &host.rec); err != nil {
					return err
				}
				if err := host.restoreSample(pin, term, false); err != nil {
					return err
				}
				machines[host.rec.ID], rows[host.rec.ID] = host, store.AfterRow(store.Machines, n).Seq
				return restoreMachineRound(pin, host)
			})
		})
		if err != nil {
			return err
		}
	}
	q.mu.Lock()
	q.machines = machines
	for id, host := range machines {
		q.bindContact(&host.rec)
		q.contactMu.Lock()
		c := q.contacts[id]
		c.round = host.round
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
