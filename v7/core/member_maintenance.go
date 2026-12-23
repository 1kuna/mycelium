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

// LiveCheckpoints reads the files unfinished jobs would resume from.
func (m *Member) LiveCheckpoints() ([]contract.FileRef, error) {
	var out []contract.FileRef
	err := m.bulkRead(context.Background(), func(v *paged.View) error {
		for after := (paged.Key{}); ; {
			next, data, err := store.NextLiveJob(v, after)
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			after = next
			if data == (paged.Key{}) {
				continue
			}
			var j pagedJob
			if err := readJSON(v, data, &j); err != nil {
				return err
			}
			if j.Checkpoint == nil {
				continue
			}
			files := j.Checkpoint.Files
			if j.CheckpointRef != 0 {
				if files, err = readFileRange(v, paged.Key{Space: paged.Checkpoint, Owner: j.CheckpointRef}); err != nil {
					return err
				}
			}
			out = append(append(out, refs(files)...), j.Checkpoint.Marker)
		}
	})
	return out, err
}

// ReclaimPending reports whether sha expired and its removal is still owed.
func (m *Member) ReclaimPending(sha string) (bool, error) {
	var pending bool
	err := m.read(context.Background(), func(v *paged.View) error {
		var target SweepTarget
		err := readJSON(v, fileKey(fileCleanup, sha), &target)
		if errors.Is(err, paged.ErrMissing) {
			return nil
		}
		pending = err == nil
		return err
	})
	return pending, err
}

func (m *Member) RecordStoreRefusal(machine, stage, remedy string, bytes uint64) error {
	return m.request(context.Background(), command.Request{Op: command.RecordStoreRefusal, First: machine, Second: stage, Third: remedy, RefusedBytes: bytes}, nil, 0, true, nil)
}

func (m *Member) FileExpired(ctx context.Context, sha string) (bool, error) {
	var expired bool
	err := m.read(ctx, func(v *paged.View) error {
		generation, err := currentGeneration(v, sha)
		expired = generation == removedGeneration
		if err != nil || expired {
			return err
		}
		return requireReconciledFile(v, sha)
	})
	return expired, err
}

// SweepTarget identifies the physical work for an already expired generation.
// The file owner checks it while serializing against same-digest publication.
type SweepTarget struct {
	Ref                           contract.FileRef
	Generation, Revision, Ordinal uint64
}

// CheckRemoval authenticates a physical reclaim against the current expiry.
func (m *Member) CheckRemoval(ctx context.Context, target SweepTarget) (bool, error) {
	var current bool
	err := m.read(ctx, func(v *paged.View) error {
		var err error
		current, err = removalCurrent(v, target)
		return err
	})
	return current, err
}

func (m *Member) ExpireFiles(ctx context.Context, before time.Time) error {
	var after paged.Key
	var custody [32]byte
	var held map[string]bool
	expiry := fileExpiry{Cutoff: before.UnixNano()}
scan:
	for {
		if err := m.renewFileRetention(ctx); err != nil {
			return err
		}
		var next paged.Key
		var items []sweepItem
		err := m.bulkRead(ctx, func(v *paged.View) error {
			digest, err := fileCustodyDigest(v)
			if err != nil {
				return err
			}
			if held == nil || digest != custody {
				held, err = readFileCustody(v)
				if err != nil {
					return err
				}
				custody = digest
			}
			cutoff := time.Unix(0, min(expiry.Cutoff, m.clock.Now().Add(-DefaultFileRetention).UnixNano()))
			items, next, err = scanFileExpiry(v, after, cutoff, held)
			return err
		})
		if err != nil {
			return err
		}
		expiry.Custody = custody
		for batch := range slices.Chunk(items, pruneDecision) {
			expiry.Items = batch
			err = m.expireFileRequest(ctx, command.CondemnFiles, expiry, batch)
			if errors.Is(err, errFileRenewalPending) || errors.Is(err, errFileCustodyMoved) {
				continue scan
			}
			if err != nil {
				return err
			}
		}
		if next == (paged.Key{}) {
			return nil
		}
		after = next
	}
}

// FileReclaimWake reports newly committed physical cleanup obligations.
func (m *Member) FileReclaimWake() <-chan struct{} { return m.fileReclaimSignal() }

func (m *Member) fileReclaimSignal() chan struct{} {
	m.fileReclaimOnce.Do(func() { m.fileReclaim = make(chan struct{}, 1) })
	return m.fileReclaim
}

// ReclaimFiles visits each committed obligation once per pass. Failed
// physical work stays durable; it cannot restore the expired generation
// or prevent the queue from ordering another expiry.
func (m *Member) ReclaimFiles(ctx context.Context, remove func(context.Context, SweepTarget) error) error {
	after := maintenanceKey(sweepItems, 0)
	var batch reclaimedFiles
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := m.request(ctx, command.Request{Op: command.FinishFileSweep}, batch, 0, true, nil)
		batch = batch[:0]
		return err
	}
	var first error
	for {
		var target SweepTarget
		var item sweepItem
		var current bool
		err := m.read(ctx, func(v *paged.View) error {
			record, err := v.Next(after)
			if err != nil {
				return err
			}
			if record.Space != after.Space || record.Owner != after.Owner {
				return io.EOF
			}
			after = record.Key
			if err := readJSON(v, after, &item); err != nil {
				return err
			}
			target = item.target(after.Seq, after.Ordinal)
			current, err = removalCurrent(v, target)
			return err
		})
		if errors.Is(err, io.EOF) {
			return errors.Join(first, flush())
		}
		if err != nil {
			return errors.Join(first, err, flush())
		}
		if current {
			if err := remove(ctx, target); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if first == nil {
					first = err
				}
				continue
			}
		}
		batch = append(batch, target)
		if len(batch) == pruneDecision {
			if err := flush(); err != nil {
				return errors.Join(first, err)
			}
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
		a := &adminCommand{op: command.Tick, planning: p, returned: m.exec.returned, places: m.exec.places}
		if err := a.prepareTick(q, f); err != nil {
			return false, err
		}
		return len(a.value.([]byte)) != 0, nil
	}
	if state := m.exec.planner(); state != nil && state.term == term {
		q, p, _ := m.exec.controlPlanImage(state, f)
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

// show passes on the committed queue as it stands. A member plans only when
// something changed, so its plans alone would leave an idle queue's readings
// old. It reads the published projection, outside every lock and turn.
func (m *Member) show(f command.Facts, contact *Queue) {
	state := m.exec.planner()
	if m.config.Show == nil || state == nil || state.term != f.Term {
		return
	}
	q, _, history := m.exec.controlPlanImage(state, f)
	q.heardFrom(contact)
	p := history.Plan
	p.Starts = nil // committed with the plan: they are attempts now
	m.config.Show(q.snapshot(), p, state.runs)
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
	if m.exec.returned && m.exec.planner() == nil {
		return nil // placement awaits a complete opening projection
	}
	term := m.LeaderTerm()
	f, err := m.choices(term, 0)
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
	f.Term = term
	m.show(f, q)
	machines := map[string]*machine{}
	rows := map[string]uint64{}
	if state := m.exec.planner(); state != nil && state.term == term {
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
	state := m.exec.planner()
	m.mu.Lock()
	interval := memberPlanEvery
	if state != nil && state.term == term && state.replan {
		// Leave at least the previous plan's cost to other writers before
		// accelerating another turn. The regular tick coalesces bursts.
		interval = min(interval, 2*m.planCost)
	}
	due := m.planned.IsZero() || now.Sub(m.planned) >= interval
	m.mu.Unlock()
	if !due {
		return nil
	}
	if err := m.orderEvent(ctx, term, command.Event{Op: command.Plan}, nil); err != nil {
		return fmt.Errorf("plan decision: %w", err)
	}
	m.mu.Lock()
	m.planned = now
	m.planCost = m.clock.Now().Sub(now)
	m.mu.Unlock()
	return nil
}
