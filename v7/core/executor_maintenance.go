package core

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

type epochState struct {
	Latest  command.Epoch
	Retired uint64
}

var epochStateKey = paged.Key{Space: paged.Fence}

func readEpochState(v *paged.View) (s epochState, err error) {
	err = readJSON(v, epochStateKey, &s)
	if errors.Is(err, paged.ErrMissing) {
		err = nil
		// Early executors installed a fence directly.
		r, e := v.Predecessor(paged.Key{Space: paged.Fence, Owner: math.MaxUint64})
		if e != nil && e != io.EOF {
			return s, e
		}
		if r.Space == paged.Fence {
			err = readJSON(v, r.Key, &s.Latest)
		}
	}
	return
}

func (a *adminCommand) epoch(t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	b := t.Batch()
	v := b.View()
	state, err := readEpochState(v)
	if err != nil {
		return false, err
	}
	switch a.op {
	case command.IssueEpoch:
		deadline := a.event.Cutoff
		if deadline <= f.Clock || deadline < state.Latest.RetryThrough || state.Latest.Number >= math.MaxInt64 {
			return false, command.ErrEpoch
		}
		state.Latest = command.Epoch{Number: state.Latest.Number + 1, RetryThrough: deadline}
		if err := putJSON(b, paged.Key{Space: paged.Fence, Owner: state.Latest.Number}, state.Latest); err != nil {
			return false, err
		}
		a.result, _ = json.Marshal(state.Latest)
	case command.RetireEpoch:
		if state.Retired < state.Latest.Number {
			var e command.Epoch
			if err := readJSON(v, paged.Key{Space: paged.Fence, Owner: state.Retired + 1}, &e); err != nil {
				return false, err
			}
			if e.Number != state.Retired+1 {
				return false, paged.ErrCorrupt
			}
			if e.RetryThrough < f.Clock {
				state.Retired++
				c.Ordinal = state.Retired
				return false, putJSON(b, epochStateKey, state)
			}
		}
		a.result, _ = json.Marshal(state.Retired)
	case command.PruneReceipts:
		// Only the watermark committed by a previous command authorizes removal.
		for _, space := range []paged.Space{paged.Receipt, paged.Fence} {
			r, err := v.Seek(paged.Key{Space: space, Owner: 1})
			if err != nil && err != io.EOF {
				return false, err
			}
			if r.Space == space && r.Owner <= state.Retired {
				return true, b.Delete(r.Key)
			}
		}
		return true, nil
	}
	return true, putJSON(b, epochStateKey, state)
}

const (
	pruneEvents = iota
	pruneMisses
	pruneCompletions
	pruneJobLogs
)

type pruneRow struct {
	at, seq, row int64
	id           string
}

func comparePrune(x, y pruneRow) int {
	return cmp.Or(cmp.Compare(x.at, y.at), cmp.Compare(x.seq, y.seq), strings.Compare(x.id, y.id), cmp.Compare(x.row, y.row))
}

type pruneSelection struct {
	table  string
	rows   []pruneRow
	cursor logCursor
}

func readInt(v *paged.View, table string, n int64, name string) (int64, error) {
	var buf bytes.Buffer
	if err := store.CopyColumn(v, table, n, name, &buf); err != nil {
		return 0, err
	}
	if buf.Len() != 8 {
		return 0, paged.ErrCorrupt
	}
	return int64(binary.LittleEndian.Uint64(buf.Bytes())), nil
}

// Keep only the first batch, even if timestamps arrived out of order.
// The final event sequence is completed by a second, resumable scan.
func (a *adminCommand) preparePrune(ctx context.Context, e *executor, base paged.Root) error {
	return e.data.ReadControl(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return paged.ErrBase
		}
		p := &pruneSelection{}
		a.value = p
		limit := pruneBatch
		switch a.event.Phase {
		case pruneEvents:
			p.table = "changes"
		case pruneMisses:
			p.table = store.CapacityMisses
		case pruneCompletions:
			p.table = store.CompletionDeliveries
		case pruneJobLogs:
			p.table = store.Jobs
			limit = pruneJobs
			if _, err := pagedRow(v, store.Settings, logCursorSetting, &p.cursor); err != nil {
				return err
			}
		}
		cutoff := a.event.Cutoff
		add := func(r pruneRow) {
			i, _ := slices.BinarySearchFunc(p.rows, r, comparePrune)
			if i >= limit {
				return
			}
			p.rows = slices.Insert(p.rows, i, r)
			if len(p.rows) > limit {
				p.rows = p.rows[:limit]
			}
		}
		err := planRows(v, p.table, func(v *paged.View, n int64) error {
			r := pruneRow{row: n}
			var err error
			switch a.event.Phase {
			case pruneEvents, pruneMisses:
				r.at, err = readInt(v, p.table, n, "at")
				if err != nil || r.at >= cutoff {
					return err
				}
				if a.event.Phase == pruneEvents {
					r.seq, err = readInt(v, p.table, n, "seq")
					if err != nil {
						return err
					}
				}
			case pruneCompletions, pruneJobLogs:
				var id, finished bytes.Buffer
				if err := store.CopyColumn(v, p.table, n, "finished", &finished); err != nil {
					return err
				}
				if finished.Len() == 0 {
					return nil
				}
				if err := store.CopyColumn(v, p.table, n, "id", &id); err != nil {
					return err
				}
				r.id = id.String()
				if a.event.Phase == pruneCompletions {
					at, err := time.Parse(time.RFC3339Nano, finished.String()+"Z")
					if err != nil {
						return err
					}
					r.at = at.UnixNano()
					if r.at > cutoff {
						return nil
					}
				} else {
					if finished.Len() != 8 {
						return paged.ErrCorrupt
					}
					r.at = int64(binary.LittleEndian.Uint64(finished.Bytes()))
					if r.at >= cutoff || r.at < p.cursor.Finished || r.at == p.cursor.Finished && r.id <= p.cursor.Job {
						return nil
					}
				}
			}
			add(r)
			return nil
		})
		if err != nil || a.event.Phase != pruneJobLogs {
			return err
		}
		jobs := p.rows
		p.rows = nil
		p.table = store.Logs
		p.cursor = logCursor{}
		limit = pruneBatch
		ranks := map[string]int64{}
		for i, j := range jobs {
			ranks[j.id] = int64(i)
		}
		if err := planRows(v, p.table, func(v *paged.View, n int64) error {
			var id bytes.Buffer
			if err := store.CopyColumn(v, p.table, n, "job", &id); err != nil {
				return err
			}
			if rank, ok := ranks[id.String()]; ok {
				add(pruneRow{seq: rank, row: n})
			}
			return nil
		}); err != nil {
			return err
		}
		emptied := len(jobs)
		if len(p.rows) == limit {
			emptied = int(p.rows[limit-1].seq)
		}
		if emptied > 0 {
			last := jobs[emptied-1]
			p.cursor = logCursor{Finished: last.at, Job: last.id}
		}
		return nil
	})
}

func (a *adminCommand) prune(t *store.PagedTx, c *paged.Cursor) (bool, error) {
	p := a.value.(*pruneSelection)
	if a.event.Phase == pruneEvents && len(p.rows) > 0 {
		v := t.Batch().View()
		n, more, err := store.NextRow(v, p.table, c.After)
		if err != nil {
			return false, err
		}
		if more {
			c.After = store.AfterRow(p.table, n)
			at, err := readInt(v, p.table, n, "at")
			if err != nil {
				return false, err
			}
			last := p.rows[len(p.rows)-1]
			if at > last.at {
				return false, nil
			}
			seq, err := readInt(v, p.table, n, "seq")
			if err != nil || at == last.at && seq > last.seq {
				return false, err
			}
			ordinal, err := readInt(v, p.table, n, "n")
			if err != nil {
				return false, err
			}
			key := paged.Key{Space: paged.Event, Seq: uint64(seq), Ordinal: uint64(ordinal)}
			event, err := v.Seek(key)
			if err != nil && err != io.EOF {
				return false, err
			}
			if event.Key == key {
				if err := t.Batch().Delete(key); err != nil {
					return false, err
				}
			}
			c.Ordinal++
			return false, t.PruneRow(p.table, n)
		}
	} else if c.Ordinal < uint64(len(p.rows)) {
		r := p.rows[c.Ordinal]
		c.Ordinal++
		if p.table == store.CompletionDeliveries {
			return false, t.Delete(p.table, r.id)
		}
		return false, t.PruneRow(p.table, r.row)
	}
	a.result, _ = json.Marshal(c.Ordinal)
	if p.cursor.Job != "" {
		return true, writeRow(t, store.Settings, logCursorSetting, p.cursor)
	}
	return true, nil
}

func remainingWriter(op command.Op) bool {
	switch op {
	case command.Tick, command.Sleep, command.Leave, command.SetHostOff,
		command.FileStored, command.FileReused, command.RecordStoreRefusal,
		command.Invite, command.Redeem, command.SetRelease, command.ReconcileRelease,
		command.UploadMetadata, command.AppendUpload, command.RenewBlob, command.RenewResume,
		command.Preflight, command.ProjectWheel, command.RestoreUpload, command.UploadProgress, command.MoveFile,
		command.Prune, command.CondemnFiles, command.FinishFileSweep, command.HealthPass, command.HealthResult,
		command.MigrateCustody, command.IssueEpoch, command.RetireEpoch, command.PruneReceipts:
		return true
	}
	return false
}

// Loss timers have already passed contact admission. Other clocked
// transitions share the standalone pass and the custody cascade writer.
func (a *adminCommand) prepareTick(q *Queue, f command.Facts) error {
	a.value = []byte(nil)
	var state custodyProgress
	s := custodyStep{custodyProgress: &state, jobStep: &jobStep{jobProgress: &state.Graph, req: a, f: f, now: q.clock.Now()}}
	w, err := s.stage(q, func(w *txn) error {
		w.custody = &custodyEffects{seed: f.Seed}
		q.tickTimers(w, nil)
		return nil
	})
	if err != nil || w == nil {
		return err
	}
	jobs := map[string]pagedJob{}
	for id, row := range a.planning.rows {
		jobs[id] = *row
	}
	if err := s.changes(w, jobs, a.planning.grants); err != nil {
		return err
	}
	a.value = s.output.Bytes()
	a.planning = nil
	return nil
}

// The input can be empty even when thousands of timers fire together.
// Rebuild the ordered edit stream from the same base after a restart,
// then resume at the durable page cursor.
func (a *adminCommand) tick(t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	if c.Phase != 1 {
		return a.custody(t.Batch().View(), t, c, f)
	}
	raw := a.value.([]byte)
	if len(raw) == 0 {
		return true, nil
	}
	offset := int(c.Ordinal) * paged.PageSize
	if offset < len(raw) {
		c.Ordinal++
		part := raw[offset:min(offset+paged.PageSize, len(raw))]
		return false, t.Batch().Put(custodyPage(custodyOutput, c.Ordinal), 0, int64(len(part)), bytes.NewReader(part))
	}
	if err := putJSON(t.Batch(), progressKey, nil); err != nil {
		return false, err
	}
	state := custodyProgress{Outputs: c.Ordinal, Page: 1}
	c.Ordinal = 0
	c.Phase = custodyIndex
	state.Graph.Phase = jobIndex
	return false, c.SaveProgram(state)
}

// Imported pre-custody attempts retain their exact source JSON. In
// particular loss_reconciled is no longer a field of store.Attempt.
type legacyScan struct {
	Candidate   int64
	Observation int64
	Run         int64
	Matches     uint64
}

func (a *adminCommand) migrateCustody(t *store.PagedTx, c *paged.Cursor) (bool, error) {
	v := t.Batch().View()
	if c.Phase == 1 {
		var done bool
		if _, err := pagedRow(v, store.Settings, custodyModelVersion, &done); err != nil || done {
			return true, err
		}
		c.Phase++
	}
	var scan legacyScan
	if err := c.LoadProgram(&scan); err != nil {
		return false, err
	}
	if c.Phase == 2 {
		n, ok, err := store.NextRow(v, store.Attempts, c.After)
		if err != nil {
			return false, err
		}
		if !ok {
			return true, writeRow(t, store.Settings, custodyModelVersion, true)
		}
		c.After = store.AfterRow(store.Attempts, n)
		var old struct {
			store.Attempt
			Verified bool `json:"loss_reconciled"`
		}
		if err := readWorkerJSON(v, store.Column(store.Attempts, n, "data"), &old); err != nil {
			return false, err
		}
		cause := old.Cause
		if old.EndedAt == nil || old.Unsent || cause == nil || cause.Code != "" {
			return false, nil
		}
		if !(cause.Operation == "worker" && cause.Class == "restart" || cause.Operation == "machine" && cause.Class == "lost" && !old.Verified) {
			return false, nil
		}
		scan = legacyScan{Candidate: n}
		c.After = paged.Key{}
		c.Phase = 3
		return false, c.SaveProgram(scan)
	}
	var grant store.PagedAttempt
	if err := readWorkerJSON(v, store.Column(store.Attempts, scan.Candidate, "data"), &grant); err != nil {
		return false, err
	}
	grant.Released = false
	finish := func() (bool, error) {
		c.Phase = 2
		c.After = store.AfterRow(store.Attempts, scan.Candidate)
		return false, putRestoredAttempt(t, &grant)
	}
	if grant.Cause.Operation != "machine" || grant.Outcome != contract.OutcomeHostFault || grant.Stop != nil {
		return finish()
	}
	if c.Phase == 3 {
		n, ok, err := store.NextRow(v, store.Attempts, c.After)
		if err != nil {
			return false, err
		}
		if ok {
			c.After = store.AfterRow(store.Attempts, n)
			var other store.Attempt
			if err := readWorkerJSON(v, store.Column(store.Attempts, n, "data"), &other); err != nil {
				return false, err
			}
			if other.Ref.Job == grant.Ref.Job && other.Ref.Attempt > grant.Ref.Attempt && !other.Unsent {
				return finish()
			}
			return false, nil
		}
		c.Phase++
		c.After = paged.Key{}
		return false, nil
	}
	n, ok, err := store.NextRow(v, store.Observations, c.After)
	if err != nil {
		return false, err
	}
	if ok {
		c.After = store.AfterRow(store.Observations, n)
		at, err := readInt(v, store.Observations, n, "at")
		if err != nil || at != grant.EndedAt.UnixNano() {
			return false, err
		}
		var o contract.Observation
		if err := readWorkerJSON(v, store.Column(store.Observations, n, "data"), &o); err != nil {
			return false, err
		}
		if o.Job == grant.Ref.Job && o.Machine == grant.Machine && o.Variant == grant.VariantKey && o.Outcome == grant.Outcome {
			scan.Matches++
			scan.Observation, scan.Run = n, int64(o.Run)
		}
		return false, c.SaveProgram(scan)
	}
	if scan.Matches != 1 {
		return finish()
	}
	j, err := loadWorkerJob(v, grant.Ref.Job)
	if errors.Is(err, paged.ErrMissing) {
		return finish()
	}
	if err != nil {
		return false, err
	}
	if j.CancelledAt != nil || j.Pause != nil || j.State != contract.StateQueued && j.State != contract.StateRunning {
		return finish()
	}
	var use store.Use
	if scan.Run > 0 {
		found, err := pagedRow(v, store.Usage, j.Spec.Project, &use)
		if err != nil {
			return false, err
		}
		if !found {
			return finish()
		}
	}
	if !reverseLegacyCharge(&j.Job, &grant.Attempt, &use, time.Duration(scan.Run)) {
		return finish()
	}
	if scan.Run > 0 {
		if err := writeRow(t, store.Usage, j.Spec.Project, use); err != nil {
			return false, err
		}
	}
	if err := t.PruneRow(store.Observations, scan.Observation); err != nil {
		return false, err
	}
	if j.SpecRef != 0 {
		j.Spec = store.ControlSpec(j.Spec)
	}
	j.WorkerUpdated = true
	if _, err := t.StageJob((*store.PagedJob)(j)); err != nil {
		return false, err
	}
	if err := t.PutJob((*store.PagedJob)(j)); err != nil {
		return false, err
	}
	return finish()
}
