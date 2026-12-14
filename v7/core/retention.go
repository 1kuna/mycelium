package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

// RecordRetention is how long the queue keeps a finished job's records:
// the job, its attempts, logs and ledger, and its observations (Zach,
// 2026-12-14). Learning keeps the learn.State folded from expired
// observations instead of the raw samples.
const RecordRetention = 7 * 24 * time.Hour

// HistoryRetention is how long the commit journal (the change log, its
// events and event receipts) is kept. Nothing reads it except event-stream
// and replica catch-up, which resume from the oldest commit kept.
const HistoryRetention = 24 * time.Hour

// learnedSetting holds the learn.State folded from expired observations.
const learnedSetting = "core.learned"

// PruneEvery spaces retention passes; pruneGap spaces the decisions of one
// pass so check-ins and completions interleave.
const (
	PruneEvery = 10 * time.Minute
	pruneGap   = 50 * time.Millisecond
)

// expiredJob reports whether a terminal job's own record may go. Records a
// live job still names (its parent, the job it supersedes, the job its
// pieces wait on) stay, and pieces go only after their parent.
func expiredJob(j *store.Job, cutoff time.Time, named func(string) bool, parentKept bool) bool {
	return j.State.Terminal() && j.FinishedAt != nil && j.FinishedAt.Before(cutoff) && !named(j.ID) && !parentKept
}

// expiredAttempt reports whether an attempt's records may go: its release
// is confirmed and its end and deletion receipt are past cutoff. A
// consumer can read the receipt for the whole retention after release.
func expiredAttempt(a *store.Attempt, cutoff time.Time) bool {
	if a.Live() || a.EndedAt != nil && !a.EndedAt.Before(cutoff) {
		return false
	}
	return a.Deletion == nil || a.Deletion.At.Before(cutoff)
}

// namedByLive adds the jobs a live job refers to.
func namedByLive(j *store.Job, named map[string]bool) {
	named[j.ID] = true
	for _, id := range []string{j.Parent, j.Spec.Supersedes} {
		if id != "" {
			named[id] = true
		}
	}
	if j.Spec.After != nil && j.Spec.After.Job != "" {
		named[j.Spec.After.Job] = true
	}
}

// ---- Standalone SQLite ----

// PruneRecords runs one retention pass.
func (q *Queue) PruneRecords(context.Context) error { return q.prune() }

func (q *Queue) pruneWith(db pruningStore) error {
	now := q.clock.Now()
	if _, err := db.Write(func(tx *store.Tx) error {
		return tx.ExpireCompletions(now.Add(-contract.WebhookRetention), pruneBatch)
	}); err != nil {
		return err
	}
	for {
		n, err := db.Prune(now.Add(-HistoryRetention), pruneBatch)
		if err != nil {
			return err
		}
		if n < pruneBatch {
			break
		}
	}
	if err := q.pruneCapacity(db); err != nil {
		return err
	}
	cutoff := now.Add(-RecordRetention)
	if err := q.foldObservations(db, cutoff); err != nil {
		return err
	}
	return q.expireJobs(db, cutoff)
}

// foldObservations folds the oldest observations past cutoff into the
// learned state and removes them, a batch per write. q.obs holds the
// observation rows in row order, so the batch is its head.
func (q *Queue) foldObservations(db pruningStore, cutoff time.Time) error {
	for {
		q.mu.Lock()
		k := 0
		for k < len(q.obs) && k < pruneBatch && q.obs[k].At.Before(cutoff) {
			k++
		}
		batch, next := slices.Clone(q.obs[:k]), q.learned.Clone()
		live := make(map[string]bool, len(q.jobs))
		for id := range q.jobs {
			live[id] = true
		}
		q.mu.Unlock()
		if k == 0 {
			return nil
		}
		next.Fold(batch, func(job string) bool { return live[job] })
		if _, err := db.Write(func(tx *store.Tx) error {
			i := 0
			if err := tx.Scan(store.Observations, "n > 0 ORDER BY n LIMIT ?", []any{k}, func(_ string, data []byte) error {
				var o contract.Observation
				if err := json.Unmarshal(data, &o); err != nil {
					return err
				}
				if !o.At.Equal(batch[i].At) || o.Machine != batch[i].Machine {
					return fmt.Errorf("observation %d is not the retained head", i)
				}
				i++
				return nil
			}); err != nil {
				return err
			}
			if i != k {
				return fmt.Errorf("%d observation rows, want %d", i, k)
			}
			if _, err := tx.Expire(store.Observations, "n IN (SELECT n FROM observations ORDER BY n LIMIT ?)", k); err != nil {
				return err
			}
			return tx.Put(store.Settings, learnedSetting, next)
		}); err != nil {
			return err
		}
		q.mu.Lock()
		q.obs, q.learned, q.estimator = q.obs[k:], next, nil
		q.mu.Unlock()
	}
}

// expireJobs removes jobs that finished before cutoff with their
// attempts, logs, ledger and submission binding, in finish order.
func (q *Queue) expireJobs(db pruningStore, cutoff time.Time) error {
	q.mu.Lock()
	named := map[string]bool{}
	for _, j := range q.jobs {
		namedByLive(j, named)
	}
	q.mu.Unlock()
	after, afterID := int64(math.MinInt64), ""
	for {
		var expired []*store.Job
		var seen int
		if err := db.Read(func(tx *store.Tx) error {
			return tx.FinishedJobs(after, afterID, cutoff.UnixNano(), pruneLimit, func(id string, at int64) error {
				after, afterID = at, id
				seen++
				j, err := tx.Job(id)
				if err != nil || j == nil {
					return err
				}
				parent := false
				if j.Parent != "" {
					p, err := tx.Job(j.Parent)
					if err != nil {
						return err
					}
					parent = p != nil
				}
				if !expiredJob(j, cutoff, func(id string) bool { return named[id] }, parent) {
					return nil
				}
				released := true
				if err := tx.Attempts("job=?", []any{id}, func(a *store.Attempt) error {
					released = released && expiredAttempt(a, cutoff)
					return nil
				}); err != nil || !released {
					return err
				}
				expired = append(expired, j)
				return nil
			})
		}); err != nil {
			return err
		}
		for _, j := range expired {
			if err := expireJob(db, j); err != nil {
				return err
			}
		}
		if seen < pruneLimit {
			return nil
		}
	}
}

func expireJob(db pruningStore, j *store.Job) error {
	for _, table := range []string{store.Logs, store.Ledger} {
		for {
			var n int64
			if _, err := db.Write(func(tx *store.Tx) (err error) {
				n, err = tx.Expire(table, "n IN (SELECT n FROM "+table+" WHERE job = ? ORDER BY n LIMIT ?)", j.ID, pruneBatch)
				return err
			}); err != nil {
				return err
			}
			if n < pruneBatch {
				break
			}
		}
	}
	_, err := db.Write(func(tx *store.Tx) error {
		if _, err := tx.Expire(store.Attempts, "job = ?", j.ID); err != nil {
			return err
		}
		if j.Spec.SubmissionKey != "" {
			s, err := tx.Submission(j.Spec.Project, j.Spec.SubmissionKey)
			if err != nil {
				return err
			}
			if s != nil && s.Job == j.ID {
				if _, err := tx.Expire(store.Submissions, "id = ?", store.SubmissionID(s.Project, s.Key)); err != nil {
					return err
				}
			}
		}
		_, err := tx.Expire(store.Jobs, "id = ?", j.ID)
		return err
	})
	return err
}

// ---- Paged projection (members) ----

// Each Prune decision removes one phase's oldest expired rows, at most
// pruneLimit records, so no decision holds the writer for long. The caller
// repeats a phase until a decision removes nothing.
const (
	pruneEvents       = iota // change log, its events and event receipts
	pruneMisses              // capacity misses past contract.CapacityWindow
	pruneCompletions         // completion deliveries past contract.WebhookRetention
	pruneJobs                // finished jobs and everything they own
	pruneObservations        // observations, folded into learnedSetting

	prunePhases = pruneObservations + 1
)

// pruneOrder folds observations before their jobs go, so recipe recovery
// still finds the job.
var pruneOrder = [...]uint64{pruneEvents, pruneMisses, pruneCompletions, pruneObservations, pruneJobs}

// pruneLimit keeps one decision near an ordinary one: on a full-size
// production copy a change row costs about 7 ms to remove.
const pruneLimit = 8

// pruneResult is a Prune decision's reply. Next is the jobs row to resume
// from; a pass over jobs ends when it is zero.
type pruneResult struct {
	Removed uint64 `json:"removed"`
	Next    uint64 `json:"next,omitempty"`
}

// PruneRecords runs one retention pass as ordered decisions.
func (m *Member) PruneRecords(ctx context.Context) error {
	term := m.LeaderTerm()
	for _, phase := range pruneOrder {
		var next uint64
		for {
			event := command.Event{Op: command.Prune, Phase: phase, Ordinal: next}
			switch phase {
			case pruneEvents:
				event.Cutoff = m.clock.Now().Add(-HistoryRetention).UnixNano()
			case pruneJobs, pruneObservations:
				event.Cutoff = m.clock.Now().Add(-RecordRetention).UnixNano()
			}
			var r pruneResult
			if err := m.orderResult(ctx, term, event, &r); err != nil {
				return err
			}
			if phase == pruneJobs {
				if next = r.Next; next == 0 {
					break
				}
			} else if r.Removed == 0 {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-m.clock.After(pruneGap):
			}
		}
	}
	return nil
}

func (m *Member) orderResult(ctx context.Context, term uint64, event command.Event, out any) error {
	in, err := event.Input()
	if err != nil {
		return err
	}
	f, err := m.choices(term, 0)
	if err != nil {
		return err
	}
	c, _, err := m.Decide(ctx, term, in, io.NewSectionReader(bytes.NewReader(nil), 0, 0), f, true, nil)
	if err != nil {
		return err
	}
	if c.Result != nil {
		return json.Unmarshal(c.Result, out)
	}
	var receipt decisionReceipt
	if err := m.read(ctx, func(v *paged.View) error { return readJSON(v, c.Receipt, &receipt) }); err != nil {
		return err
	}
	return json.Unmarshal(receipt.Result, out)
}

// observationFold is prepared from the base: the head rows past cutoff and
// the learned state with them folded in.
type observationFold struct {
	rows  []int64
	state json.RawMessage
}

// jobNames are the jobs live jobs refer to, read from the base.
type jobNames map[string]bool

// preparePrune reads, from the base, what a phase decides on outside its
// steps. Both reads are bounded: live jobs, and one batch of observations.
func (a *adminCommand) preparePrune(ctx context.Context, e *executor, base paged.Root) error {
	switch a.event.Phase {
	case pruneObservations:
		return e.data.ReadControl(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			fold := &observationFold{}
			a.value = fold
			var batch []contract.Observation
			after := paged.Key{}
			for len(batch) < pruneLimit {
				n, more, err := store.NextRow(v, store.Observations, after)
				if err != nil || !more {
					break
				}
				at, err := readInt(v, store.Observations, n, "at")
				if err != nil {
					return err
				}
				if at >= a.event.Cutoff {
					break
				}
				o, err := readObservation(v, v, n)
				if err != nil {
					return err
				}
				batch, fold.rows, after = append(batch, o), append(fold.rows, n), store.AfterRow(store.Observations, n)
			}
			if len(batch) == 0 {
				return nil
			}
			state := new(learn.State)
			if _, err := pagedRow(v, store.Settings, learnedSetting, state); err != nil {
				return err
			}
			live := map[string]bool{}
			if err := visitLiveJobs(v, func(j *pagedJob) error { live[j.ID] = true; return nil }); err != nil {
				return err
			}
			state.Fold(batch, func(job string) bool { return live[job] })
			raw, err := json.Marshal(state)
			fold.state = raw
			return err
		})
	case pruneJobs:
		return e.data.ReadControl(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			named := jobNames{}
			a.value = named
			return visitLiveJobs(v, func(j *pagedJob) error { namedByLive(&j.Job, named); return nil })
		})
	}
	return nil
}

func visitLiveJobs(v *paged.View, visit func(*pagedJob) error) error {
	var rows []int64
	if err := store.LookupRows(v, store.Jobs, "live", int64(1), func(row int64) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		return err
	}
	for _, row := range rows {
		var id bytes.Buffer
		if err := store.CopyColumn(v, store.Jobs, row, "id", &id); err != nil {
			return err
		}
		j, err := loadControl(v, id.String())
		if err != nil {
			return err
		}
		if err := visit(j); err != nil {
			return err
		}
	}
	return nil
}

// Expired rows are found by a scan from each table's head: rows are
// appended in time order and the oldest are removed first, so a decision
// reads only the rows it removes plus one. Jobs are the exception (they
// finish out of order), so a pass walks them across decisions.
func (a *adminCommand) prune(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	r := pruneResult{Removed: c.Ordinal}
	finish := func() (bool, error) {
		a.result, _ = json.Marshal(r)
		return true, nil
	}
	switch a.event.Phase {
	case pruneEvents:
		return a.pruneHistory(v, t, c, finish)
	case pruneMisses:
		return pruneHead(v, t, c, store.CapacityMisses, f.Clock-int64(contract.CapacityWindow), finish)
	case pruneCompletions:
		return pruneCompletionRows(v, t, c, time.Unix(0, f.Clock).Add(-contract.WebhookRetention), finish)
	case pruneObservations:
		return a.pruneObservations(t, c, finish)
	case pruneJobs:
		return a.pruneJobs(v, t, c, &r, finish)
	}
	return false, command.ErrFormat
}

// pruneHead removes rows of an append-only table older than cutoff.
func pruneHead(v *paged.View, t *store.PagedTx, c *paged.Cursor, table string, cutoff int64, finish func() (bool, error)) (bool, error) {
	if c.Ordinal == pruneLimit {
		return finish()
	}
	n, more, err := store.NextRow(v, table, paged.Key{})
	if err != nil {
		return false, err
	}
	if !more {
		return finish()
	}
	at, err := readInt(v, table, n, "at")
	if err != nil {
		return false, err
	}
	if at >= cutoff {
		return finish()
	}
	c.Ordinal++
	return false, t.PruneRow(table, n)
}

// pruneHistory removes expired change rows, then the events and event
// receipts of commits older than the oldest change kept.
func (a *adminCommand) pruneHistory(v *paged.View, t *store.PagedTx, c *paged.Cursor, finish func() (bool, error)) (bool, error) {
	const changes, commits = 1, 2
	if c.Phase == changes {
		if c.Ordinal < pruneLimit {
			n, more, err := store.NextRow(v, "changes", paged.Key{})
			if err != nil {
				return false, err
			}
			if more {
				at, err := readInt(v, "changes", n, "at")
				if err != nil {
					return false, err
				}
				if at < a.event.Cutoff {
					c.Ordinal++
					return false, t.PruneRow("changes", n)
				}
			}
		}
		c.Phase = commits
		return false, nil
	}
	if c.Ordinal >= 2*pruneLimit {
		return finish()
	}
	n, more, err := store.NextRow(v, "changes", paged.Key{})
	if err != nil || !more {
		return finish()
	}
	kept, err := readInt(v, "changes", n, "seq")
	if err != nil {
		return false, err
	}
	for _, space := range []paged.Space{paged.Event, paged.Receipt} {
		r, err := v.Seek(paged.Key{Space: space})
		if err != nil && err != io.EOF {
			return false, err
		}
		// Receipts with an epoch owner are retired by PruneReceipts.
		if err == nil && r.Space == space && r.Owner == 0 && r.Seq < uint64(kept) {
			c.Ordinal++
			return false, t.Batch().Delete(r.Key)
		}
	}
	return finish()
}

// pruneCompletionRows removes completion deliveries of jobs that finished
// before cutoff. Rows are created when a job finishes; a reopened job's
// row has no finish and is passed over.
func pruneCompletionRows(v *paged.View, t *store.PagedTx, c *paged.Cursor, cutoff time.Time, finish func() (bool, error)) (bool, error) {
	if c.Ordinal == pruneLimit {
		return finish()
	}
	n, more, err := store.NextRow(v, store.CompletionDeliveries, c.After)
	if err != nil {
		return false, err
	}
	if !more {
		return finish()
	}
	var id, finished bytes.Buffer
	if err := store.CopyColumn(v, store.CompletionDeliveries, n, "finished", &finished); err != nil {
		return false, err
	}
	if finished.Len() == 0 {
		c.After = store.AfterRow(store.CompletionDeliveries, n)
		return false, nil
	}
	at, err := time.Parse(time.RFC3339Nano, finished.String()+"Z")
	if err != nil {
		return false, err
	}
	if at.After(cutoff) {
		return finish()
	}
	if err := store.CopyColumn(v, store.CompletionDeliveries, n, "id", &id); err != nil {
		return false, err
	}
	c.Ordinal++
	return false, t.Delete(store.CompletionDeliveries, id.String())
}

// pruneObservations removes the prepared rows, then stores the state they
// were folded into.
func (a *adminCommand) pruneObservations(t *store.PagedTx, c *paged.Cursor, finish func() (bool, error)) (bool, error) {
	fold := a.value.(*observationFold)
	if c.Phase < stageKey {
		if c.Ordinal < uint64(len(fold.rows)) {
			c.Ordinal++
			return false, t.PruneRow(store.Observations, fold.rows[c.Ordinal-1])
		}
		if len(fold.rows) == 0 {
			return finish()
		}
	}
	a.key = learnedSetting
	done, err := a.write(t, c, store.Settings, fold.state)
	if err != nil || !done {
		return false, err
	}
	return finish()
}

// A job's removal spans steps: its attempts (with their log cursors and
// migrated records), logs, ledger, the projection it owns, then the row.
const (
	expireSelect = iota + 1
	expireAttempts
	expireLogs
	expireLedger
	expireBinding
	expireOwned
	expireRow
)

type expireProgram struct {
	Row      int64
	Owned    uint64 // index into the job's owned key ranges
	Migrated bool   // the row came from the seed and owns its source records
}

// errFirst stops an index walk at its first row.
var errFirst = errors.New("first row")

func firstRow(v *paged.View, table, column, id string) (int64, error) {
	var first int64
	err := store.LookupRows(v, table, column, id, func(n int64) error {
		first = n
		return errFirst
	})
	if errors.Is(err, errFirst) {
		err = nil
	}
	return first, err
}

// pruneJobs walks job rows from the event's row, removing expired jobs.
// A job's removal may span decisions; the next decision resumes at its row.
func (a *adminCommand) pruneJobs(v *paged.View, t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	cutoff := time.Unix(0, a.event.Cutoff)
	var p expireProgram
	if err := c.LoadProgram(&p); err != nil {
		return false, err
	}
	if c.Phase == expireSelect && c.After == (paged.Key{}) && a.event.Ordinal != 0 {
		c.After = store.AfterRow(store.Jobs, int64(a.event.Ordinal)-1)
	}
	if c.Ordinal >= pruneLimit {
		// Resume at the job being removed, or after the last one read.
		next := store.RowNumber(c.After) + 1
		if c.Phase != expireSelect {
			next = p.Row
		}
		r.Next = uint64(next)
		return finish()
	}
	row := p.Row
	var id bytes.Buffer
	if c.Phase != expireSelect {
		if err := store.CopyColumn(v, store.Jobs, row, "id", &id); err != nil {
			return false, err
		}
	}
	switch c.Phase {
	case expireSelect:
		n, more, err := store.NextRow(v, store.Jobs, c.After)
		if err != nil {
			return false, err
		}
		if !more {
			return finish()
		}
		c.After = store.AfterRow(store.Jobs, n)
		c.Ordinal++
		j, ok, err := expirableRow(v, n, cutoff, a.value.(jobNames))
		if err != nil || !ok {
			return false, err
		}
		c.Phase = expireAttempts
		return false, c.SaveProgram(expireProgram{Row: n, Migrated: j.SpecRef == store.Column(store.Jobs, n, "data").Seq})
	case expireAttempts, expireLogs, expireLedger:
		table := map[uint64]string{expireAttempts: store.Attempts, expireLogs: store.Logs, expireLedger: store.Ledger}[c.Phase]
		first, err := firstRow(v, table, "job", id.String())
		if err != nil {
			return false, err
		}
		c.Ordinal++
		switch {
		case first == 0:
			c.Phase++
			c.Ordinal--
			return false, nil
		case table == store.Attempts:
			return false, expireAttemptStep(v, t, first)
		}
		return false, t.PruneRow(table, first)
	case expireBinding:
		j, err := loadControl(v, id.String())
		if err != nil {
			return false, err
		}
		c.Phase++
		if j.Spec.SubmissionKey == "" {
			return false, nil
		}
		var s store.Submission
		binding := store.SubmissionID(j.Spec.Project, j.Spec.SubmissionKey)
		found, err := pagedRow(v, store.Submissions, binding, &s)
		if err != nil || !found || s.Job != j.ID {
			return false, err
		}
		return false, t.Expire(store.Submissions, binding)
	case expireOwned:
		owned := ownedRanges(row, p.Migrated)
		for ; p.Owned < uint64(len(owned)); p.Owned++ {
			k := owned[p.Owned]
			found, err := v.Seek(k)
			if err != nil && err != io.EOF {
				return false, err
			}
			if err == nil && found.Space == k.Space && found.Owner == k.Owner {
				c.Ordinal++
				if err := c.SaveProgram(p); err != nil {
					return false, err
				}
				return false, t.Batch().Delete(found.Key)
			}
		}
		c.Phase = expireRow
		return false, c.SaveProgram(p)
	case expireRow:
		c.Ordinal++
		r.Removed++
		c.Phase = expireSelect
		return false, t.PruneRow(store.Jobs, row)
	}
	return false, paged.ErrCorrupt
}

func expirableRow(v *paged.View, row int64, cutoff time.Time, named jobNames) (*pagedJob, bool, error) {
	var id bytes.Buffer
	if err := store.CopyColumn(v, store.Jobs, row, "id", &id); err != nil {
		return nil, false, err
	}
	j, err := loadControl(v, id.String())
	if err != nil {
		return nil, false, err
	}
	parent := false
	if j.Parent != "" {
		if _, err := store.PagedData(v, store.Jobs, j.Parent); err == nil {
			parent = true
		} else if !errors.Is(err, paged.ErrMissing) {
			return nil, false, err
		}
	}
	if !expiredJob(&j.Job, cutoff, func(id string) bool { return named[id] }, parent) {
		return j, false, nil
	}
	released := true
	err = store.LookupRows(v, store.Attempts, "job", j.ID, func(n int64) error {
		a, err := attemptRow(v, n)
		if err != nil {
			return err
		}
		if !expiredAttempt(&a.Attempt, cutoff) {
			released = false
			return errFirst
		}
		return nil
	})
	if errors.Is(err, errFirst) {
		err = nil
	}
	return j, released, err
}

func attemptRow(v *paged.View, row int64) (store.PagedAttempt, error) {
	var a store.PagedAttempt
	data := store.Column(store.Attempts, row, "data")
	index := paged.Key{Space: paged.Attempt, Owner: data.Seq}
	found, err := v.Seek(index)
	if err != nil && err != io.EOF {
		return a, err
	}
	if found.Key == index {
		data = index
	}
	if err := readWorkerJSON(v, data, &a); err != nil {
		return a, err
	}
	if a.KeptRef != 0 {
		err = restoreAttempt(v, &a, 3)
	}
	return a, err
}

// expireAttemptStep removes one record of an attempt row: first its log
// cursor, then, one key per step, the records a migrated attempt alone owns
// (keyed by its source row), then the row.
func expireAttemptStep(v *paged.View, t *store.PagedTx, row int64) error {
	owner := store.Column(store.Attempts, row, "data").Seq
	var id bytes.Buffer
	if err := store.CopyColumn(v, store.Attempts, row, "id", &id); err != nil {
		return err
	}
	cursor := workerKey(workerLog, id.String()+"/combined")
	found, err := v.Seek(cursor)
	if err != nil && err != io.EOF {
		return err
	}
	if err == nil && found.Key == cursor {
		return t.Batch().Delete(cursor)
	}
	// The control index (slot 0) goes after the source slots it restores from.
	found, err = v.Seek(paged.Key{Space: paged.Attempt, Owner: owner, Seq: 1})
	if err != nil && err != io.EOF {
		return err
	}
	if err == nil && found.Space == paged.Attempt && found.Owner == owner {
		return t.Batch().Delete(found.Key)
	}
	control := paged.Key{Space: paged.Attempt, Owner: owner}
	if found, err := v.Seek(control); err != nil && err != io.EOF {
		return err
	} else if found.Key == control {
		if err := t.Batch().Delete(control); err != nil {
			return err
		}
	}
	return t.PruneRow(store.Attempts, row)
}

// ownedRanges are the key ranges only this job row owns: those keyed by the
// row itself, and a migrated job's records keyed by its source row. Specs,
// manifests and outputs of a native submission are shared by its pieces.
func ownedRanges(row int64, migrated bool) []paged.Key {
	owner := store.Column(store.Jobs, row, "data").Seq
	spaces := []paged.Space{paged.Piece, paged.History, paged.Fragment, paged.Delivery}
	if migrated {
		spaces = append(spaces, paged.Manifest, paged.Output, paged.Checkpoint, paged.Dependency, paged.Shadow, paged.SharedInput, paged.JobSpec)
	}
	out := make([]paged.Key, len(spaces))
	for i, s := range spaces {
		out[i] = paged.Key{Space: s, Owner: owner}
	}
	return out
}
