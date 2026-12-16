package core

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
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

// PruneEvery spaces retention passes.
const PruneEvery = 10 * time.Minute

// Expiry writes are bounded so a check-in waits behind at most one short
// write. A SQLite row costs microseconds to remove; a paged record (a row
// with its index entries) about 7 ms on a full-size production projection.
const (
	pruneBatch    = 100 // rows per standalone write or lock hold
	pruneDecision = 8   // records one member decision removes or examines
)

// expiredJob reports whether a terminal job's own record may go. Records a
// live job still names (its parent, the job it supersedes, the job its
// pieces wait on) stay, and pieces go only after their parent.
func expiredJob(j *store.Job, cutoff time.Time, named func(string) bool, parentKept bool) bool {
	return pastJobRetention(j, cutoff) && !named(j.ID) && !parentKept
}

func pastJobRetention(j *store.Job, cutoff time.Time) bool {
	return j.State.Terminal() && j.FinishedAt != nil && j.FinishedAt.Before(cutoff)
}

func expiredObservation(v *paged.View, row int64, cutoff int64) (bool, error) {
	at, err := readInt(v, store.Observations, row, "at")
	return at < cutoff, err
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

// foldObservations folds observations past cutoff into the learned state
// and removes them, a batch per write. q.obs holds the observation rows in
// row order; imported rows are not in time order, so a batch is picked by
// time wherever it sits.
func (q *Queue) foldObservations(db pruningStore, cutoff time.Time) error {
	for {
		q.mu.Lock()
		var picked []int
		for i, o := range q.obs {
			if len(picked) == pruneBatch {
				break
			}
			if o.At.Before(cutoff) {
				picked = append(picked, i)
			}
		}
		batch := make([]contract.Observation, len(picked))
		for k, i := range picked {
			batch[k] = q.obs[i]
		}
		next := q.learned.Clone()
		live := make(map[string]bool, len(q.jobs))
		for id := range q.jobs {
			live[id] = true
		}
		q.mu.Unlock()
		if len(picked) == 0 {
			return nil
		}
		next.Fold(batch, func(job string) bool { return live[job] })
		if _, err := db.Write(func(tx *store.Tx) error {
			var rows []any
			i, k := 0, 0
			if err := tx.Scan(store.Observations, "n > 0 ORDER BY n", nil, func(n string, data []byte) error {
				if k < len(picked) && i == picked[k] {
					var o contract.Observation
					if err := json.Unmarshal(data, &o); err != nil {
						return err
					}
					if !o.At.Equal(batch[k].At) || o.Machine != batch[k].Machine {
						return fmt.Errorf("observation row %s is not retained observation %d", n, i)
					}
					row, err := strconv.ParseInt(n, 10, 64)
					if err != nil {
						return err
					}
					rows = append(rows, row)
					k++
				}
				i++
				return nil
			}); err != nil {
				return err
			}
			if k != len(picked) {
				return fmt.Errorf("%d of %d observation rows found", k, len(picked))
			}
			list, _ := json.Marshal(rows)
			if _, err := tx.Expire(store.Observations, "n IN (SELECT value FROM json_each(?))", string(list)); err != nil {
				return err
			}
			return tx.Put(store.Settings, learnedSetting, next)
		}); err != nil {
			return err
		}
		q.mu.Lock()
		kept := q.obs[:0:0]
		for i, o := range q.obs {
			if len(picked) > 0 && picked[0] == i {
				picked = picked[1:]
				continue
			}
			kept = append(kept, o)
		}
		q.obs, q.learned, q.estimator = kept, next, nil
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
			return tx.FinishedJobs(after, afterID, cutoff.UnixNano(), pruneBatch, func(id string, at int64) error {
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
		if seen < pruneBatch {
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
// pruneDecision records, so no decision holds the writer for long. The caller
// repeats a phase until a decision removes nothing.
const (
	pruneEvents       = iota // change log, its events and event receipts
	pruneMisses              // capacity misses past contract.CapacityWindow
	pruneCompletions         // completion deliveries past contract.WebhookRetention
	pruneLegacyJobs          // original ownership set, replay only
	pruneObservations        // observations, folded into learnedSetting

	pruneJobs       // previous-release job ownership, replay only
	pruneReferences // one quiescent activation, before serving
	pruneDetached   // atomically detach whole families, then drain their records
	prunePhases
)

// pruneOrder folds observations before their jobs go, so recipe recovery
// still finds the job.
var pruneOrder = [...]uint64{pruneEvents, pruneMisses, pruneCompletions, pruneObservations, pruneDetached}

// pruneResult is a Prune decision's reply. For phases that walk their
// table, Next is the row to resume from; the pass ends when it is zero.
type pruneResult struct {
	Removed uint64 `json:"removed"`
	Next    uint64 `json:"next,omitempty"`
}

// PruneRecords runs one retention pass as ordered decisions.
func (m *Member) PruneRecords(ctx context.Context) error {
	if err := m.read(ctx, func(v *paged.View) error {
		active, err := hasJobFacts(v)
		if err == nil && !active {
			return errSingleWriter
		}
		return err
	}); err != nil {
		return err
	}
	term := m.LeaderTerm()
	// A job must not age into eligibility after the fold has passed its
	// observations. Keep one cutoff through the whole pass.
	now := m.clock.Now()
	for _, phase := range pruneOrder {
		var next uint64
		for {
			event := command.Event{Op: command.Prune, Phase: phase, Ordinal: next}
			switch phase {
			case pruneEvents:
				event.Cutoff = now.Add(-HistoryRetention).UnixNano()
			case pruneDetached, pruneObservations:
				event.Cutoff = now.Add(-RecordRetention).UnixNano()
			}
			var r pruneResult
			start := m.clock.Now()
			if err := m.decideEvent(ctx, term, event, nil, &r); err != nil {
				return err
			}
			took := m.clock.Now().Sub(start)
			// Give foreground decisions and other disk users three parts
			// of wall time per part spent preparing and ordering a batch.
			// Include read-only scans and transitions between phases.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-m.clock.After(3 * took):
			}
			if phase == pruneDetached || phase == pruneObservations {
				if next = r.Next; next == 0 {
					break
				}
			} else if r.Removed == 0 {
				break
			}
		}
	}
	return nil
}

func (r *pruneResult) emptyScan(value any) bool {
	switch x := value.(type) {
	case *observationFold:
		if len(x.rows) == 0 {
			r.Next = x.next
			return true
		}
	case *jobExpiry:
		if len(x.jobs) == 0 && len(x.family) == 0 {
			r.Next = x.next
			return true
		}
	}
	return false
}

// Observations imported from r6.77 and jobs (which finish out of order) are
// not in expiry order, so those phases walk their table, pruneDecision rows
// per decision, and a pass resumes at Next.
// observationFold is prepared from the base: the rows past cutoff among
// those examined, and the learned state with them folded in.
type observationFold struct {
	rows  []int64
	state json.RawMessage
	next  uint64
}

// jobNames are the jobs live jobs refer to, read from the base.
type jobNames map[string]bool

// jobExpiry is prepared from the base: the expired jobs among the rows
// examined. Reading a job and its attempts can take more than a step's
// page budget, so steps only delete.
type jobExpiry struct {
	family []detachedJob
	jobs   []expiringJob
	next   uint64
}

type expiringJob struct {
	detached *detachedJob
	finished *time.Time
	row      int64
	migrated bool   // the row came from the seed and owns its source records
	binding  string // submission binding to release, if it still names the job
}

// scanRows visits up to pruneDecision rows of table from row start (0 is the
// first) and returns the row to resume from, 0 at the end of the table.
func scanRows(v *paged.View, table string, start uint64, visit func(int64) (bool, error)) (uint64, error) {
	after := paged.Key{}
	if start > 0 {
		after = store.AfterRow(table, int64(start)-1)
	}
	for range pruneDecision {
		n, more, err := store.NextRow(v, table, after)
		if err != nil || !more {
			return 0, err
		}
		after = store.AfterRow(table, n)
		if full, err := visit(n); err != nil || full {
			return uint64(n) + 1, err
		}
	}
	n, more, err := store.NextRow(v, table, after)
	if err != nil || !more {
		return 0, err
	}
	return uint64(n), nil
}

// preparePrune reads from the base what a phase decides on, outside its
// steps. Each read is bounded by pruneDecision rows and the live jobs.
func (a *adminCommand) preparePrune(ctx context.Context, e *executor, base paged.Root) error {
	if a.event.Phase == pruneReferences {
		return a.prepareReferences(ctx, e, base)
	}
	if a.event.Phase == pruneDetached {
		return a.prepareDetach(ctx, e, base)
	}
	if a.event.Phase != pruneObservations && a.event.Phase != pruneJobs && a.event.Phase != pruneLegacyJobs {
		return nil
	}
	return e.data.ReadControl(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return paged.ErrBase
		}
		var named jobNames
		names := func() (jobNames, error) {
			if named != nil {
				return named, nil
			}
			named = jobNames{}
			return named, visitLiveJobs(v, func(j *pagedJob) error { namedByLive(&j.Job, named); return nil })
		}
		cutoff := time.Unix(0, a.event.Cutoff)
		if a.event.Phase == pruneJobs || a.event.Phase == pruneLegacyJobs {
			x := &jobExpiry{}
			a.value = x
			var err error
			x.next, err = scanRows(v, store.Jobs, a.event.Ordinal, func(n int64) (bool, error) {
				j, ok, err := eligibleRow(v, n, cutoff, names, "", false)
				if err != nil || !ok {
					return false, err
				}
				owner := store.Column(store.Jobs, n, "data").Seq
				spec, err := v.Seek(paged.Key{Space: paged.JobSpec, Owner: owner})
				if err != nil && err != io.EOF {
					return false, err
				}
				job := expiringJob{row: n, migrated: j.SpecRef == owner || err == nil && spec.Space == paged.JobSpec && spec.Owner == owner}
				if j.Spec.SubmissionKey != "" {
					var sub store.Submission
					binding := store.SubmissionID(j.Spec.Project, j.Spec.SubmissionKey)
					found, err := pagedRow(v, store.Submissions, binding, &sub)
					if err != nil {
						return false, err
					}
					if found && sub.Job == j.ID {
						job.binding = binding
					}
				}
				x.jobs = append(x.jobs, job)
				return false, nil
			})
			return err
		}
		fold := &observationFold{}
		a.value = fold
		var batch []contract.Observation
		var err error
		fold.next, err = scanRows(v, store.Observations, a.event.Ordinal, func(n int64) (bool, error) {
			expired, err := expiredObservation(v, n, a.event.Cutoff)
			if err != nil || !expired {
				return false, err
			}
			o, err := readObservation(v, v, n)
			if err != nil {
				return false, err
			}
			batch, fold.rows = append(batch, o), append(fold.rows, n)
			return len(batch) == pruneDecision, nil
		})
		if err != nil || len(batch) == 0 {
			return err
		}
		return fold.prepare(v, batch)
	})
}

func (fold *observationFold) prepare(v *paged.View, batch []contract.Observation) error {
	var err error
	state := new(learn.State)
	if _, err := pagedRow(v, store.Settings, learnedSetting, state); err != nil {
		return err
	}
	live := map[string]bool{}
	// Only job-scoped routes need a liveness check. Resolve each
	// distinct owner once instead of loading every live job per fold.
	state.Fold(batch, func(job string) bool {
		if active, ok := live[job]; ok || err != nil {
			return active
		}
		key, lookupErr := store.PagedData(v, store.Jobs, job)
		if lookupErr == nil {
			var flag int64
			flag, err = readInt(v, store.Jobs, store.RowNumber(key), "live")
			live[job] = flag == 1
		} else if errors.Is(lookupErr, paged.ErrMissing) {
			live[job] = false
		} else {
			err = lookupErr
		}
		return live[job]
	})
	if err != nil {
		return err
	}
	fold.state, err = json.Marshal(state)
	return err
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
		return pruneCompletionRows(v, t, c, time.Unix(0, f.Clock), finish)
	case pruneObservations:
		return a.pruneObservations(t, c, &r, finish)
	case pruneReferences:
		return a.indexReferences(t, c, &r, finish)
	case pruneDetached:
		return a.detach(v, t, c, &r, finish)
	case pruneJobs, pruneLegacyJobs:
		return a.pruneJobs(v, t, c, &r, finish)
	}
	return false, command.ErrFormat
}

// pruneHead removes rows of an append-only table older than cutoff.
func pruneHead(v *paged.View, t *store.PagedTx, c *paged.Cursor, table string, cutoff int64, finish func() (bool, error)) (bool, error) {
	if c.Ordinal == pruneDecision {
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
		if c.Ordinal < pruneDecision {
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
	if c.Ordinal >= pruneDecision {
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

// A submission obligation ends on settlement. A completion receipt
// prevents redelivery across reopen and re-finish, so only its current
// finish time can start the retention clock.
func expiredSubmission(d contract.SubmissionDelivery, now time.Time) bool {
	return d.Outcome.Settled() || !now.Before(d.Payload.Expires())
}

type completionRetention uint8

const (
	completionReopened completionRetention = iota
	completionRetained
	completionExpired
)

func completionAge(v *paged.View, row int64, now time.Time) (completionRetention, error) {
	finished, err := deliveryColumn(v, store.CompletionDeliveries, row, "finished")
	if err != nil || finished == "" {
		return completionReopened, err
	}
	at, err := time.Parse(time.RFC3339Nano, finished+"Z")
	if err != nil || at.After(now.Add(-contract.WebhookRetention)) {
		return completionRetained, err
	}
	return completionExpired, nil
}

func pruneCompletionRows(v *paged.View, t *store.PagedTx, c *paged.Cursor, now time.Time, finish func() (bool, error)) (bool, error) {
	if c.Ordinal == pruneDecision {
		return finish()
	}
	n, more, err := store.NextRow(v, store.CompletionDeliveries, c.After)
	if err != nil {
		return false, err
	}
	if !more {
		return finish()
	}
	age, err := completionAge(v, n, now)
	if err != nil {
		return false, err
	}
	switch age {
	case completionReopened:
		c.After = store.AfterRow(store.CompletionDeliveries, n)
		return false, nil
	case completionRetained:
		return finish()
	}
	var id bytes.Buffer
	if err := store.CopyColumn(v, store.CompletionDeliveries, n, "id", &id); err != nil {
		return false, err
	}
	c.Ordinal++
	return false, t.Delete(store.CompletionDeliveries, id.String())
}

// pruneObservations removes the prepared rows, then stores the state they
// were folded into.
func (a *adminCommand) pruneObservations(t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	fold := a.value.(*observationFold)
	r.Next = fold.next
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
// migrated records), logs, ledger, its submission binding, the projection
// it owns, then the row.
const (
	expireAttempts = iota + 1
	expireLogs
	expireLedger
	expireBinding
	expireOwned
	expireRow
)

type expireProgram struct {
	Job   uint64 // index into the prepared jobs
	Owned uint64 // index into the job's owned key ranges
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

// pruneJobs removes the prepared jobs. A removal can span decisions: once
// the budget is spent, the next decision resumes at the unfinished job.
func (a *adminCommand) pruneJobs(v *paged.View, t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	return pruneJobSteps(v, t, c, r, a.value.(*jobExpiry), a.event.Phase, finish)
}

func pruneJobSteps(v *paged.View, t *store.PagedTx, c *paged.Cursor, r *pruneResult, x *jobExpiry, phase uint64, finish func() (bool, error)) (bool, error) {
	var p expireProgram
	if err := c.LoadProgram(&p); err != nil {
		return false, err
	}
	if p.Job == uint64(len(x.jobs)) {
		r.Next = x.next
		return finish()
	}
	job := x.jobs[p.Job]
	if phase != pruneReferences && c.Ordinal >= pruneDecision {
		r.Next = uint64(job.row)
		if job.detached != nil {
			r.Next = x.next
		}
		return finish()
	}
	var id bytes.Buffer
	if job.detached != nil {
		id.WriteString(job.detached.ID)
	} else if err := store.CopyColumn(v, store.Jobs, job.row, "id", &id); err != nil {
		return false, err
	}
	switch c.Phase {
	case expireAttempts, expireLogs, expireLedger:
		table := map[uint64]string{expireAttempts: store.Attempts, expireLogs: store.Logs, expireLedger: store.Ledger}[c.Phase]
		first, err := firstRow(v, table, "job", id.String())
		if err != nil {
			return false, err
		}
		if first == 0 {
			c.Phase++
			return false, nil
		}
		c.Ordinal++
		if table == store.Attempts {
			return false, expireAttemptStep(v, t, first, job.detached != nil)
		}
		if table == store.Ledger && job.detached != nil {
			return false, expireLedgerStep(v, t, first)
		}
		return false, t.PruneRow(table, first)
	case expireBinding:
		c.Phase++
		if job.binding == "" {
			return false, nil
		}
		c.Ordinal++
		return false, t.Expire(store.Submissions, job.binding)
	case expireOwned:
		owned := ownedRanges(job.row, job.migrated, phase == pruneLegacyJobs)
		var asset paged.Key
		if job.detached != nil {
			owned = job.detached.Ranges
			prefix := maintenanceKey(jobAssets, uint64(job.row))
			first, err := v.Seek(prefix)
			if err != nil && err != io.EOF {
				return false, err
			}
			if first.Space == prefix.Space && first.Owner == prefix.Owner && first.Seq == prefix.Seq {
				asset = first.Key
				owned = nil
				if err := readJSON(v, asset, &owned); err != nil {
					return false, err
				}
			}
		}
		start := p.Owned
		for ; p.Owned < uint64(len(owned)); p.Owned++ {
			if job.detached != nil && p.Owned-start == pruneDecision {
				return false, c.SaveProgram(p)
			}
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
		if asset != (paged.Key{}) {
			c.Ordinal++
			p.Owned = 0
			if err := c.SaveProgram(p); err != nil {
				return false, err
			}
			return false, t.Batch().Delete(asset)
		}
		c.Phase = expireRow
		return false, c.SaveProgram(p)
	case expireRow:
		c.Ordinal++
		r.Removed++
		c.Phase = expireAttempts
		if err := c.SaveProgram(expireProgram{Job: p.Job + 1}); err != nil {
			return false, err
		}
		if job.detached != nil && phase != pruneReferences {
			return false, t.Batch().Delete(store.DetachedJob(job.row))
		}
		if phase == pruneReferences {
			if err := t.RestoreJobFinish(job.row, job.finished); err != nil {
				return false, err
			}
		}
		return false, t.PruneRow(store.Jobs, job.row)
	}
	return false, paged.ErrCorrupt
}

func eligibleRow(v *paged.View, row int64, cutoff time.Time, names func() (jobNames, error), family string, detached bool) (*pagedJob, bool, error) {
	// The finish cell is null for live jobs and eight bytes otherwise.
	// Follow the row directly only for candidates past the cutoff.
	if detached {
		var finished bytes.Buffer
		if err := v.Copy(store.Column(store.Jobs, row, "finished"), &finished); err != nil {
			return nil, false, err
		}
		if finished.Len() == 0 {
			return nil, false, nil
		}
		if finished.Len() != 8 {
			return nil, false, paged.ErrCorrupt
		}
		if int64(binary.LittleEndian.Uint64(finished.Bytes())) >= cutoff.UnixNano() {
			return nil, false, nil
		}
	}
	key, err := store.LiveJobData(v, row)
	if err != nil {
		return nil, false, err
	}
	j := new(pagedJob)
	if err := readJSON(v, key, j); err != nil {
		return nil, false, err
	}
	parent := false
	if j.Parent != "" && j.Parent != family {
		if _, err := store.PagedData(v, store.Jobs, j.Parent); err == nil {
			parent = true
		} else if !errors.Is(err, paged.ErrMissing) {
			return nil, false, err
		}
	}
	if !expiredJob(&j.Job, cutoff, func(string) bool { return false }, parent) {
		return j, false, nil
	}
	named, err := names()
	target := j.ID
	if detached {
		target = linkDigest(target)
	}
	if err != nil || named[target] {
		return j, false, err
	}
	released := true
	err = store.LookupRows(v, store.Attempts, "job", j.ID, func(n int64) error {
		a, err := attemptRow(v, n)
		if err != nil {
			return err
		}
		if detached && a.KeptRef != 0 && a.Deletion == nil {
			a.Deletion, err = store.SeedAttemptDeletion(v, n)
			if err != nil {
				return err
			}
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

// attemptRow reads an attempt's control record, which holds everything
// expiry decides on. It does not restore a migrated attempt from its source
// slots: expireAttemptStep removes those first, and a removal that a
// decision's budget cut short is read again when the next one resumes it.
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
	return a, readWorkerJSON(v, data, &a)
}

// Resume clears the job's pause pointer. Its ledger still owns the
// streamed reason until detachment. Several pieces may share one reason.
func ledgerPause(v *paged.View, row int64) (uint64, error) {
	key := store.Column(store.Ledger, row, "data")
	record, err := v.Seek(key)
	if err != nil {
		return 0, err
	}
	if record.Key != key {
		return 0, paged.ErrMissing
	}
	// Native ledger entries are bounded by encodeControl. Larger
	// imported entries predate external reasons.
	if record.Size > paged.PageSize {
		return 0, nil
	}
	var entry store.PagedLedger
	if err := readJSON(v, key, &entry); err != nil {
		return 0, err
	}
	return entry.PauseRef, nil
}

func expireLedgerStep(v *paged.View, t *store.PagedTx, row int64) error {
	ref, err := ledgerPause(v, row)
	if err != nil {
		return err
	}
	if ref != 0 && ref < 1<<63 {
		pause := paged.Key{Space: paged.Pause, Owner: ref}
		found, err := v.Seek(pause)
		if err != nil && err != io.EOF {
			return err
		}
		if found.Key == pause {
			return t.Batch().Delete(pause)
		}
	}
	return t.PruneRow(store.Ledger, row)
}

// expireAttemptStep removes one record of an attempt row: first its log
// cursor, then, one key per step, the records a migrated attempt alone owns
// (keyed by its source row), then the row.
func expireAttemptStep(v *paged.View, t *store.PagedTx, row int64, detached bool) error {
	owner := store.Column(store.Attempts, row, "data").Seq
	var id bytes.Buffer
	if err := store.CopyColumn(v, store.Attempts, row, "id", &id); err != nil {
		return err
	}
	keys := []paged.Key{workerKey(workerLog, id.String()+"/combined")}
	if detached {
		keys = append(keys, workerKey(workerLaunch, id.String()),
			workerKey(workerReceipt, completePrefix+id.String()))
	}
	for _, key := range keys {
		found, err := v.Seek(key)
		if err != nil && err != io.EOF {
			return err
		}
		if err == nil && found.Key == key {
			return t.Batch().Delete(key)
		}
	}
	// The control index (slot 0) goes after the source slots it restores from.
	start := paged.Key{Space: paged.Attempt, Owner: owner, Seq: 1}
	if detached {
		// Migrated kept files use slot zero with positive ordinals.
		start.Seq, start.Ordinal = 0, 1
		a, err := attemptRow(v, row)
		if err != nil {
			return err
		}
		if a.KeptFiles != 0 && a.KeptFiles != owner {
			k := paged.Key{Space: paged.Attempt, Owner: a.KeptFiles}
			f, err := v.Seek(k)
			if err != nil && err != io.EOF {
				return err
			}
			if err == nil && f.Space == k.Space && f.Owner == k.Owner {
				return t.Batch().Delete(f.Key)
			}
		}
	}
	found, err := v.Seek(start)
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
func ownedRanges(row int64, migrated, legacy bool) []paged.Key {
	owner := store.Column(store.Jobs, row, "data").Seq
	spaces := []paged.Space{paged.Piece, paged.History}
	// Submission deliveries have an independent row allocator. Only
	// DeleteDelivery owns their keys. An already ordered legacy decision
	// must reproduce its original edits and checksum during recovery.
	if legacy {
		spaces = append(spaces, paged.Fragment, paged.Delivery)
	}
	if migrated {
		spaces = append(spaces, paged.Manifest, paged.Output, paged.Checkpoint, paged.Dependency, paged.Shadow, paged.SharedInput, paged.JobSpec)
	}
	out := make([]paged.Key, len(spaces))
	for i, s := range spaces {
		out[i] = paged.Key{Space: s, Owner: owner}
	}
	return out
}
