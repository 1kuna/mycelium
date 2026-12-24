package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"slices"
	"strconv"
	"sync"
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

// PruneRecords runs one retention pass. It touches no
// in-memory queue state except under q.mu, and every statement reads only
// the rows it deletes through an index, in short transactions: after
// downtime the backlog is large, and every check-in's commit waits for the
// writer.
func (q *Queue) PruneRecords(context.Context) (err error) {
	db, now := q.maintenance(), q.clock.Now()
	status := contract.RecordRetentionHealth{State: "pruning_history", Cutoff: now.Add(-RecordRetention)}
	q.publishRetentionStatus(status)
	defer func() {
		status.State, status.LastPass = "idle", q.clock.Now()
		if err != nil {
			status.State = "deferred"
		}
		q.publishRetentionStatus(status)
	}()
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
	if err := q.foldObservations(db, status.Cutoff); err != nil {
		return err
	}
	return q.expireJobs(db, &status)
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
func (q *Queue) expireJobs(db pruningStore, status *contract.RecordRetentionHealth) error {
	cutoff := status.Cutoff
	status.State = "retiring"
	if err := q.dropStaleTrials(cutoff); err != nil {
		return err
	}
	q.mu.Lock()
	named := trialJobs(q.trials)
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
				if j.Parent != "" || !pastJobRetention(j, cutoff) || named[j.ID] {
					return nil
				}
				expired = append(expired, j)
				return nil
			})
		}); err != nil {
			return err
		}
		status.JobsExamined += seen
		for _, j := range expired {
			removed, err := expireSQLiteFamily(db, j.ID, cutoff)
			if err != nil {
				return err
			}
			if removed == 0 {
				status.FamiliesDeferred++
			} else {
				status.FamiliesDetached++
				status.JobsDetached += removed
			}
		}
		q.publishRetentionStatus(*status)
		if seen < pruneBatch {
			return nil
		}
	}
}

// The SQLite queue can delete a family in one transaction. Check
// finish, custody and references again on the write snapshot.
// It returns how many jobs it removed: the whole family or none.
func expireSQLiteFamily(db pruningStore, id string, cutoff time.Time) (removed int, err error) {
	_, err = db.Write(func(tx *store.Tx) error {
		root, err := tx.Job(id)
		if err != nil || root == nil || root.Parent != "" {
			return err
		}
		family := []*store.Job{root}
		for _, id := range root.Children {
			child, err := tx.Job(id)
			if err != nil || child == nil || child.Parent != root.ID {
				return err
			}
			family = append(family, child)
		}
		var trials []store.Trial
		if _, err := tx.Get(store.Settings, trialsSetting, &trials); err != nil {
			return err
		}
		named := trialJobs(trials)
		if err := tx.Jobs("live=1", nil, func(j *store.Job) error {
			namedByLive(j, named)
			return nil
		}); err != nil {
			return err
		}
		for _, j := range family {
			if !pastJobRetention(j, cutoff) || named[j.ID] {
				return nil
			}
			retained, err := tx.RetainsCompletion(j.ID, cutoff.Add(RecordRetention-contract.WebhookRetention))
			if err != nil || retained {
				return err
			}
			err = tx.Attempts("job=?", []any{j.ID}, func(a *store.Attempt) error {
				if !expiredAttempt(a, cutoff) {
					return errFirst
				}
				return nil
			})
			if errors.Is(err, errFirst) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		for _, j := range family {
			for _, table := range []string{store.Logs, store.Ledger, store.Attempts} {
				if _, err := tx.Expire(table, "job=?", j.ID); err != nil {
					return err
				}
			}
			if _, err := tx.Expire(store.Jobs, "id=?", j.ID); err != nil {
				return err
			}
			if err := tx.Delete(store.CompletionDeliveries, j.ID); err != nil {
				return err
			}
		}
		removed = len(family)
		if root.Inputs != "" {
			if err := tx.ExpireInputs(root.Inputs); err != nil {
				return err
			}
		}
		if root.Spec.SubmissionKey == "" {
			return nil
		}
		sub, err := tx.Submission(root.Spec.Project, root.Spec.SubmissionKey)
		if err != nil || sub == nil || sub.Job != root.ID {
			return err
		}
		_, err = tx.Expire(store.Submissions, "id=?", store.SubmissionID(sub.Project, sub.Key))
		return err
	})
	return removed, err
}

// ---- Paged projection (members) ----

// Each Prune decision removes one phase's oldest expired rows, at most
// pruneDecision records, so no decision holds the writer for long. The caller
// repeats a phase until a decision removes nothing.
const (
	pruneEvents       = iota // change log, its events and event receipts
	pruneMisses              // capacity misses past contract.CapacityWindow
	_                        // retired independent completion deletion
	_                        // retired live-row expiry
	pruneObservations        // observations, folded into learnedSetting

	_                       // retired live-row expiry
	_                       // retired offline activation
	pruneDetached           // atomically detach whole families, then drain their records
	pruneCheckpointPayloads // reclaim unreachable checkpoint payloads
)

func validPrunePhase(phase uint64) bool {
	return phase == pruneCheckpointPayloads || slices.Contains(pruneOrder[:], phase)
}

// Fold observations while their recipes are still readable. Retire families
// before draining the independent journal and capacity history.
var pruneOrder = [...]uint64{pruneObservations, pruneDetached, pruneEvents, pruneMisses}

// pruneResult is a Prune decision's reply. For phases that walk their
// table, Next is the row to resume from; the pass ends when it is zero.
type pruneResult struct {
	Removed uint64 `json:"removed"`
	Next    uint64 `json:"next,omitempty"`
	batch   *jobExpiry
}

// Foreground requests continue reading their committed reply after releasing
// the writer. Let each finished request admit another expiry publication
// while foreground work is in flight. An idle queue can retire continuously.
type retentionPace struct {
	mu       sync.Mutex
	requests int
	spent    bool
	progress chan struct{}
}

func (p *retentionPace) beginRequest() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests++
}

func (p *retentionPace) endRequest() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests--
	p.spent = false
	if p.progress != nil {
		close(p.progress)
		p.progress = nil
	}
}

func (p *retentionPace) wait(ctx context.Context) error {
	for ctx.Err() == nil {
		p.mu.Lock()
		if p.requests == 0 || !p.spent {
			p.spent = true
			p.mu.Unlock()
			return nil
		}
		if p.progress == nil {
			p.progress = make(chan struct{})
		}
		progress := p.progress
		p.mu.Unlock()
		select {
		case <-progress:
		case <-ctx.Done():
		}
	}
	return ctx.Err()
}

// PruneRecords runs one retention pass as background decisions. The writer
// gives queued foreground work priority, and expiry uses idle turns directly.
func (m *Member) PruneRecords(ctx context.Context) (err error) {
	m.retentionPass.Lock()
	defer m.retentionPass.Unlock()
	now := m.clock.Now()
	status := contract.RecordRetentionHealth{State: "verifying", Cutoff: now.Add(-RecordRetention)}
	m.publishRetentionStatus(status)
	defer func() {
		if err != nil {
			status.State = "deferred"
			log.Printf("queue retention: pass deferred: %v", err)
		} else {
			status.State = "idle"
			status.UnscannedJobs = 0
		}
		status.LastPass = m.clock.Now()
		m.publishRetentionStatus(status)
	}()
	if proofErr := m.confirmRetentionHistory(ctx); proofErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Native families can expire independently. Converted history still
		// requires the existing durable witness for every candidate.
		status.ConversionUnverified = true
		log.Printf("queue retention: conversion history unavailable: %v", proofErr)
	}
	status.State = "retiring"
	m.publishRetentionStatus(status)
	term := m.LeaderTerm()
	// A job must not age into eligibility after the fold has passed its
	// observations. Keep one cutoff through the whole pass.
	for _, phase := range pruneOrder {
		if phase == pruneEvents {
			status.State = "pruning_history"
			status.UnscannedJobs = 0
			m.publishRetentionStatus(status)
		}
		var next uint64
		for {
			event := command.Event{Op: command.Prune, Phase: phase, Ordinal: next}
			switch phase {
			case pruneEvents:
				event.Cutoff = now.Add(-HistoryRetention).UnixNano()
			case pruneDetached, pruneObservations:
				event.Cutoff = now.Add(-RecordRetention).UnixNano()
			case pruneMisses:
				if m.exec.returned {
					event.Cutoff = now.Add(-contract.CapacityWindow).UnixNano()
				}
			}
			var r pruneResult
			err := m.decideEvent(ctx, term, event, nil, &r)
			stale := errors.Is(err, errExpiryBaseMoved)
			if err != nil && !stale {
				return err
			}
			if phase == pruneDetached {
				if x := r.batch; x != nil {
					status.JobsExamined += x.examined
					status.UnscannedJobs = max(0, m.exec.retention.jobCount()-status.JobsExamined+status.JobsDetached)
					status.FamiliesDeferred += len(x.findings) + x.pinned
					if len(x.family) != 0 {
						if stale {
							status.FamiliesDeferred++
						} else {
							status.FamiliesDetached++
							status.JobsDetached += len(x.family)
						}
					}
				}
				m.publishRetentionStatus(status)
			}
			if stale {
				var scan expiryScanMoved
				if errors.As(err, &scan) {
					if next = scan.next; next == 0 {
						break
					}
				}
				continue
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
	return m.reclaimCheckpointPayloads(ctx, term)
}

func (r *pruneResult) emptyScan(value any) bool {
	switch x := value.(type) {
	case *observationFold:
		if len(x.rows) == 0 {
			r.Next = x.next
			return true
		}
	case *jobExpiry:
		if x.cleanup == nil && len(x.family) == 0 && len(x.retire.Jobs) == 0 {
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
	findings []retainedFamily
	examined int
	pinned   int
	family   []int64
	retire   store.DetachingRows
	rows     []detachedJob
	root     detachedJob
	cleanup  *detachedJob
	next     uint64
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
// steps. Expiry uses the control image and reads only its selected rows.
func (a *adminCommand) preparePrune(ctx context.Context, e *executor, base paged.Root) error {
	if a.event.Phase == pruneDetached {
		return a.prepareDetach(ctx, e, base)
	}
	if a.event.Phase == pruneCheckpointPayloads {
		return e.data.ReadDecision(ctx, func(v *paged.View) error {
			if v.Root() != base {
				return paged.ErrBase
			}
			digest, err := checkpointCustodyDigest(v)
			if err == nil && digest != a.event.Digest {
				return errCheckpointCustodyMoved
			}
			return err
		})
	}
	if a.event.Phase != pruneObservations {
		return nil
	}
	return e.data.Read(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return errExpiryBaseMoved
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
		cutoff := a.event.Cutoff
		if cutoff == 0 { // replicated decisions must reproduce the committed roots
			cutoff = f.Clock - int64(24*time.Hour)
		}
		return pruneHead(v, t, c, store.CapacityMisses, cutoff, finish)
	case pruneObservations:
		return a.pruneObservations(t, c, &r, finish)
	case pruneDetached:
		return a.detach(v, t, c, &r, finish)
	case pruneCheckpointPayloads:
		return a.pruneCheckpointPayloads(v, t, c, &r, finish)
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
	at, err := completionFinished(v, row)
	if err != nil || at.IsZero() {
		return completionReopened, err
	}
	if at.After(now.Add(-contract.WebhookRetention)) {
		return completionRetained, nil
	}
	return completionExpired, nil
}

func completionFinished(v *paged.View, row int64) (time.Time, error) {
	finished, err := deliveryColumn(v, store.CompletionDeliveries, row, "finished")
	if err != nil || finished == "" {
		return time.Time{}, err
	}
	return time.Parse(time.RFC3339Nano, finished+"Z")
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
	expireOwned
	expireRow
)

type expireProgram struct {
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

// Only detached rows can enter this program. Each published deletion is
// itself progress, so the next decision can seek the first remaining key.
func cleanupDetached(v *paged.View, t *store.PagedTx, c *paged.Cursor, r *pruneResult, job *detachedJob, finish func() (bool, error)) (bool, error) {
	if c.Ordinal >= pruneDecision {
		return finish()
	}
	switch c.Phase {
	case expireAttempts, expireLogs, expireLedger:
		table := [...]string{expireAttempts: store.Attempts, expireLogs: store.Logs, expireLedger: store.Ledger}[c.Phase]
		first, err := firstRow(v, table, "job", job.ID)
		if err != nil {
			return false, err
		}
		if first == 0 {
			c.Phase++
			return false, nil
		}
		c.Ordinal++
		switch table {
		case store.Attempts:
			return false, expireAttemptStep(v, t, first)
		case store.Ledger:
			return false, expireLedgerStep(v, t, first)
		default:
			return false, t.PruneRow(table, first)
		}
	case expireOwned:
		var p expireProgram
		if err := c.LoadProgram(&p); err != nil {
			return false, err
		}
		owned := job.Ranges
		var asset paged.Key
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
		start := p.Owned
		for ; p.Owned < uint64(len(owned)); p.Owned++ {
			if p.Owned-start == pruneDecision {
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
			if err := c.SaveProgram(expireProgram{}); err != nil {
				return false, err
			}
			return false, t.Batch().Delete(asset)
		}
		c.Phase = expireRow
		return false, nil
	case expireRow:
		r.Removed++
		if err := t.Batch().Delete(store.DetachedJob(job.row)); err != nil {
			return false, err
		}
		return finish()
	}
	return false, paged.ErrCorrupt
}

var liveJobDigest = sha256.Sum256(binary.LittleEndian.AppendUint64(nil, 1))

func eligibleRow(v *paged.View, row int64, cutoff time.Time, names func() (jobNames, error), family string, proof func(*pagedJob, int64, map[int]bool) error) (*pagedJob, bool, error) {
	var finished bytes.Buffer
	if err := v.Copy(store.Column(store.Jobs, row, "finished"), &finished); err != nil && !errors.Is(err, paged.ErrMissing) {
		return nil, false, err
	}
	switch finished.Len() {
	case 8:
		if int64(binary.LittleEndian.Uint64(finished.Bytes())) >= cutoff.UnixNano() {
			return nil, false, nil
		}
	case 0:
		// Live rows usually have no finish cell. A historical terminal
		// job can also lack the cell; use its canonical control.
		key := store.Column(store.Jobs, row, "live")
		live, err := v.Seek(key)
		if err != nil {
			return nil, false, err
		}
		if live.Key == key && live.Digest == liveJobDigest {
			return nil, false, nil
		}
	default:
		return nil, false, uncertainExpiry{"malformed finish index"}
	}
	key, err := store.LiveJobData(v, row)
	if err != nil {
		return nil, false, err
	}
	j := new(pagedJob)
	if err := readJSON(v, key, j); err != nil {
		return nil, false, uncertainExpiry{fmt.Sprintf("unreadable job control: %v", err)}
	}
	id, err := deliveryColumn(v, store.Jobs, row, "id")
	if err != nil {
		return j, false, err
	}
	if j.ID != id {
		return j, false, uncertainExpiry{"control and lookup identities disagree"}
	}
	if !pastJobRetention(&j.Job, cutoff) || j.FinishedAt.IsZero() {
		return j, false, nil
	}
	if j.Parent != family {
		if family == "" {
			// Only the parent can select this piece.
			if _, err := store.PagedData(v, store.Jobs, j.Parent); errors.Is(err, paged.ErrMissing) {
				return j, false, uncertainExpiry{fmt.Sprintf("missing parent %q", j.Parent)}
			} else {
				return j, false, err
			}
		}
		return j, false, uncertainExpiry{fmt.Sprintf("piece %q has different parent %q", id, j.Parent)}
	}
	named, err := names()
	if err != nil || named[linkDigest(j.ID)] {
		return j, false, err
	}
	if data, err := store.PagedData(v, store.CompletionDeliveries, j.ID); err == nil {
		age, err := completionAge(v, store.RowNumber(data), cutoff.Add(RecordRetention))
		if err != nil {
			return j, false, uncertainExpiry{fmt.Sprintf("unreadable completion receipt: %v", err)}
		}
		if age != completionExpired {
			return j, false, nil
		}
	} else if !errors.Is(err, paged.ErrMissing) {
		return j, false, err
	}
	if pipelineTask(&j.Job) {
		for _, lease := range j.Pipeline.Attempts {
			if lease.DeletedAt != nil {
				if !lease.DeletedAt.Before(cutoff) {
					return j, false, nil
				}
				continue
			}
			a, ok, err := readAttemptControl(v, lease.Replica)
			if err != nil {
				return j, false, err
			}
			if ok && !expiredAttempt(&a.Attempt, cutoff) {
				return j, false, nil
			}
		}
	}
	attempts := map[int]bool{}
	err = store.LookupRows(v, store.Attempts, "job", j.ID, func(n int64) error {
		a, err := attemptRow(v, n)
		if err != nil {
			return err
		}
		if a.Ref.Job != id || a.Ref.Attempt <= 0 || attempts[a.Ref.Attempt] {
			return uncertainExpiry{fmt.Sprintf("invalid attempt identity %v", a.Ref)}
		}
		attempts[a.Ref.Attempt] = true
		if a.KeptRef != 0 && a.Deletion == nil {
			a.Deletion, err = store.SeedAttemptDeletion(v, n)
			if err != nil {
				return err
			}
		}
		if !expiredAttempt(&a.Attempt, cutoff) || a.Deletion != nil && a.Deletion.At.IsZero() {
			return errFirst
		}
		return nil
	})
	if errors.Is(err, errFirst) {
		return j, false, nil
	}
	if err != nil {
		return j, false, err
	}
	return j, true, proof(j, row, attempts)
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

func attemptCleanupKeys(id string) [3]paged.Key {
	return [3]paged.Key{
		workerKey(workerLog, id+"/combined"),
		workerKey(workerLaunch, id),
		workerKey(workerReceipt, completePrefix+id),
	}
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
	receiptID := completePrefix + id.String()
	for _, key := range attemptCleanupKeys(id.String()) {
		found, err := v.Seek(key)
		if err != nil && err != io.EOF {
			return err
		}
		if err == nil && found.Key == key {
			return t.Batch().Delete(key)
		}
	}
	legacy, err := store.PagedData(v, "receipts", receiptID)
	if err == nil {
		return t.PruneRow("receipts", store.RowNumber(legacy))
	}
	if !errors.Is(err, paged.ErrMissing) {
		return err
	}
	// The control index (slot 0) goes after the source slots it restores from.
	start := paged.Key{Space: paged.Attempt, Owner: owner, Ordinal: 1}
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
