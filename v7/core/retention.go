package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// RecordRetention is how long the queue keeps a finished job's records:
// the job, its attempts, logs and ledger, and its observations (Zach,
// 2026-12-14). Learning keeps the learn.State folded from expired
// observations instead of the raw samples.
const RecordRetention = 7 * 24 * time.Hour

// HistoryRetention is how long the commit journal (the change log, its
// events and event receipts) is kept. Nothing reads it except event-stream
// catch-up, which resumes from the oldest commit kept.
const HistoryRetention = 24 * time.Hour

// learnedSetting holds the learn.State folded from expired observations.
const learnedSetting = "core.learned"

// PruneEvery spaces retention passes.
const PruneEvery = 10 * time.Minute

// pruneBatch bounds the rows of one expiry write or lock hold, so a check-in
// waits behind at most one short write.
const pruneBatch = 100

// agedClock tells how old things are, for whatever is deleted by its age. A
// machine whose clock is days ahead would delete everything as it takes over
// (#1176). So time only goes on from what it was known to be, by what has passed
// since. It catches up with this machine's clock when the two are close, and
// after a longer gap once other machines bear the clock out.
type agedClock struct {
	mu   sync.Mutex
	at   time.Time // the time that was known
	seen time.Time // this machine's clock then
	said bool
}

// agedSetting is on disk, since the next leader's clock can be as wrong.
const agedSetting = "core.time"

const clockDoubt = 24 * time.Hour

func (q *Queue) loadAge() error {
	if q.cfg.TimeIsRight == nil {
		return nil
	}
	known, at := false, time.Time{}
	err := q.db.Read(func(tx *store.Tx) (err error) {
		if known, err = tx.Get(store.Settings, agedSetting, &at); err == nil && !known {
			at, err = tx.LastAt()
		}
		return err
	})
	if err == nil && !known {
		_, err = q.db.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, agedSetting, at) })
	}
	q.aged.at, q.aged.seen = at, q.clock.Now()
	return err
}

// agedNow is the time to tell an age by.
func (q *Queue) agedNow() time.Time {
	now := q.clock.Now()
	if q.cfg.TimeIsRight == nil {
		return now
	}
	q.aged.mu.Lock()
	defer q.aged.mu.Unlock()
	at := q.aged.at.Round(0).Add(now.Sub(q.aged.seen))
	if now.Round(0).Sub(at) <= clockDoubt {
		return now
	}
	return at
}

// DeletionTime is agedNow for a pass that deletes. It asks the other machines,
// and notes the time.
func (q *Queue) DeletionTime() (time.Time, error) {
	at := q.agedNow()
	if q.cfg.TimeIsRight == nil {
		return at, nil
	}
	now := q.clock.Now()
	doubt := now.Round(0).Sub(at.Round(0)) > clockDoubt
	if doubt && q.cfg.TimeIsRight() {
		at, doubt = now, false
	}
	q.aged.mu.Lock()
	if doubt && !q.aged.said {
		log.Printf("queue: this computer's clock says %s, and the queue last knew the time as %s. Nothing is deleted for its age by that clock until the queue's home or most computers show the same time", now.UTC().Format(time.DateTime), at.UTC().Format(time.DateTime))
	}
	q.aged.at, q.aged.seen, q.aged.said = at, now, doubt
	q.aged.mu.Unlock()
	_, err := q.db.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, agedSetting, at) })
	return at, err
}

func pastJobRetention(j *store.Job, cutoff time.Time) bool {
	return j.State.Terminal() && j.FinishedAt != nil && j.FinishedAt.Before(cutoff)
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

// PruneRecords runs one retention pass. It touches no
// in-memory queue records except under q.mu, and expiry writes use indexes
// in short transactions: after downtime the backlog is large, and every
// check-in's commit waits for the writer.
func (q *Queue) PruneRecords(ctx context.Context) (err error) {
	now, err := q.DeletionTime()
	if err != nil {
		return err
	}
	db := q.maintenance()
	status := contract.RecordRetentionHealth{State: "pruning_history", Cutoff: now.Add(-RecordRetention)}
	q.publishRetentionStatus(status)
	defer func() {
		status.State, status.LastPass = "idle", q.clock.Now()
		if err != nil {
			status.State = "deferred"
		}
		q.publishRetentionStatus(status)
	}()
	// Drain the receipt backlog in bounded writes, just like the journal below.
	completionCutoff := now.Add(-contract.WebhookRetention)
	for {
		var removed int
		if _, err := db.Write(func(tx *store.Tx) error {
			var err error
			removed, err = tx.ExpireCompletions(completionCutoff, pruneBatch)
			return err
		}); err != nil {
			return err
		}
		if removed < pruneBatch {
			break
		}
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
	if err := q.privateLogs.prune(ctx, db); err != nil {
		return err
	}
	if err := q.pruneCapacity(db, now); err != nil {
		return err
	}
	if err := q.foldObservations(db, status.Cutoff); err != nil {
		return err
	}
	for {
		var removed int64
		if _, err := db.Write(func(tx *store.Tx) (err error) {
			removed, err = tx.PruneSettledDeletions(status.Cutoff, pruneBatch)
			return err
		}); err != nil {
			return err
		}
		if removed < pruneBatch {
			break
		}
	}
	return q.expireJobs(db, &status)
}

// privateLogCleanup removes output stored by earlier releases, once per queue
// process. Remove this cleanup on Jan 5, 2027, after the Dec 28 release has had
// a full record retention window.
type privateLogCleanup struct {
	mu   sync.Mutex
	done bool
}

func (c *privateLogCleanup) prune(ctx context.Context, db pruningStore) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var jobs []string
	if err := db.Read(func(tx *store.Tx) error {
		return tx.Scan(store.Jobs, `json_extract(data, '$.spec.logs') = 'none'
			AND EXISTS (SELECT 1 FROM logs WHERE logs.job = jobs.id)`, nil, func(id string, _ []byte) error {
			jobs = append(jobs, id)
			return ctx.Err()
		})
	}); err != nil {
		return err
	}
	for _, id := range jobs {
		for {
			var removed int64
			if _, err := db.Write(func(tx *store.Tx) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				// Job retention can remove the job after the read snapshot.
				var err error
				removed, err = tx.Expire(store.Logs, `n IN (
					SELECT n FROM logs WHERE job = ?1 AND EXISTS (
						SELECT 1 FROM jobs WHERE id = ?1 AND json_extract(data, '$.spec.logs') = 'none'
					) LIMIT ?2)`, id, pruneBatch)
				return err
			}); err != nil {
				return err
			}
			if removed < pruneBatch {
				break
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.done = true
	return nil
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
		if len(picked) == 0 {
			q.mu.Unlock()
			return nil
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
		next.Fold(batch, func(job string) bool { return live[job] })
		if _, err := db.Write(func(tx *store.Tx) error {
			var rows []any
			i, k := 0, 0
			// Positions refer to the entire row order, including newer rows
			// interleaved with older ones. Stop at the last selected position.
			through := picked[len(picked)-1] + 1
			if err := tx.Scan(store.Observations, "n > 0 ORDER BY n LIMIT ?", []any{through}, func(n string, data []byte) error {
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
		kept := make([]contract.Observation, 0, len(q.obs)-len(picked))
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
			removed, err := expireFamily(db, j.ID, cutoff)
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
			return expireContent(db)
		}
	}
}

// expireContent removes the inputs and environment files that no job names.
func expireContent(db pruningStore) error {
	var parts [][]string
	err := db.Read(func(tx *store.Tx) (err error) {
		parts, err = tx.UnnamedContent(pruneBatch)
		return err
	})
	for _, part := range parts {
		if err != nil {
			break
		}
		_, err = db.Write(func(tx *store.Tx) error { return tx.ExpireContent(part) })
	}
	return err
}

// expireFamily deletes a job and its pieces in one transaction. It checks
// finish, custody and references again on the write snapshot.
// It returns how many jobs it removed: the whole family or none.
func expireFamily(db pruningStore, id string, cutoff time.Time) (removed int, err error) {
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
		named := map[string]bool{}
		if err := tx.Jobs("live=1", nil, func(j *store.Job) error {
			namedByLive(j, named)
			return nil
		}); err != nil {
			return err
		}
		var pending []*store.Attempt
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
				if nothingStaged(a) || a.Deletion != nil && a.Deletion.Verified {
					return nil
				}
				private, err := privateDeletionExpected(tx, j.Spec, a)
				if private {
					pending = append(pending, a)
				}
				return err
			})
			if errors.Is(err, errFirst) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		// Transfer the remaining obligations in the same write that
		// deletes the attempt rows. Check-in sees one record or the other.
		for _, a := range pending {
			member, err := tx.Count(store.Machines, "id=?", a.Machine)
			if err != nil {
				return err
			}
			if member == 0 {
				continue
			}
			release := releaseDirective(a)
			if err := tx.PutExpiredDeletion(a.Ref, store.ExpiredDeletion{
				Machine: a.Machine, ResultAccepted: release.ResultAccepted, ResultAbandoned: release.ResultAbandoned,
			}); err != nil {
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

var errFirst = errors.New("first row")
