package myce

import (
	"context"
	"database/sql"
	"slices"
	"sync"
	"time"
)

// A settled job leaves memory after its commit. Its entry stays in a small
// immutable tree so history pages list it without decoding rows, and
// queueRecords keeps its expiry deadlines and relations.
type settledEntry struct {
	ID      string
	Project string
	Queued  time.Time
	After   string // The parent its after: names; cancellation scope reads it.
}

func settledEntryOf(j *Job) settledEntry {
	e := settledEntry{ID: j.ID, Project: j.Spec.Project, Queued: j.Queued}
	if j.Spec.After != nil {
		e.After = j.Spec.After.Job
	}
	return e
}

// q.mu is held by the writer. Readers load the published root.
func (q *Queue) putSettledEntry(id string, e settledEntry) {
	if readGet(q.settledRoot, id) == nil {
		q.settledCount++
	}
	r := &readRecord{value: e}
	r.decoded.Store(true)
	q.settledRoot = readPut(q.settledRoot, id, r)
	q.settledPublished.Store(q.settledRoot)
	q.settledScan.saw(id)
}

func (q *Queue) dropSettledEntry(id string) {
	if readGet(q.settledRoot, id) != nil {
		q.settledCount--
		q.settledRoot = readPut(q.settledRoot, id, nil)
		q.settledPublished.Store(q.settledRoot)
	}
	q.settledScan.saw(id)
}

// retainedCount counts every retained job once: a job that just settled is
// still in memory until its group ends (evictSettled).
func (q *Queue) retainedCount() int {
	n := q.settledCount
	for id := range q.s.Jobs {
		if readGet(q.settledRoot, id) == nil {
			n++
		}
	}
	return n
}

// currentSettledEntries lists the published settled entries.
func (q *Queue) currentSettledEntries() []settledEntry {
	var out []settledEntry
	readWalk(q.settledPublished.Load(), false, func(_ string, r *readRecord) {
		out = append(out, r.value.(settledEntry))
	})
	return out
}

// settledScan indexes, once per open, the settled rows startup left in SQLite.
type settledScan struct {
	done chan struct{} // Closed when the scan ends; nil for a queue never opened.
	err  error
	mu   sync.Mutex
	seen map[string]bool // Rows a commit indexed while the scan ran.
}

func (s *settledScan) saw(id string) {
	s.mu.Lock()
	if s.seen != nil {
		s.seen[id] = true
	}
	s.mu.Unlock()
}

// startSettledScan lists the settled rows and schedules their expiry in the
// background. It reads on its own connection, outside q.mu, and applies small
// batches; a job a commit touched meanwhile keeps the commit's facts.
func (q *Queue) startSettledScan() {
	s := &q.settledScan
	s.done = make(chan struct{})
	s.seen = map[string]bool{}
	go func() {
		defer close(s.done)
		s.err = q.scanSettled(q.shutdownContext)
		s.mu.Lock()
		s.seen = nil
		s.mu.Unlock()
	}()
}

// settledIndex waits for the scan: history pages and expiry need every row.
func (q *Queue) settledIndex(ctx context.Context) error {
	s := &q.settledScan
	if s.done == nil {
		return nil
	}
	select {
	case <-s.done:
		return s.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *Queue) scanSettled(ctx context.Context) error {
	db, err := openUsageReader(q.path)
	if err != nil {
		return err
	}
	defer db.Close()
	var batch []*Job
	apply := func() {
		if len(batch) == 0 {
			return
		}
		q.mu.Lock()
		defer q.mu.Unlock()
		for _, j := range batch {
			q.settledScan.mu.Lock()
			seen := q.settledScan.seen[j.ID]
			q.settledScan.mu.Unlock()
			if seen || q.s.Jobs[j.ID] != nil || readGet(q.settledRoot, j.ID) != nil {
				continue
			}
			q.indexJob(j.ID, j)
			q.putSettledEntry(j.ID, settledEntryOf(j))
		}
		batch = batch[:0]
	}
	err = scanJobRows(ctx, db, func(_ string, _ []byte, j *Job) error {
		batch = append(batch, j)
		if len(batch) == jobExpiryBatch {
			apply()
		}
		return ctx.Err()
	})
	if err != nil {
		return err
	}
	apply()
	return nil
}

// settledRows reads committed rows of settled jobs by ID on the request's
// goroutine. IDs without a row are skipped.
func settledRows(ctx context.Context, db *sql.DB, ids []string) (map[string]*Job, error) {
	out := map[string]*Job{}
	for _, id := range ids {
		if _, ok := out[id]; ok {
			continue
		}
		records, err := readQueueRecordsVisit(db, nil, "jobs/"+id)
		if err != nil {
			return nil, err
		}
		if data := records["jobs/"+id]; data != nil {
			if out[id], err = decodeStatusRow(data); err != nil {
				return nil, err
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// addSettledJobs puts the selected settled rows in a status view, with the
// members their cancellation scope reads.
func addSettledJobs(ctx context.Context, db *sql.DB, v *Queue, entries []settledEntry, ids []string) error {
	jobs, err := settledRows(ctx, db, slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return v.s.Jobs[id] != nil }))
	if err != nil {
		return err
	}
	v.s.Jobs = withJobs(v.s.Jobs, jobs)
	scoped := make([]*Job, 0, len(ids))
	for _, id := range ids {
		if j := v.s.Jobs[id]; j != nil {
			scoped = append(scoped, j)
		}
	}
	return addScopeMembers(ctx, db, v, entries, scoped)
}

// addScopeMembers reads the settled members a cancelled job or fan-out
// parent's scope names: its pieces and its after: dependents.
func addScopeMembers(ctx context.Context, db *sql.DB, v *Queue, entries []settledEntry, jobs []*Job) error {
	var members []string
	for _, j := range jobs {
		if j.CancelledAt == nil && j.FanOut == nil {
			continue
		}
		if j.FanOut != nil {
			members = append(members, j.FanOut.Children...)
		}
		for _, e := range entries {
			if e.After == j.ID {
				members = append(members, e.ID)
			}
		}
	}
	members = slices.DeleteFunc(members, func(id string) bool { return v.s.Jobs[id] != nil })
	extra, err := settledRows(ctx, db, members)
	if err != nil {
		return err
	}
	v.s.Jobs = withJobs(v.s.Jobs, extra)
	return nil
}

// withJobs returns a new map: a view's job map can be a shared generation's.
func withJobs(jobs, extra map[string]*Job) map[string]*Job {
	if len(extra) == 0 {
		return jobs
	}
	all := make(map[string]*Job, len(jobs)+len(extra))
	for id, j := range jobs {
		all[id] = j
	}
	for id, j := range extra {
		all[id] = j
	}
	return all
}
