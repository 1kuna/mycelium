package myce

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Finished job records expire 14 days after they finish (MY-49: the
// orchestrator's slimming choice, changeable on evidence). Files go after 3
// days (MY-47), so by then a record holds only history; 14 days keeps two
// weeks of inspectable failures. No retention setting exists, so this is a
// constant. What stays is a one-line summary per job and everything learned
// from it, in the job_summaries table.
const jobRecordRetention = 14 * 24 * time.Hour

// A due record that is still blocked (files, logs, checkpoints, a dependent
// job) is looked at again after this delay instead of each maintenance pass.
// It only delays expiry of a record that is already past its window.
const jobExpiryRecheck = time.Hour

// Records expired per maintenance pass. Each costs one small row delete in
// the pass's commit (its summary is written before the lock), so a backlog of
// thousands drains within minutes without one long hold of q.mu.
const jobExpiryBatch = 64

// JobSummary is what remains of a job record after expiry.
type JobSummary struct {
	ID              string    `json:"id"`
	Project         string    `json:"project,omitempty"`
	Name            string    `json:"name,omitempty"`
	State           string    `json:"state"`
	FinishedAt      time.Time `json:"finished_at"`
	Host            string    `json:"host,omitempty"`
	DurationSeconds float64   `json:"duration_seconds,omitempty"`
	PeakMemoryGB    float64   `json:"peak_memory_gb,omitempty"`
}

func (s JobSummary) String() string {
	return fmt.Sprintf("%s %s/%s %s finished %s on %s, %.0fs, peak %.2f GB", s.ID, s.Project, s.Name, s.State, s.FinishedAt.UTC().Format(time.RFC3339), s.Host, s.DurationSeconds, s.PeakMemoryGB)
}

type expiredJobRow struct {
	id       string
	finished time.Time
	summary  []byte
}

func summarizeJob(q *Queue, j *Job) JobSummary {
	s := JobSummary{ID: j.ID, Project: j.Spec.Project, Name: j.Spec.Name, State: j.State, Host: j.Machine}
	if m := q.s.Machines[j.Machine]; m != nil {
		s.Host = hostID(m)
	}
	if j.FinishedAt != nil {
		s.FinishedAt = *j.FinishedAt
		if j.StartedAt != nil && j.FinishedAt.After(*j.StartedAt) {
			s.DurationSeconds = j.FinishedAt.Sub(*j.StartedAt).Seconds()
		}
	}
	for _, facts := range j.MemoryAttempts {
		if p := facts.MemoryPeak; p != nil && p.HostGB != nil && validRate(*p.HostGB) {
			s.PeakMemoryGB = max(s.PeakMemoryGB, hostMemoryPeakGB(p))
		}
	}
	return s
}

// expiryBlocked names why a due record must stay. Running, queued and held
// work is never terminal; custody, files, logs, checkpoints, qualification
// and after: parents stay until they no longer hold anything.
func (q *Queue) expiryBlocked(id string, j *Job, now time.Time) bool {
	return j == nil || !terminal(j.State) || mutableJob(j) || j.Pause != nil || j.FinishedAt == nil ||
		recoverableFailedCheckpoint(j) ||
		now.Sub(*j.FinishedAt) < jobRecordRetention ||
		j.Spec.ExtensionCheck != nil || // Native qualification reads the accepted check job.
		q.recordKeepsFiles(id, j) ||
		!q.records.logs.scheduled[id].IsZero() ||
		q.retainsLegacyCheckpoint(j) ||
		len(q.records.dependents[id]) > 0
}

// recordKeepsFiles reports whether the record's file reference rows keep any
// digest. Once its file retention ends they name expired files only, and the
// store sweep frees whatever no other record keeps after the record goes.
func (q *Queue) recordKeepsFiles(id string, j *Job) bool {
	for _, r := range jobFileReferences(j, q.fileReferencePending[id]) {
		if r.kept {
			return true
		}
	}
	return false
}

// pruneJobHistory expires a bounded batch per maintenance pass. Settled rows
// are read and the summaries written outside q.mu; the deletion transaction
// rechecks each record and removes only records unchanged since that read.
func (q *Queue) pruneJobHistory(requestContexts ...context.Context) error {
	ctx := requestContext(requestContexts)
	if q.db == nil {
		return nil
	}
	if err := q.settledIndex(ctx); err != nil {
		return err
	}
	unlock, err := requestObservationLock(ctx, &q.mu)
	if err != nil {
		return err
	}
	if q.records == nil {
		q.rebuildRecords()
	}
	now := q.clock.Now()
	due := q.records.history.dueN(now, jobExpiryBatch)
	// Ownership of each deadline stays here until the deletion commits.
	for _, id := range due {
		q.records.history.set(id, now.Add(jobExpiryRecheck))
	}
	type candidate struct {
		job  *Job
		data []byte // The committed row the decision read.
		row  expiredJobRow
	}
	rows := map[string]candidate{}
	var settled []string
	for _, id := range due {
		if j := q.s.Jobs[id]; j != nil {
			rows[id] = candidate{job: j, data: q.persisted["jobs/"+id]}
		} else {
			settled = append(settled, id)
		}
	}
	unlock()
	for _, id := range settled {
		data, j, err := readCommittedJob(q.committedReader(), id)
		if err != nil {
			return err
		}
		if j != nil {
			rows[id] = candidate{job: j, data: data}
		}
	}
	if unlock, err = requestObservationLock(ctx, &q.mu); err != nil {
		return err
	}
	var candidates []candidate
	var unstamped []string
	for _, id := range due {
		c, ok := rows[id]
		j := c.job
		if ok && terminal(j.State) && j.FinishedAt == nil && !mutableJob(j) {
			// Its window starts now; a restart must not restart it again.
			unstamped = append(unstamped, id)
			continue
		}
		if q.expiryBlocked(id, j, now) {
			if !ok || !terminal(j.State) {
				q.records.history.set(id, time.Time{})
			}
			continue
		}
		c.row = expiredJobRow{id: id, finished: *j.FinishedAt}
		summary := summarizeJob(q, j)
		var err error
		if c.row.summary, err = json.Marshal(summary); err != nil {
			unlock()
			return err
		}
		candidates = append(candidates, c)
	}
	unlock()
	if len(unstamped) > 0 {
		if err := q.updateTransaction(ctx, func() error {
			for _, id := range unstamped {
				if j := q.retainedJob(id); j != nil && q.s.Jobs[id] == j && terminal(j.State) && j.FinishedAt == nil {
					ended := q.clock.Now()
					q.touchJob(id).FinishedAt = &ended
				}
			}
			return nil
		}, true, nil); err != nil {
			return err
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	// Summaries are durable before any record goes. A summary whose record
	// then survives (a recheck failed) answers nothing while the record exists.
	var batch queueWriteBatch
	for i := range candidates {
		row := &candidates[i].row
		batch.add("INSERT INTO job_summaries(id,finished,summary,learned) VALUES(?,?,?,NULL) ON CONFLICT(id) DO UPDATE SET finished=excluded.finished, summary=excluded.summary, learned=NULL", row.id, row.finished.UnixNano(), row.summary)
	}
	if err := q.writeDetachedQueue(ctx, &batch); err != nil {
		return err
	}
	var expired []expiredJobRow
	err = q.updateTransaction(ctx, func() error {
		now := q.clock.Now()
		expired = expired[:0]
		for _, c := range candidates {
			id := c.row.id
			if j := q.retainedJob(id); j == nil || q.s.Jobs[id] != j || !bytes.Equal(q.persisted["jobs/"+id], c.data) || q.expiryBlocked(id, j, now) {
				continue
			}
			c.job = q.s.Jobs[id]
			q.deleteJob(id)

			if digest := q.records.bindings[id]; digest != "" {
				if r := q.touchSubmission(digest); r != nil && r.Kind == submissionBinding {
					r.Job, r.FileCustodyPruned = replayJob(c.job), true
				}
			}
			expired = append(expired, c.row)
		}
		return nil
	}, true, nil)

	if err != nil {
		return err
	}
	// Log rows belong only to the record. Use the same bounded batch as
	// configured log retention.
	for _, row := range expired {
		for {
			complete, e := q.deleteLogBatch(ctx, row.id)
			if e != nil || complete {
				err = errors.Join(err, e)
				break
			}
		}
	}
	return err
}

// replayJob is the keyed answer for an expired record: identity and outcome.
// It drops Copies, so the job flag alone must carry the settled release, or
// the replay reads release-pending forever and reopens its parents' release
// (#2202). Expiry already requires !attemptReleasePending (mutableJob); a
// release still held by a host stays visible through HostReleases by ID.
func replayJob(j *Job) *Job {
	released := j.ReleaseConfirmed || j.Attempt > 0 && !attemptReleasePending(j)
	return &Job{ID: j.ID, Spec: j.Spec, State: j.State, Attempt: j.Attempt, Machine: j.Machine, Queued: j.Queued,
		StartedAt: j.StartedAt, FinishedAt: j.FinishedAt, CancelledAt: j.CancelledAt, Reason: j.Reason, ReleaseConfirmed: released}
}

// Replays saved before #2202 lost ReleaseConfirmed. Every replay came from an
// expiry that required its attempt's release settled (mutableJob has blocked
// on attemptReleasePending since expiry began), and with the record gone no
// confirmation can ever land on it, so it loads as released.
func settleLegacyReplay(record *submissionRecord) {
	if j := record.Job; record.FileCustodyPruned && j != nil && j.Attempt > 0 {
		j.ReleaseConfirmed = true
	}
}

// settleLegacyReplays marks keyed answers that previous releases pruned to a
// replay without saying so. The durable history summary proves the prune;
// old full answers can have RemovedAt without a summary and still own files.
func (q *Queue) settleLegacyReplays() error {
	var unmarked map[string]*submissionRecord
	for _, record := range q.s.Submissions {
		settleLegacyReplay(record)
		if record.Job != nil && record.RemovedAt != nil && !record.FileCustodyPruned && q.s.Jobs[record.JobID] == nil {
			if unmarked == nil {
				unmarked = map[string]*submissionRecord{}
			}
			unmarked[record.JobID] = record
		}
	}
	if len(unmarked) == 0 {
		return nil
	}
	rows, err := q.db.Query("SELECT id FROM job_summaries")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		if record := unmarked[id]; record != nil {
			record.FileCustodyPruned = true
			settleLegacyReplay(record)
		}
	}
	return rows.Err()
}

// expiredJobSummary answers lookups for an expired record. It reads one row
// by primary key and never takes q.mu.
func (q *Queue) expiredJobSummary(ctx context.Context, id string) (*JobSummary, error) {
	if q.db == nil {
		return nil, nil
	}
	var data []byte
	err := q.db.QueryRowContext(ctx, "SELECT summary FROM job_summaries WHERE id=?", id).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var s JobSummary
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// expiredJobError replaces job_unknown for an expired record's exact ID.
func (q *Queue) expiredJobError(ctx context.Context, err error) error {
	var unknown *HTTPError
	if !errors.As(err, &unknown) || unknown.Code != "job_unknown" || unknown.JobID == "" {
		return err
	}
	s, lookup := q.expiredJobSummary(ctx, unknown.JobID)
	if lookup != nil || s == nil {
		return err
	}
	return &HTTPError{Status: 410, Code: "job_expired", JobID: s.ID, Message: "job record expired 14 days after it finished; summary: " + s.String()}
}
