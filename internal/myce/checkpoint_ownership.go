package myce

import (
	"context"
	"errors"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// CheckpointOwners is a projection of committed queue records. Paths are
// relative to the shared checkpoint root, independent of its mount point.
type CheckpointOwners struct {
	AsOf         time.Time                  `json:"as_of"`
	GraceSeconds float64                    `json:"grace_seconds"`
	Jobs         map[string]CheckpointOwner `json:"jobs"`
}

type CheckpointOwner struct {
	JobID      string     `json:"job_id"`
	Project    string     `json:"project,omitempty"`
	Retention  string     `json:"retention"`
	EligibleAt *time.Time `json:"eligible_at,omitempty"`
}

func (q *Queue) checkpointOwners(ctx context.Context) (CheckpointOwners, error) {
	index := q.readIndex(ctx)
	if index == nil || index.capture == nil {
		return CheckpointOwners{}, errors.New("checkpoint ownership snapshot unavailable")
	}
	source := index.capture.source
	grace := q.expiryGrace()
	out := CheckpointOwners{
		AsOf: source.clock.Now(), GraceSeconds: grace.Seconds(),
		Jobs: map[string]CheckpointOwner{},
	}
	if source.fileCheckpoints {
		return out, nil
	}
	add := func(j *Job) {
		if j == nil || j.Attempt == 0 || j.FileTransport && !j.Spec.localFirst() {
			return
		}
		// Read publications can contain rows recorded by another queue member.
		rebased := Job{ID: j.ID, Checkpoint: j.Checkpoint}
		rebaseCheckpoint(q.root, &rebased)
		folder, ok := checkpointRecordFolder(q.root, &rebased)
		if !ok {
			return
		}
		owner := CheckpointOwner{JobID: j.ID, Project: j.Spec.Project, Retention: "protected_until_settled"}
		switch {
		case j.CheckpointExpired != nil:
			owner.Retention = "storage_ops_purge"
			out.Jobs[path.Join(checkpointPurgeDirectory, j.ID)] = owner
			return
		case !mutableJob(j):
			if ended, ok := checkpointEndTime(j); ok {
				due := ended.Add(grace)
				owner.Retention, owner.EligibleAt = "settled_grace", &due
				// A rename can land before the queue receives its receipt.
				if !due.After(out.AsOf) {
					purgeOwner := owner
					purgeOwner.Retention = "storage_ops_purge_unconfirmed"
					out.Jobs[path.Join(checkpointPurgeDirectory, j.ID)] = purgeOwner
				}
			} else {
				owner.Retention = "protected_undated"
			}
		}
		out.Jobs[folder] = owner
	}
	var walkErr error
	walk := func(prefix string, visit func(any)) {
		readWalkPrefix(index.root, prefix, func(key string, record *readRecord) {
			if walkErr != nil {
				return
			}
			if walkErr = ctx.Err(); walkErr != nil {
				return
			}
			var decoded any
			decoded, walkErr = record.decode(key)
			if walkErr == nil {
				visit(decoded)
			}
		})
	}
	walk("jobs/", func(v any) { add(v.(*Job)) })
	walk("submissions/", func(v any) {
		submission := v.(*submissionRecord)
		if submission.Job != nil && readGet(index.root, "jobs/"+submission.Job.ID) == nil {
			add(submission.Job)
		}
	})
	return out, walkErr
}

// CheckpointControlFile recognizes bounded Mycelium bookkeeping files, not
// arbitrary contents of a reserved directory or files with probe-like names.
func CheckpointControlFile(name string, size uint64) bool {
	if name == checkpointShardMarker {
		return size <= uint64(len("v1\n"))
	}
	if alias, ok := strings.CutPrefix(name, deliveryAliases+"/"); ok {
		if size != 0 || len(alias) != 64 {
			return false
		}
		for i := range len(alias) {
			if !lowerHex(alias[i]) {
				return false
			}
		}
		return true
	}
	if strings.Contains(name, "/") || size > uint64(len(storageProbePrefix)+16+1) {
		return false
	}
	if host, ok := strings.CutPrefix(name, ".myce-probe-"); ok {
		return probeHostSuffix(host, "-queue") || probeHostSuffix(host, "-worker")
	}
	if host, ok := strings.CutPrefix(name, ".myce-install-probe-"); ok {
		return probeHostSuffix(host, "-install") ||
			size == 0 && (probeHostSuffix(host, "-install.rename") || probeHostSuffix(host, "-install.renamed"))
	}
	return false
}

func probeHostSuffix(value, suffix string) bool {
	host, ok := strings.CutSuffix(value, suffix)
	if !ok || host == "" {
		return false
	}
	for _, c := range host {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("-._", c)) {
			return false
		}
	}
	return true
}

const checkpointPurgeDirectory = ".myce-expired-checkpoints"

// DefaultCheckpointExpiryGrace is the grace used in legacy ownership reports.
const DefaultCheckpointExpiryGrace = DefaultFileRetention

func WithCheckpointExpiryGrace(grace time.Duration) QueueOption {
	return func(q *Queue) {
		if grace > 0 {
			q.checkpointGrace = grace
		}
	}
}

// Only the job's own folder, flat or in its shard, can ever be named.
func validCheckpointExpiryPath(id, path string) bool {
	if id == "" || strings.ContainsAny(id, `/\:`) || strings.HasPrefix(id, ".") {
		return false
	}
	if path == id {
		return true
	}
	shard := checkpointShard(id)
	return shard != "" && path == shard+"/"+id
}

// checkpointExpirable reports the root-relative folder of a settled job.
// Terminal alone is not enough: undelivered outputs, unreleased attempts and
// parked storage custody keep the job mutable, and an unreleased attempt could
// still write its folder. Terminal jobs never resume (reconcileAttemptReport
// only recovers queued, running or stopping jobs), and retries, fan-out waves
// and resubmissions use new job IDs and folders.
func checkpointExpirable(root string, j *Job) (string, bool) {
	if j == nil || j.FileTransport && !j.Spec.localFirst() || j.CheckpointExpired != nil || j.Attempt == 0 || j.Checkpoint == "" || mutableJob(j) {
		return "", false
	}
	return checkpointRecordFolder(root, j)
}

func checkpointRecordFolder(root string, j *Job) (string, bool) {
	rel, err := filepath.Rel(root, j.Checkpoint)
	if err != nil {
		return "", false
	}
	rel = filepath.ToSlash(rel)
	return rel, validCheckpointExpiryPath(j.ID, rel)
}

// checkpointEndTime is the time the grace period counts from. It is the
// recorded terminal time when present. Some historical terminal paths never
// stamped finished_at; for those it is the latest timestamp anywhere in the
// job's own record: attempt ends, stops and releases, cancellation and ledger
// events, then starts, assignment, waiting and submission. Taking the latest
// of all of them never places the end before any recorded activity. A record
// with no timestamp at all has no basis and is kept.
func checkpointEndTime(j *Job) (time.Time, bool) {
	if j.FinishedAt != nil {
		return *j.FinishedAt, true
	}
	var end time.Time
	at := func(t *time.Time) {
		if t != nil && t.After(end) {
			end = *t
		}
	}
	for i := range j.AttemptHistory {
		at(&j.AttemptHistory[i].EndedAt)
	}
	for i := range j.Copies {
		at(j.Copies[i].StoppedAt)
		at(j.Copies[i].ReleasedAt)
		at(j.Copies[i].StartedAt)
	}
	at(j.CancelledAt)
	if j.Cancellation != nil {
		at(j.Cancellation.AcknowledgedAt)
	}
	for i := range j.LedgerEntries {
		at(&j.LedgerEntries[i].At)
	}
	at(j.StartedAt)
	at(j.AssignedAt)
	at(&j.WaitingSince)
	at(&j.Queued)
	return end, !end.IsZero()
}

func (q *Queue) retainsLegacyCheckpoint(j *Job) bool {
	_, ok := checkpointExpirable(q.root, j)
	return !q.fileCheckpoints && ok
}

func (q *Queue) expiryGrace() time.Duration {
	if q.checkpointGrace > 0 {
		return q.checkpointGrace
	}
	return DefaultCheckpointExpiryGrace
}
