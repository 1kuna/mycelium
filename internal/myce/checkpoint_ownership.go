package myce

import (
	"path/filepath"
	"strings"
	"time"
)

// DefaultCheckpointExpiryGrace is the least retention for legacy local checkpoints.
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
// still write its folder. A failed preparation with a recoverable checkpoint
// also keeps its folder for explicit resume.
func checkpointExpirable(root string, j *Job) (string, bool) {
	if j == nil || j.FileTransport && !j.Spec.localFirst() || j.CheckpointExpired != nil || j.Attempt == 0 || j.Checkpoint == "" ||
		mutableJob(j) || recoverableFailedCheckpoint(j) {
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
