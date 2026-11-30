package myce

import (
	"context"
	"errors"
	"path"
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
