//go:build queuecore

package myce

import (
	"database/sql"
	"encoding/json"
	"errors"

	core "mycelium/internal/queue"
)

type coreTx = core.Tx[coreRecord]

func coreJobInTx(tx *coreTx, id string) (*Job, error) {
	key := coreJobKey(id)
	if record, revision := tx.Get(key); revision != 0 {
		if record == nil {
			return nil, nil
		}
		return record.job, nil
	}
	data, err := tx.ReadLocal("jobs/" + id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	j, err := decodeCoreJob(data)
	if err == nil && j.ID != id {
		err = errors.New("invalid queue job identity")
	}
	return j, err
}

func editCoreJob(tx *coreTx, id string) (*Job, error) {
	key := coreJobKey(id)
	if record := tx.Edit(key); record != nil {
		return record.job, nil
	}
	j, err := coreJobInTx(tx, id)
	if err != nil || j == nil {
		return nil, err
	}
	tx.Set(key, &coreRecord{job: j})
	return tx.Edit(key).job, nil
}

func coreSubmissionInTx(tx *coreTx, digest string) (*submissionRecord, error) {
	key := coreSubmissionKey(digest)
	if record, revision := tx.Get(key); revision != 0 {
		if record == nil {
			return nil, nil
		}
		return record.submission, nil
	}
	data, err := tx.ReadLocal(key.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var record *submissionRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	return record, nil
}

// replayCoreSubmission runs before using a prepared submit. A reservation or
// an existing binding wins even if preparation for a new job failed.
func replayCoreSubmission(tx *coreTx, s Spec, fingerprint, target, jobID string) (*Job, error) {
	if s.SubmissionKey == "" {
		return nil, nil
	}
	digest := submissionDigest(s.Project, s.SubmissionKey)
	record, err := coreSubmissionInTx(tx, digest)
	if err != nil || record == nil {
		return nil, err
	}
	switch record.Kind {
	case submissionExpired:
		return nil, submissionFailure(true)
	case submissionReservation:
		if record.Created == nil {
			return nil, errors.New("submission reservation missing creation time")
		}
		cancelled := *record.Created
		j := &Job{
			ID: jobID, State: "cancelled", Reason: "cancelled before submission", Queued: cancelled,
			CancelledAt: &cancelled, FinishedAt: &cancelled,
			Spec: Spec{AuthoringOrigin: submittedOrigin(s), Project: record.Project, SubmissionKey: record.Key},
		}
		if target != "" {
			return nil, coreCompletionConflict()
		}
		tx.Set(coreJobKey(j.ID), &coreRecord{job: j})
		binding := *record
		binding.Kind, binding.JobID, binding.Fingerprint, binding.CancelledAt = submissionBinding, j.ID, fingerprint, &cancelled
		tx.Set(coreSubmissionKey(digest), &coreRecord{submission: &binding})
		reply := cloneJob(j)
		reply.SubmissionReused = true
		return &reply, nil
	case submissionBinding:
		if record.CancelledAt == nil && record.Fingerprint != fingerprint {
			return nil, submissionFailure(false)
		}
	default:
		return nil, errors.New("invalid submission receipt")
	}
	j, err := coreJobInTx(tx, record.JobID)
	if err != nil {
		return nil, err
	}
	if j == nil {
		j = record.Job
	}
	if j == nil {
		return nil, errors.New("submission binding missing durable answer")
	}
	if target != "" && (j.Completion == nil || j.Completion.WebhookTarget != target) {
		return nil, coreCompletionConflict()
	}
	reply := cloneJob(j)
	reply.SubmissionReused = true
	return &reply, nil
}

func coreCompletionConflict() error {
	return &HTTPError{Status: 409, Code: "completion_target_conflict", Message: "this submission key already belongs to a different completion binding"}
}

// putCoreSubmission records the prepared job, any supersession and its
// stable receipt together. Call after replayCoreSubmission wins no binding.
func putCoreSubmission(tx *coreTx, job *Job, fingerprint string) error {
	if id := job.Spec.Supersedes; id != "" {
		old, err := editCoreJob(tx, id)
		if err != nil {
			return err
		}
		if old == nil {
			return &HTTPError{Status: 404, Code: "job_unknown", Message: "job is unknown"}
		}
		if id == job.ID || old.Spec.Project != job.Spec.Project {
			return &HTTPError{Status: 409, Code: "job_supersedes_invalid", Message: "supersedes must name a different job in the same project"}
		}
		completionState(old).SupersededBy = job.ID
	}
	if job.Spec.SubmissionKey != "" {
		created := tx.Now()
		receipt := &submissionRecord{
			Kind: submissionBinding, Project: job.Spec.Project, Key: job.Spec.SubmissionKey,
			Fingerprint: fingerprint, JobID: job.ID, Created: &created,
		}
		tx.Set(coreSubmissionKey(submissionDigest(receipt.Project, receipt.Key)), &coreRecord{submission: receipt})
	}
	tx.Set(coreJobKey(job.ID), &coreRecord{job: job})
	markCoreJobChange(tx, job)
	return nil
}
