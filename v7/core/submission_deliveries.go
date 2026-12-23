package core

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// enqueueSubmissionDeliveries selects receivers in the same transaction
// that commits the job. The obligations survive a restart independently
// of the change log.
func enqueueSubmissionDeliveries(tx *store.Tx, job *store.Job) error {
	project := job.Spec.Project
	prefix := project + "/"
	// "/" precedes "0" in the receiver key's binary order. This range
	// selects only this project's registrations using the primary key.
	return tx.Scan(store.Receivers, "id >= ? AND id < ? ORDER BY id", []any{prefix, project + "0"}, func(id string, data []byte) error {
		var r contract.Receiver
		if err := json.Unmarshal(data, &r); err != nil {
			return err
		}
		if !r.MatchesSubmission(job.Spec.Class) {
			return nil
		}
		name := strings.TrimPrefix(id, prefix)
		delivery := submissionDelivery(job, name)
		return tx.Put(store.SubmissionDeliveries, delivery.Payload.ID, delivery)
	})
}

func submissionDelivery(job *store.Job, name string) contract.SubmissionDelivery {
	project := job.Spec.Project
	event := contract.SubmissionWebhook{
		ID: "job-submission/" + job.ID + "/" + name, Event: contract.EventSubmitted,
		JobID: job.ID, Project: project, Class: job.Spec.Class,
		SubmittedAt: job.Queued.UTC(),
	}
	return contract.SubmissionDelivery{Payload: event, ReceiverName: name}
}

func (q *Queue) SubmissionHeads(_ context.Context, now time.Time) ([]contract.SubmissionDelivery, *contract.SubmissionDelivery, time.Time, error) {
	out, err := q.local().submissionHeads(now)
	return out.heads, out.oldest, out.nextRetry, err
}

type submissionBatch struct {
	heads     []contract.SubmissionDelivery
	oldest    *contract.SubmissionDelivery
	nextRetry time.Time
}

func (q queueView) submissionHeads(now time.Time) (out submissionBatch, err error) {
	err = q.read(func(tx *store.Tx) error {
		out.heads, out.oldest, out.nextRetry, err = tx.SubmissionHeads(now)
		return err
	})
	return
}

func (q *Queue) FailedSubmissions(_ context.Context) (contract.WebhookRetries, error) {
	return q.local().failedSubmissions()
}

func (q queueView) failedSubmissions() (n contract.WebhookRetries, err error) {
	cutoff := q.clock.Now().Add(-contract.WebhookRetention)
	err = q.read(func(tx *store.Tx) error {
		n, err = tx.FailedSubmissions(cutoff)
		return err
	})
	return
}

// RecordSubmissionDelivery removes acknowledged or expired obligations.
// Failure stays with the obligation so attempts also survive a restart.
func (q *Queue) RecordSubmissionDelivery(ctx context.Context, id string, result contract.WebhookOutcome) error {
	return q.write(func(tx *store.Tx) error {
		if result.Settled() {
			return tx.Delete(store.SubmissionDeliveries, id)
		}
		var d contract.SubmissionDelivery
		ok, err := tx.Get(store.SubmissionDeliveries, id, &d)
		if err != nil || !ok {
			return err
		}
		d.Outcome = result
		return tx.Put(store.SubmissionDeliveries, id, d)
	})
}

func (q *Queue) resultRetention() time.Duration {
	if q.cfg.FileRetention == 0 {
		return DefaultFileRetention
	}
	return q.cfg.FileRetention
}

func (q *Queue) CompletionHeads(_ context.Context, now time.Time) ([]contract.CompletionDelivery, time.Time, error) {
	out, err := q.local().completionHeads(now)
	return out.heads, out.nextRetry, err
}

type completionBatch struct {
	heads     []contract.CompletionDelivery
	nextRetry time.Time
}

func (q queueView) completionHeads(now time.Time) (completionBatch, error) {
	retention := q.resultRetention()
	var out completionBatch
	err := q.read(func(tx *store.Tx) error {
		selected, next, err := tx.CompletionHeads(now, retention)
		if err != nil {
			return err
		}
		out.nextRetry = next
		for _, head := range selected {
			job := q.record(&head.Job)
			if job.Next == "" && len(job.Spec.KeepOnFailure) > 0 && q.checkDiagnostics(&head.Job) {
				job.Next, err = retainedAction(tx, contract.AttemptRef{Job: job.ID, Attempt: job.Attempt})
				if err != nil {
					return err
				}
			}
			out.heads = append(out.heads, job.Completion(head.Outcome, head.Job.FinishedAt.Add(min(retention, contract.WebhookRetention))))
		}
		return nil
	})
	return out, err
}

func (q *Queue) FailedCompletions(_ context.Context, now time.Time) (contract.WebhookRetries, error) {
	return q.local().failedCompletions(now)
}

func (q queueView) failedCompletions(now time.Time) (count contract.WebhookRetries, err error) {
	err = q.read(func(tx *store.Tx) error {
		count, err = tx.FailedCompletions(now, q.resultRetention())
		return err
	})
	return
}

func (q *Queue) RecordCompletionDelivery(_ context.Context, id string, result contract.WebhookOutcome) error {
	return q.write(func(tx *store.Tx) error { return tx.RecordCompletion(id, result) })
}
