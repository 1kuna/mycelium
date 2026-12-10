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
	return tx.Scan(store.Receivers, "id >= ? AND id < ?", []any{prefix, project + "0"}, func(id string, data []byte) error {
		var r contract.Receiver
		if err := json.Unmarshal(data, &r); err != nil {
			return err
		}
		if !r.MatchesSubmission(job.Spec.Class) {
			return nil
		}
		name := strings.TrimPrefix(id, prefix)
		event := contract.SubmissionWebhook{
			ID: "job-submission/" + job.ID + "/" + name, Event: contract.EventSubmitted,
			JobID: job.ID, Project: project, Class: job.Spec.Class,
			SubmittedAt: job.Queued.UTC(),
		}
		return tx.Put(store.SubmissionDeliveries, event.ID, contract.SubmissionDelivery{Payload: event, ReceiverName: name})
	})
}

func (q *Queue) SubmissionHeads(_ context.Context, now time.Time) (heads []contract.SubmissionDelivery, oldest *contract.SubmissionDelivery, nextRetry time.Time, err error) {
	err = q.db.Read(func(tx *store.Tx) error {
		heads, oldest, nextRetry, err = tx.SubmissionHeads(now)
		return err
	})
	return
}

func (q *Queue) FailedSubmissions(_ context.Context) (n int, err error) {
	cutoff := q.clock.Now().Add(-contract.WebhookRetention)
	err = q.db.Read(func(tx *store.Tx) error {
		n, err = tx.FailedSubmissions(cutoff)
		return err
	})
	return
}

// RecordSubmissionDelivery removes acknowledged or expired obligations.
// Failure stays with the obligation so attempts also survive a restart.
func (q *Queue) RecordSubmissionDelivery(ctx context.Context, id string, result contract.WebhookOutcome) error {
	return q.write(func(tx *store.Tx) error {
		if result.Delivered || result.Expired {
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

// WebhookSequence captures the event stream position before the first pass.
func (q *Queue) WebhookSequence() uint64 { return q.db.Seq() }

func (q *Queue) resultRetention() time.Duration {
	if q.cfg.FileRetention == 0 {
		return DefaultFileRetention
	}
	return q.cfg.FileRetention
}

func (q *Queue) CompletionHeads(_ context.Context, now time.Time) ([]contract.CompletionDelivery, time.Time, error) {
	retention := q.resultRetention()
	var heads []contract.CompletionDelivery
	var retry time.Time
	err := q.db.Read(func(tx *store.Tx) error {
		selected, next, err := tx.CompletionHeads(now, retention)
		retry = next
		for _, head := range selected {
			heads = append(heads, contract.CompletionDelivery{
				Job: q.record(&head.Job), Outcome: head.Outcome,
				Expires: head.Job.FinishedAt.Add(min(retention, contract.WebhookRetention)),
			})
		}
		return err
	})
	return heads, retry, err
}

func (q *Queue) FailedCompletions(_ context.Context, now time.Time) (count int, err error) {
	err = q.db.Read(func(tx *store.Tx) error {
		count, err = tx.FailedCompletions(now, q.resultRetention())
		return err
	})
	return
}

func (q *Queue) RecordCompletionDelivery(_ context.Context, id string, result contract.WebhookOutcome) error {
	return q.write(func(tx *store.Tx) error { return tx.RecordCompletion(id, result) })
}
