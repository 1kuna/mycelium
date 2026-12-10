package core

import (
	"context"
	"encoding/json"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// enqueueSubmissionDeliveries selects receivers in the same transaction
// that commits the job. The obligations survive job and change-log retention.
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
			JobID: job.ID, Key: job.Spec.SubmissionKey, Project: project, Class: job.Spec.Class,
			SubmittedAt: job.Queued,
		}
		return tx.Put(store.SubmissionDeliveries, event.ID, contract.SubmissionDelivery{Payload: event, ReceiverName: name})
	})
}

func (q *Queue) PendingSubmissions(ctx context.Context) ([]contract.SubmissionDelivery, error) {
	var pending []contract.SubmissionDelivery
	err := q.db.Read(func(tx *store.Tx) error {
		return tx.Scan(store.SubmissionDeliveries, "1 ORDER BY rowid", nil, func(_ string, data []byte) error {
			var d contract.SubmissionDelivery
			if err := json.Unmarshal(data, &d); err != nil {
				return err
			}
			pending = append(pending, d)
			return nil
		})
	})
	return pending, err
}

// RecordSubmissionDelivery acknowledges success by removing the obligation.
// Failure stays with the obligation so attempts also survive a restart.
func (q *Queue) RecordSubmissionDelivery(ctx context.Context, id string, result contract.WebhookOutcome) error {
	return q.write(func(tx *store.Tx) error {
		if result.Delivered {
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
