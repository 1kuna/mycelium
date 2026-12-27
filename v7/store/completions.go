package store

import (
	"database/sql"
	"encoding/json"
	"time"

	"mycelium/v7/contract"
)

const (
	CompletionDeliveries = "completion_deliveries"
	completionPending    = "finished IS NOT NULL AND coalesce(json_extract(data, '$.delivered'), 0) = 0"
	completionFailed     = "json_extract(data, '$.failures') > 0"
	completionDigest     = "coalesce(json_extract(data, '$.receiver'), '')"
	supersedesJob        = "json_extract(data, '$.spec.supersedes')"
)

var completionRetry = webhookTime("json_extract(data, '$.retry_at')")

func completionDeliveryIndexes() []string {
	indexes := []string{
		"CREATE INDEX IF NOT EXISTS jobs_supersedes ON jobs(" + supersedesJob + ") WHERE " + supersedesJob + " IS NOT NULL",
		"CREATE INDEX IF NOT EXISTS completion_delivery_expiry ON " + CompletionDeliveries + "(finished, id) WHERE finished IS NOT NULL",
		"CREATE INDEX IF NOT EXISTS completion_delivery_failed ON " + CompletionDeliveries + "(finished) WHERE " + completionPending + " AND " + completionFailed,
	}
	return append(indexes, webhookIndexes(CompletionDeliveries, "completion_delivery", "target", completionRetry, "finished", ", id",
		completionDigest, " WHERE "+completionPending)...)
}

func (t *Tx) updateCompletionJob(j *Job) error {
	if j.Notify == "" || j.Parent != "" {
		return nil
	}
	var old contract.WebhookOutcome
	ok, err := t.Get(CompletionDeliveries, j.ID, &old)
	if err != nil || !ok && !j.State.Terminal() {
		return err
	}
	return t.putCompletion(j, old)
}

func (t *Tx) putCompletion(j *Job, result contract.WebhookOutcome) error {
	var finished any
	if j.State.Terminal() && j.FinishedAt != nil {
		finished = webhookTimeKey(*j.FinishedAt)
	}
	return t.Put(CompletionDeliveries, j.ID, result, j.Spec.Project+"/"+j.Notify, finished)
}

// RecordCompletion changes only this job's outcome, leaving all other
// obligations untouched. The delivered row drops out of the pending indexes.
func (t *Tx) RecordCompletion(id string, result contract.WebhookOutcome) error {
	j, err := t.Job(id)
	if err != nil || j == nil || j.Notify == "" || j.Parent != "" {
		return err
	}
	return t.putCompletion(j, result)
}

func completionLane(target string, supersedesCutoff time.Time) webhookLane {
	return webhookLane{
		table: CompletionDeliveries, index: "completion_delivery",
		keys:    "target = :target AND " + completionPending,
		created: "finished", retry: completionRetry, digest: completionDigest, tie: "id",
		filter: " AND " + completionNotSuperseded + ` AND EXISTS (
			SELECT 1 FROM jobs AS parent
			WHERE parent.id = completion_deliveries.id AND (
				json_extract(parent.data, '$.state') = 'succeeded' OR NOT EXISTS (
					SELECT 1 FROM json_each(parent.data, '$.children') AS child
					CROSS JOIN jobs AS piece ON piece.id = child.value WHERE piece.live = 1
				)
			)
		)`,
		args:       []any{sql.Named("target", target)},
		filterArgs: []any{sql.Named("supersedes_cutoff", supersedesCutoff.UnixNano())},
	}
}

// Both IDs are strings. Remove the column's TEXT affinity so SQLite can
// seek the JSON expression index instead of scanning every retained job.
const completionNotSuperseded = `NOT EXISTS (SELECT 1 FROM jobs
	WHERE ` + supersedesJob + ` = +completion_deliveries.id AND (live = 1 OR finished >= :supersedes_cutoff))`

// CompletionSuperseded uses the same indexed replacement lookup as delivery.
func (t *Tx) CompletionSuperseded(id string, cutoff time.Time) (bool, error) {
	var found bool
	err := t.tx.QueryRow("SELECT EXISTS (SELECT 1 FROM jobs WHERE "+supersedesJob+" = ? AND (live = 1 OR finished >= ?))", id, cutoff.UnixNano()).Scan(&found)
	return found, err
}

type CompletionHead struct {
	Job     Job
	Outcome contract.WebhookOutcome
}

// Seek to the next distinct target in the pending index. SELECT DISTINCT
// would advance through every row in each target's backlog.
const completionLanes = `WITH RECURSIVE lanes(target) AS (
	SELECT (SELECT target FROM completion_deliveries INDEXED BY completion_delivery_retry
		WHERE ` + completionPending + ` ORDER BY target LIMIT 1)
	UNION ALL
	SELECT (SELECT d.target FROM completion_deliveries AS d INDEXED BY completion_delivery_retry
		WHERE ` + completionPending + ` AND d.target > lanes.target ORDER BY d.target LIMIT 1)
	FROM lanes WHERE lanes.target IS NOT NULL
) SELECT target FROM lanes WHERE target IS NOT NULL`

func (t *Tx) CompletionHeads(now time.Time, retention time.Duration) ([]CompletionHead, time.Time, error) {
	rows, err := t.tx.Query(completionLanes)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer rows.Close()
	var heads []CompletionHead
	var next time.Time
	for rows.Next() {
		var target string
		if err := rows.Scan(&target); err != nil {
			return nil, next, err
		}
		var recv contract.Receiver
		if _, err := t.Get(Receivers, target, &recv); err != nil {
			return nil, next, err
		}
		if recv.Event == contract.EventSubmitted {
			recv = contract.Receiver{}
		}
		lane := completionLane(target, now.Add(-max(retention, contract.WebhookRetention)))
		row, retry, err := t.webhookHead(lane, now, now.Add(-min(retention, contract.WebhookRetention)), recv.Digest())
		if err != nil {
			return nil, next, err
		}
		next = earlierWebhookTime(next, retry)
		if row == 0 {
			continue
		}
		rawOutcome, err := t.row(CompletionDeliveries, "rowid = ?", row)
		if err != nil {
			return nil, next, err
		}
		rawJob, err := t.row(Jobs, "id = (SELECT id FROM completion_deliveries WHERE rowid = ?)", row)
		if err != nil {
			return nil, next, err
		}
		var head CompletionHead
		j, err := t.DecodeJob(rawJob)
		if err != nil {
			return nil, next, err
		}
		head.Job = *j
		if err := json.Unmarshal(rawOutcome, &head.Outcome); err != nil {
			return nil, next, err
		}
		heads = append(heads, head)
	}
	return heads, next, rows.Err()
}

func (t *Tx) FailedCompletions(now time.Time, retention time.Duration) (contract.WebhookRetries, error) {
	return t.retryCauses("SELECT coalesce(json_extract(data, '$.error'), ''), count(*) FROM "+CompletionDeliveries+" WHERE "+completionPending+
		" AND "+completionFailed+" AND finished > :cutoff AND "+completionNotSuperseded+" GROUP BY 1",
		sql.Named("cutoff", webhookTimeKey(now.Add(-min(retention, contract.WebhookRetention)))),
		sql.Named("supersedes_cutoff", now.Add(-max(retention, contract.WebhookRetention)).UnixNano()))
}

// RetainsCompletion protects receipts for reopened jobs and completions
// still within the webhook window.
func (t *Tx) RetainsCompletion(id string, cutoff time.Time) (bool, error) {
	var retained bool
	err := t.tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM completion_deliveries
		WHERE id=? AND (finished IS NULL OR finished>?))`, id, webhookTimeKey(cutoff)).Scan(&retained)
	return retained, err
}

// ExpireCompletions prunes the durable receipts after the full webhook
// window, even when configured result retention is shorter.
func (t *Tx) ExpireCompletions(cutoff time.Time, limit int) (int, error) {
	var ids []string
	if err := t.Scan(CompletionDeliveries, "finished <= ? ORDER BY finished,id LIMIT ?", []any{webhookTimeKey(cutoff), limit}, func(id string, _ []byte) error {
		ids = append(ids, id)
		return nil
	}); err != nil {
		return 0, err
	}
	for _, id := range ids {
		if err := t.Delete(CompletionDeliveries, id); err != nil {
			return 0, err
		}
	}
	return len(ids), nil
}
