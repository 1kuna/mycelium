package store

import (
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Expression indexes work for existing outbox rows as well as new rows.
const (
	submissionTarget = "(json_extract(data, '$.payload.project') || '/' || json_extract(data, '$.receiver'))"
	submissionClass  = "json_extract(data, '$.payload.class')"
	submittedAt      = "json_extract(data, '$.payload.submitted_at')"
	submissionFailed = "json_extract(data, '$.outcome.failures') > 0"
)

var (
	submissionTime  = webhookTime(submittedAt)
	submissionRetry = webhookTime("json_extract(data, '$.outcome.retry_at')")
)

// Use a UTC sort key without the zone suffix so timestamps with no
// fraction sort before ones with a fraction in the same second. Older
// rows may use offsets. Convert their whole seconds in SQLite and
// append the original fraction, preserving nanoseconds.
func webhookTime(field string) string {
	return `(CASE WHEN substr(` + field + `, -1) = 'Z'
		THEN rtrim(` + field + `, 'Z')
		ELSE strftime('%Y-%m-%dT%H:%M:%S', substr(` + field + `, 1, 19) || substr(` + field + `, -6))
			|| substr(` + field + `, 20, length(` + field + `) - 25)
		END)`
}

func webhookTimeKey(at time.Time) string {
	return strings.TrimSuffix(at.UTC().Format(time.RFC3339Nano), "Z")
}

func submissionDeliveryIndexes() []string {
	return []string{
		"CREATE INDEX IF NOT EXISTS submission_delivery_target ON " + SubmissionDeliveries + "(" + submissionTarget + ")",
		"CREATE INDEX IF NOT EXISTS submission_delivery_class ON " + SubmissionDeliveries + "(" + submissionTarget + ", " + submissionClass + ")",
		"CREATE INDEX IF NOT EXISTS submission_delivery_time ON " + SubmissionDeliveries + "(" + submissionTime + ")",
		"CREATE INDEX IF NOT EXISTS submission_delivery_failed ON " + SubmissionDeliveries + "(" + submissionTime + ") WHERE " + submissionFailed,
	}
}

// SubmissionHeads returns the oldest due obligation per matching receiver,
// the oldest row for expiry, and the earliest retry among receivers with
// no due work. The receiver and class indexes bound each lookup to its lane.
func (t *Tx) SubmissionHeads(now time.Time) ([]contract.SubmissionDelivery, *contract.SubmissionDelivery, time.Time, error) {
	var heads []contract.SubmissionDelivery
	var nextRetry time.Time
	cutoff := webhookTimeKey(now.Add(-contract.WebhookRetention))
	due := webhookTimeKey(now)
	err := t.Scan(Receivers, "json_extract(data, '$.event') = ?", []any{contract.EventSubmitted}, func(id string, data []byte) error {
		var r contract.Receiver
		if err := json.Unmarshal(data, &r); err != nil {
			return err
		}
		index := "submission_delivery_target"
		where := " WHERE " + submissionTarget + " = ? AND " + submissionTime + " > ?"
		args := []any{id, cutoff}
		if r.Class != "" {
			index = "submission_delivery_class"
			where += " AND " + submissionClass + " = ?"
			args = append(args, r.Class)
		}
		from := " FROM " + SubmissionDeliveries + " INDEXED BY " + index + where
		err := t.tx.QueryRow("SELECT data"+from+
			" AND ("+submissionRetry+" IS NULL OR "+submissionRetry+" <= ? OR json_extract(data, '$.outcome.receiver') IS NOT ?)"+
			" ORDER BY rowid LIMIT 1", append(args, due, r.Digest())...).Scan(&data)
		if err == nil {
			var delivery contract.SubmissionDelivery
			if err := json.Unmarshal(data, &delivery); err != nil {
				return err
			}
			heads = append(heads, delivery)
			return nil
		}
		if err != sql.ErrNoRows {
			return err
		}
		// With no due row, every unexpired match has a future retry on
		// the current registration.
		var retry sql.NullString
		if err := t.tx.QueryRow("SELECT min("+submissionRetry+")"+from, args...).Scan(&retry); err != nil {
			return err
		}
		if retry.Valid {
			at, err := time.Parse(time.RFC3339Nano, retry.String+"Z")
			if err != nil {
				return err
			}
			if nextRetry.IsZero() || at.Before(nextRetry) {
				nextRetry = at
			}
		}
		return nil
	})
	if err != nil {
		return nil, nil, time.Time{}, err
	}

	var data []byte
	err = t.tx.QueryRow("SELECT data FROM " + SubmissionDeliveries + " ORDER BY " + submissionTime + " LIMIT 1").Scan(&data)
	if err == sql.ErrNoRows {
		return heads, nil, nextRetry, nil
	}
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	var oldest contract.SubmissionDelivery
	err = json.Unmarshal(data, &oldest)
	return heads, &oldest, nextRetry, err
}

// FailedSubmissions counts failed obligations still inside their retry window.
func (t *Tx) FailedSubmissions(cutoff time.Time) (int, error) {
	return t.Count(SubmissionDeliveries, submissionFailed+" AND "+submissionTime+" > ?", webhookTimeKey(cutoff))
}
