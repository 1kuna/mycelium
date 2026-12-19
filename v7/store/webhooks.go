package store

import (
	"database/sql"
	"encoding/json"
	"errors"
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

// A lane uses a retry range for normal delivery and a digest range for
// backoff invalidated by a new registration. Keep creation time after retry
// so the never-attempted range can seek directly to its oldest live row.
type webhookLane struct {
	table, index, keys, created, retry, digest, tie, filter string
	args, filterArgs                                        []any
}

func (l webhookLane) seekQueries() (head, next string) {
	pick := func(index, where string) string {
		return "SELECT rowid AS candidate, " + l.created + " AS created, " + l.tie + " AS tie FROM " +
			l.table + " INDEXED BY " + l.index + index + " WHERE " + l.keys + " AND " + where +
			" AND " + l.created + " > :cutoff" + l.filter + " ORDER BY " + l.created + ", " + l.tie + " LIMIT 1"
	}
	choices := []string{
		pick("_retry", l.retry+" IS NULL"),
		pick("_retry", l.retry+" <= :now"),
		pick("_digest", l.digest+" < :digest AND "+l.retry+" > :now"),
		pick("_digest", l.digest+" > :digest AND "+l.retry+" > :now"),
	}
	for i, choice := range choices {
		choices[i] = "SELECT * FROM (" + choice + ")"
	}
	head = "SELECT candidate FROM (" + strings.Join(choices, " UNION ALL ") + ") ORDER BY created, tie LIMIT 1"
	// A retry for an expired or unsettled row can wake the sender early.
	// Taking the first future index entry avoids walking ineligible rows.
	next = "SELECT " + l.retry + " FROM " + l.table + " INDEXED BY " + l.index + "_retry WHERE " +
		l.keys + " AND " + l.retry + " > :now ORDER BY " + l.retry + " LIMIT 1"
	return head, next
}

func (t *Tx) webhookHead(l webhookLane, now, cutoff time.Time, digest string) (int64, time.Time, error) {
	head, next := l.seekQueries()
	args := append(l.args, sql.Named("now", webhookTimeKey(now)))
	var row int64
	headArgs := append(args, sql.Named("cutoff", webhookTimeKey(cutoff)), sql.Named("digest", digest))
	err := t.tx.QueryRow(head, append(headArgs, l.filterArgs...)...).Scan(&row)
	if !errors.Is(err, sql.ErrNoRows) {
		return row, time.Time{}, err
	}
	var retry string
	err = t.tx.QueryRow(next, args...).Scan(&retry)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, time.Time{}, nil
	}
	if err != nil {
		return 0, time.Time{}, err
	}
	at, err := time.Parse(time.RFC3339Nano, retry+"Z")
	return 0, at, err
}

const submissionDigest = "coalesce(json_extract(data, '$.outcome.receiver'), '')"

func submissionLane(target, class string) webhookLane {
	lane := webhookLane{
		table: SubmissionDeliveries, index: "submission_delivery_target", keys: submissionTarget + " = :target",
		created: submissionTime, retry: submissionRetry, digest: submissionDigest, tie: "rowid",
		args: []any{sql.Named("target", target)},
	}
	if class != "" {
		lane.index = "submission_delivery_class"
		lane.keys += " AND " + submissionClass + " = :class"
		lane.args = append(lane.args, sql.Named("class", class))
	}
	return lane
}

func webhookIndexes(table, name, keys, retry, created, tie, digest, partial string) []string {
	return []string{
		"CREATE INDEX IF NOT EXISTS " + name + "_retry ON " + table + "(" + keys + ", " + retry + ", " + created + tie + ")" + partial,
		"CREATE INDEX IF NOT EXISTS " + name + "_digest ON " + table + "(" + keys + ", " + digest + ", " + retry + ", " + created + tie + ")" + partial,
	}
}

func submissionDeliveryIndexes() []string {
	indexes := []string{
		"DROP INDEX IF EXISTS submission_delivery_target",
		"DROP INDEX IF EXISTS submission_delivery_class",
		"CREATE INDEX IF NOT EXISTS submission_delivery_time ON " + SubmissionDeliveries + "(" + submissionTime + ")",
		"CREATE INDEX IF NOT EXISTS submission_delivery_failed ON " + SubmissionDeliveries + "(" + submissionTime + ") WHERE " + submissionFailed,
	}
	indexes = append(indexes, webhookIndexes(SubmissionDeliveries, "submission_delivery_target", submissionTarget, submissionRetry, submissionTime, "", submissionDigest, "")...)
	return append(indexes, webhookIndexes(SubmissionDeliveries, "submission_delivery_class", submissionTarget+", "+submissionClass, submissionRetry, submissionTime, "", submissionDigest, "")...)
}

// SubmissionHeads returns the oldest due obligation per matching receiver,
// the oldest row for expiry, and the next wake for receivers with no due work.
func (t *Tx) SubmissionHeads(now time.Time) ([]contract.SubmissionDelivery, *contract.SubmissionDelivery, time.Time, error) {
	var heads []contract.SubmissionDelivery
	var nextRetry time.Time
	cutoff := now.Add(-contract.WebhookRetention)
	err := t.Scan(Receivers, "json_extract(data, '$.event') = ?", []any{contract.EventSubmitted}, func(id string, data []byte) error {
		var r contract.Receiver
		if err := json.Unmarshal(data, &r); err != nil {
			return err
		}
		row, retry, err := t.webhookHead(submissionLane(id, r.Class), now, cutoff, r.Digest())
		if err != nil {
			return err
		}
		nextRetry = earlierWebhookTime(nextRetry, retry)
		if row == 0 {
			return nil
		}
		if err := t.tx.QueryRow("SELECT data FROM "+SubmissionDeliveries+" WHERE rowid = ?", row).Scan(&data); err != nil {
			return err
		}
		var delivery contract.SubmissionDelivery
		if err := json.Unmarshal(data, &delivery); err != nil {
			return err
		}
		heads = append(heads, delivery)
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

func earlierWebhookTime(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// FailedSubmissions counts failed obligations the current registrations can retry.
func (t *Tx) FailedSubmissions(cutoff time.Time) (contract.WebhookRetries, error) {
	return t.retryCauses(`SELECT d.cause, count(*) FROM (
  SELECT coalesce(json_extract(data, '$.outcome.error'), '') AS cause, `+submissionTarget+` AS target, `+submissionClass+` AS class
		FROM `+SubmissionDeliveries+` WHERE `+submissionFailed+` AND `+submissionTime+` > ?
	) AS d JOIN `+Receivers+` AS r ON r.id = d.target
	WHERE json_extract(r.data, '$.event') = ?
		AND (coalesce(json_extract(r.data, '$.class'), '') = '' OR json_extract(r.data, '$.class') = d.class) GROUP BY d.cause`,
		webhookTimeKey(cutoff), contract.EventSubmitted)
}

func (t *Tx) retryCauses(query string, args ...any) (contract.WebhookRetries, error) {
	rows, err := t.tx.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var causes contract.WebhookRetries
	for rows.Next() {
		var code string
		var count int
		if err := rows.Scan(&code, &count); err != nil {
			return nil, err
		}
		causes.Add(code, count)
	}
	return causes, rows.Err()
}
