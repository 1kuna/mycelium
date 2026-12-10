package store

import (
	"database/sql"
	"encoding/json"

	"mycelium/v7/contract"
)

// Expression indexes work for existing outbox rows as well as new rows.
const (
	submissionTarget = "(json_extract(data, '$.payload.project') || '/' || json_extract(data, '$.receiver'))"
	submissionClass  = "json_extract(data, '$.payload.class')"
	submittedAt      = "json_extract(data, '$.payload.submitted_at')"
	submissionFailed = "json_extract(data, '$.outcome.failures') > 0"

	// Use a UTC sort key without the zone suffix so timestamps with no
	// fraction sort before ones with a fraction in the same second. Older
	// rows may use offsets. Convert their whole seconds in SQLite and
	// append the original fraction, preserving nanoseconds.
	submissionTime = `(CASE WHEN substr(` + submittedAt + `, -1) = 'Z'
		THEN rtrim(` + submittedAt + `, 'Z')
		ELSE strftime('%Y-%m-%dT%H:%M:%S', substr(` + submittedAt + `, 1, 19) || substr(` + submittedAt + `, -6))
			|| substr(` + submittedAt + `, 20, length(` + submittedAt + `) - 25)
		END)`
)

func submissionDeliveryIndexes() []string {
	return []string{
		"CREATE INDEX IF NOT EXISTS submission_delivery_target ON " + SubmissionDeliveries + "(" + submissionTarget + ")",
		"CREATE INDEX IF NOT EXISTS submission_delivery_class ON " + SubmissionDeliveries + "(" + submissionTarget + ", " + submissionClass + ")",
		"CREATE INDEX IF NOT EXISTS submission_delivery_time ON " + SubmissionDeliveries + "(" + submissionTime + ")",
		"CREATE INDEX IF NOT EXISTS submission_delivery_failed ON " + SubmissionDeliveries + "(" + submissionTime + ") WHERE " + submissionFailed,
	}
}

// SubmissionHeads reads at most one delivery per matching registration
// through the receiver and class indexes, plus the oldest row for expiry.
// An obligation whose registration changed class still has an expiry, and
// won't delay deliveries that match the new class.
func (t *Tx) SubmissionHeads() ([]contract.SubmissionDelivery, *contract.SubmissionDelivery, error) {
	rows, err := t.tx.Query(`SELECT d.data FROM receivers r
		JOIN submission_deliveries d ON d.rowid = CASE
			WHEN coalesce(json_extract(r.data, '$.class'), '') = '' THEN
				(SELECT rowid FROM submission_deliveries WHERE ` + submissionTarget + ` = r.id ORDER BY rowid LIMIT 1)
			ELSE
				(SELECT rowid FROM submission_deliveries WHERE ` + submissionTarget + ` = r.id AND ` + submissionClass + `
				= json_extract(r.data, '$.class') ORDER BY rowid LIMIT 1)
		END
		WHERE json_extract(r.data, '$.event') = 'submitted'`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var heads []contract.SubmissionDelivery
	for rows.Next() {
		var delivery contract.SubmissionDelivery
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, nil, err
		}
		if err := json.Unmarshal(data, &delivery); err != nil {
			return nil, nil, err
		}
		heads = append(heads, delivery)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	var data []byte
	err = t.tx.QueryRow("SELECT data FROM " + SubmissionDeliveries + " ORDER BY " + submissionTime + " LIMIT 1").Scan(&data)
	if err == sql.ErrNoRows {
		return heads, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var oldest contract.SubmissionDelivery
	err = json.Unmarshal(data, &oldest)
	return heads, &oldest, err
}

// FailedSubmissions counts failed obligations still inside their retry window.
func (t *Tx) FailedSubmissions(cutoff string) (int, error) {
	return t.Count(SubmissionDeliveries, submissionFailed+" AND "+submissionTime+" > ?", cutoff)
}
