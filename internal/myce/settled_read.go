package myce

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"strings"
)

// Jobs resolve, and settled jobs read, from committed rows on the request
// goroutine, never under q.mu. Live work in the publication keeps its path.

// committedJob resolves id, exact or a unique prefix, to its committed row.
func (q *Queue) committedJob(ctx context.Context, id string) (string, []byte, error) {
	data, err := q.readCommittedRow(ctx, "jobs/"+id)
	if err != nil || data != nil || len(id) < jobPrefixLength {
		return id, data, err
	}
	// A split row's key is its record key in base64. Whole three-byte groups
	// keep their encoding, so that encoding's range holds every split match.
	key := "jobs/" + id
	split := "fields/" + base64.RawURLEncoding.EncodeToString([]byte(key[:len(key)/3*3]))
	rows, err := q.usageReader.QueryContext(ctx, "SELECT key FROM queue_state WHERE key>=? AND key<? OR key>=? AND key<?", key, key+"\xff", split, split+"\xff")
	if err != nil {
		return "", nil, err
	}
	var matches []*Job
	for rows.Next() {
		var row string
		if err = rows.Scan(&row); err != nil {
			break
		}
		if encoded, ok := strings.CutPrefix(row, "fields/"); ok {
			decoded, _ := base64.RawURLEncoding.DecodeString(strings.Split(encoded, "/")[0])
			row = string(decoded)
		}
		if strings.HasPrefix(row, key) { // FindJob tolerates a split row's repeats
			matches = append(matches, &Job{ID: row[5:]})
		}
	}
	if err = cmp.Or(err, rows.Err(), rows.Close()); err != nil || len(matches) == 0 {
		return "", nil, err
	}
	j, err := FindJob(matches, id)
	if err != nil {
		return "", nil, err
	}
	data, err = q.readCommittedRow(ctx, "jobs/"+j.ID)
	return j.ID, data, err
}

// settledJob is the committed job id names, unless the publication holds it
// as live work, and the ID it resolved to.
func (q *Queue) settledJob(ctx context.Context, id string) (string, *Job, error) {
	index := q.readIndex(ctx)
	if index == nil || index.capture == nil || liveRecord(index, id) {
		return id, nil, nil
	}
	full, data, err := q.committedJob(ctx, id)
	if err != nil || data == nil || liveRecord(index, full) {
		return cmp.Or(full, id), nil, err
	}
	j, err := decodeReadJob(data)
	return full, j, err
}

func liveRecord(index *publishedReadIndex, id string) bool {
	if r := readGet(index.root, "jobs/"+id); r != nil && r.mutable {
		value, err := r.decode("jobs/" + id)
		return err != nil || !terminal(value.(*Job).State)
	}
	return false
}

// readCommittedRow reads one logical record, split rows included, through the
// read-only connection. It never takes q.mu.
func (q *Queue) readCommittedRow(ctx context.Context, key string) ([]byte, error) {
	rows, err := q.usageReader.QueryContext(ctx,
		"SELECT key,data FROM queue_state WHERE key=? OR key GLOB ?", key, fieldPrefix(key)+"*")
	if err != nil {
		return nil, err
	}
	records, err := readQueueRecordRows(rows, nil)
	return records[key], err
}

// readCommittedJob reads and decodes one job's committed row by primary key.
func readCommittedJob(db *sql.DB, id string) ([]byte, *Job, error) {
	records, err := readQueueRecordsVisit(db, nil, "jobs/"+id)
	data := records["jobs/"+id]
	if err != nil || data == nil {
		return nil, nil, err
	}
	full, err := expandJobRecord(data)
	if err != nil {
		return nil, nil, err
	}
	j := &Job{}
	if err := json.Unmarshal(full, j); err != nil {
		return nil, nil, err
	}
	return data, j, nil
}

// committedReader reads committed rows: the read-only connection once open,
// the writer's own before then (startup).
func (q *Queue) committedReader() *sql.DB {
	if q.usageReader != nil {
		return q.usageReader
	}
	return q.db
}

// resolveJobPrefix resolves a unique prefix against committed job rows.
func (q *Queue) resolveJobPrefix(ctx context.Context, id string) (string, error) {
	full, data, err := q.committedJob(ctx, id)
	if err != nil {
		return "", err
	}
	if data == nil {
		_, err = FindJob(nil, id)
		return "", err
	}
	return full, nil
}
