package myce

import (
	"cmp"
	"context"
	"encoding/base64"
	"strings"
)

// Jobs resolve, and settled jobs read, from committed rows on the request
// goroutine, never under q.mu. Live work in the publication keeps its path.

// committedJob resolves id, exact or a unique prefix, to its committed row.
func (q *Queue) committedJob(ctx context.Context, id string) (string, []byte, error) {
	data, err := q.readColdQueueRecord(ctx, "jobs/"+id)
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
	data, err = q.readColdQueueRecord(ctx, "jobs/"+j.ID)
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
	j, err := decodeCommittedJob(ctx, data)
	return full, j, err
}

func liveRecord(index *publishedReadIndex, id string) bool {
	r := readGet(index.root, "jobs/"+id)
	if r == nil || !r.mutable {
		return false
	}
	value, err := r.decode("jobs/" + id)
	return err != nil || !terminal(value.(*Job).State)
}

func decodeCommittedJob(ctx context.Context, data []byte) (*Job, error) {
	if allocation := projectionAllocation(ctx); allocation != nil {
		if err := chargeReadRecord(allocation, "jobs", &readRecord{data: data}); err != nil {
			return nil, err
		}
	}
	return decodeReadJob(data)
}
