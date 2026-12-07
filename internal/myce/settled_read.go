package myce

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"reflect"
	"strings"
)

// Settled jobs are read by ID from their committed rows on the request's
// goroutine, with the read-only connection. A settled read takes no queue
// mutex and decodes nothing from the in-memory job tree: the publication only
// says which jobs are live work, and live work keeps the published read path.

// liveRecord reports whether the publication holds id as unsettled work.
func liveRecord(index *publishedReadIndex, id string) bool {
	r := readGet(index.root, "jobs/"+id)
	if r == nil || !r.mutable {
		return false
	}
	value, err := r.decode("jobs/" + id)
	return err != nil || !terminal(value.(*Job).State)
}

// settledRow resolves id, an exact ID or with prefix a unique prefix, to a
// committed job row the publication ctx pins does not hold as live work. A job
// without a committed row, and live work, return an empty ID.
func (q *Queue) settledRow(ctx context.Context, id string, prefix bool) (string, []byte, error) {
	index := q.readIndex(ctx)
	if index == nil || index.capture == nil || q.usageReader == nil || liveRecord(index, id) {
		return "", nil, nil
	}
	full, data, err := q.committedRow(ctx, id, prefix)
	if err != nil || data == nil || full != id && liveRecord(index, full) {
		return "", nil, err
	}
	return full, data, nil
}

// settledJob is settledRow's job, without its ledger.
func (q *Queue) settledJob(ctx context.Context, id string) (*Job, error) {
	_, data, err := q.settledRow(ctx, id, true)
	if err != nil || data == nil {
		return nil, err
	}
	return q.decodeCommittedJob(ctx, data)
}

// committedJob is the committed row of id, an exact ID or a unique prefix, in
// any state; nil without one.
func (q *Queue) committedJob(ctx context.Context, id string) (*Job, error) {
	if q.usageReader == nil {
		return nil, nil
	}
	_, data, err := q.committedRow(ctx, id, true)
	if err != nil || data == nil {
		return nil, err
	}
	return q.decodeCommittedJob(ctx, data)
}

func (q *Queue) decodeCommittedJob(ctx context.Context, data []byte) (*Job, error) {
	if allocation := projectionAllocation(ctx); allocation != nil {
		if err := chargeReadRecord(allocation, "jobs", &readRecord{data: data}); err != nil {
			return nil, err
		}
	}
	return decodeReadJob(data)
}

// committedRow reads one job row by exact ID, else by a unique prefix of at
// least jobPrefixLength characters. An ambiguous prefix is FindJob's refusal.
func (q *Queue) committedRow(ctx context.Context, id string, prefix bool) (string, []byte, error) {
	data, err := q.readColdQueueRecord(ctx, "jobs/"+id)
	if err != nil || data != nil || !prefix || len(id) < jobPrefixLength {
		return id, data, err
	}
	ids, err := q.committedJobPrefix(ctx, id)
	if err != nil || len(ids) == 0 {
		return "", nil, err
	}
	matches := make([]*Job, len(ids))
	for i, match := range ids {
		matches[i] = &Job{ID: match}
	}
	j, err := FindJob(matches, id)
	if err != nil {
		return "", nil, err
	}
	data, err = q.readColdQueueRecord(ctx, "jobs/"+j.ID)
	return j.ID, data, err
}

// committedJobPrefix lists committed job IDs starting with prefix. A split
// row's key is its record key in base64; whole groups of three bytes keep
// their encoding, so that encoding's range holds every split candidate.
func (q *Queue) committedJobPrefix(ctx context.Context, prefix string) ([]string, error) {
	key := "jobs/" + prefix
	stable := "fields/" + base64.RawURLEncoding.EncodeToString([]byte(key[:len(key)/3*3]))
	rows, err := q.usageReader.QueryContext(ctx, "SELECT key FROM queue_state WHERE key>=? AND key<? OR key>=? AND key<?", key, keyRangeEnd(key), stable, keyRangeEnd(stable))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	seen := map[string]bool{}
	var ids []string
	for rows.Next() {
		var found string
		if err := rows.Scan(&found); err != nil {
			return nil, err
		}
		record, ok := committedRecordKey(found)
		if id, match := strings.CutPrefix(record, key); ok && match && !seen[record] {
			seen[record] = true
			ids = append(ids, prefix+id)
		}
	}
	return ids, rows.Err()
}

// keyRangeEnd is the least key after every key starting with prefix.
func keyRangeEnd(prefix string) string {
	return prefix[:len(prefix)-1] + string(prefix[len(prefix)-1]+1)
}

// committedRecordKey is the record a physical queue_state row belongs to.
func committedRecordKey(key string) (string, bool) {
	encoded, ok := strings.CutPrefix(key, "fields/")
	if !ok {
		return key, true
	}
	encoded, _, _ = strings.Cut(encoded, "/")
	record, err := base64.RawURLEncoding.DecodeString(encoded)
	return string(record), err == nil
}

// settledLedger decodes only the ledger of a committed job row.
func settledLedger(ctx context.Context, data []byte) (*JobLedgerInfo, []JobLedgerEntry, error) {
	data, err := expandJobRecord(data)
	if err != nil {
		return nil, nil, err
	}
	start, end := readJobLedgerSpan(data, 1)
	if allocation := projectionAllocation(ctx); allocation != nil && end > start {
		value := bytes.TrimSuffix(bytes.TrimPrefix(bytes.TrimPrefix(data[start:end], []byte(",")), []byte(`"ledger_entries":`)), []byte(","))
		cost, err := jsonAllocationCost(value, reflect.TypeFor[[]JobLedgerEntry](), allocation.limit-allocation.held)
		if err != nil || !allocation.charge(cost) {
			return nil, nil, projectionRefusal(allocation.limit - allocation.held)
		}
	}
	var wire struct {
		Ledger        *JobLedgerInfo   `json:"ledger"`
		LedgerEntries []JobLedgerEntry `json:"ledger_entries"`
	}
	return wire.Ledger, wire.LedgerEntries, json.Unmarshal(data, &wire)
}

// settledFanOut loads what a settled fan-out parent's cancellation scope
// reads: its pieces and waves by ID, the jobs and keyed answers registered
// after any of them, and those members' own, transitively. Dependents name
// their producer in spec.after, so only rows holding that key are decoded.
func (q *Queue) settledFanOut(ctx context.Context, parent *Job) (map[string]*Job, map[string]*submissionRecord, error) {
	rows, err := q.usageReader.QueryContext(ctx, `SELECT key FROM queue_state WHERE (key>='jobs/' AND key<'jobs0' OR key>='fields/' AND key<'fields0') AND instr(data,?)>0
		OR key>='submissions/' AND key<'submissions0' AND (instr(data,?)>0 OR instr(data,?)>0)`, []byte(`"after":`), []byte(`"after":`), []byte(`"job":{`))
	if err != nil {
		return nil, nil, err
	}
	var keys []string
	seen := map[string]bool{}
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			break
		}
		if record, ok := committedRecordKey(key); ok && !seen[record] && (strings.HasPrefix(record, "jobs/") || strings.HasPrefix(record, "submissions/")) {
			seen[record] = true
			keys = append(keys, record)
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, nil, err
	}
	dependents := map[string][]*Job{}
	answers := map[string]string{} // job ID -> keyed answer digest
	submissions := map[string]*submissionRecord{}
	for _, key := range keys {
		data, err := q.readColdQueueRecord(ctx, key)
		if err != nil {
			return nil, nil, err
		}
		if data == nil {
			continue
		}
		group, name, _ := strings.Cut(key, "/")
		if group == "jobs" {
			j, err := q.decodeCommittedJob(ctx, data)
			if err != nil {
				return nil, nil, err
			}
			if j.Spec.After != nil {
				dependents[j.Spec.After.Job] = append(dependents[j.Spec.After.Job], j)
			}
			continue
		}
		if allocation := projectionAllocation(ctx); allocation != nil {
			if err := chargeReadRecord(allocation, "submissions", &readRecord{data: data}); err != nil {
				return nil, nil, err
			}
		}
		r, err := decodeReadSubmission(data)
		if err != nil {
			return nil, nil, err
		}
		if r.Job == nil {
			continue
		}
		submissions[name] = r
		if r.Kind == submissionBinding {
			answers[r.JobID] = name
		}
	}
	jobs := map[string]*Job{parent.ID: parent}
	held := map[string]*submissionRecord{}
	members := map[string]bool{parent.ID: true}
	pending := []*Job{parent}
	add := func(j *Job) {
		if !members[j.ID] {
			members[j.ID] = true
			pending = append(pending, j)
		}
	}
	for len(pending) > 0 {
		j := pending[0]
		pending = pending[1:]
		if j.FanOut != nil {
			for _, id := range j.FanOut.Children {
				if members[id] {
					continue
				}
				data, err := q.readColdQueueRecord(ctx, "jobs/"+id)
				if err != nil {
					return nil, nil, err
				}
				if data != nil {
					child, err := q.decodeCommittedJob(ctx, data)
					if err != nil {
						return nil, nil, err
					}
					jobs[id] = child
					add(child)
				} else if digest := answers[id]; digest != "" {
					held[digest] = submissions[digest]
					add(submissions[digest].Job)
				}
			}
		}
		for _, d := range dependents[j.ID] {
			jobs[d.ID] = d
			add(d)
		}
		for digest, r := range submissions {
			if r.Job.Spec.After != nil && r.Job.Spec.After.Job == j.ID {
				held[digest] = r
				add(r.Job)
			}
		}
	}
	return jobs, held, nil
}

// settledSource is a settled receipt's read view: the job and, for a fan-out
// parent, its committed members, over the pinned publication's root record.
func (q *Queue) settledSource(ctx context.Context, j *Job) (*Queue, error) {
	jobs, submissions := map[string]*Job{j.ID: j}, map[string]*submissionRecord(nil)
	if j.FanOut != nil {
		var err error
		if jobs, submissions, err = q.settledFanOut(ctx, j); err != nil {
			return nil, err
		}
	}
	readAt := q.clock.Now()
	q.capturedRead(j.ID)
	v, err := q.readIndex(ctx).capture.detachedQueue(ctx, readAt, func(g *readGeneration) (state, *queueRecords, error) {
		record := readGet(g.root, "state")
		if allocation := projectionAllocation(ctx); allocation != nil && !record.decoded.Load() {
			if err := chargeReadRecord(allocation, "state", record); err != nil {
				return state{}, nil, err
			}
		}
		value, err := record.decode("state")
		if err != nil {
			return state{}, nil, err
		}
		base := value.(*state)
		return state{Jobs: jobs, Submissions: submissions, PriorityPolicy: base.PriorityPolicy, Policies: base.Policies, Machines: base.Machines, HostReleases: base.HostReleases}, nil, ctx.Err()
	})
	if err != nil {
		return nil, err
	}
	v.observationLive = map[string]*Job{}
	for key, member := range v.s.Jobs {
		if mutableJob(member) {
			v.observationLive[key] = member
		}
	}
	return v, nil
}
