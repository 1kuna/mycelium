package myce

import (
	"context"
	"errors"
	"maps"
	"time"
)

const DefaultLogRetention time.Duration = 0

// ConfigureLogRetention bounds completed batch output. Active work and pending
// worker replay are protected; retention is logical deletion, not secure erasure.
func (q *Queue) ConfigureLogRetention(age time.Duration) error {
	if age < 0 {
		return errors.New("log-retention must be nonnegative")
	}
	q.mu.Lock()
	q.logRetention = age
	if q.records != nil {
		q.records.logsDone = map[string]bool{}
		for id, j := range q.s.Jobs {
			q.indexJobLogExpiry(id, j)
		}
	}
	q.mu.Unlock()
	return q.pruneBatchLogs()
}

// Snapshot a bounded wave under q.mu; all log-table I/O runs outside it.
// Terminal attempts cannot append more logs (AppendLog requires current work).
func (q *Queue) pruneBatchLogs(requestContexts ...context.Context) error {
	requestCtx := requestContext(requestContexts)

	requestUnlock1 := requestLock(requestCtx, &q.mu)
	if q.simulation {
		requestUnlock1()
		return nil
	}
	if q.records == nil {
		q.rebuildRecords()
	}
	now := q.clock.Now()
	ids := q.records.logs.due(now)
	// Keep retry ownership even if a delete fails or another Tick runs.
	for _, id := range ids {
		q.records.logs.set(id, now.Add(time.Minute))
	}
	requestUnlock1()
	var result error
	for _, id := range ids {
		complete, err := q.deleteLogBatch(requestCtx, id)
		result = errors.Join(result, err)
		if complete {
			requestUnlock2 := requestLock(requestCtx, &q.mu)
			q.records.logs.set(id, time.Time{})
			if q.s.Jobs[id] != nil {
				q.records.logsDone[id] = true
			}
			requestUnlock2()
		}
	}
	return result
}

func (q *Queue) deleteLogBatch(ctx context.Context, id string) (bool, error) {
	tables := [...]string{"logs", "log_offsets", "environment_log_offsets"}
	var counts [len(tables)]int64
	var batch queueWriteBatch
	for i, table := range tables {
		batch.rows = append(batch.rows, queueRowWrite{
			query: "DELETE FROM " + table + " WHERE rowid IN (SELECT rowid FROM " + table + " WHERE job=? LIMIT 512)",
			args:  []any{id},
			count: &counts[i],
		})
	}
	err := q.writeDetachedQueue(ctx, &batch)
	return err == nil && counts[0] < 512 && counts[1] < 512 && counts[2] < 512, err
}

// unclaimedMarker records, by its modification time, when retention first saw
// an attempt folder without custody. Age is diagnostic, never deletion authority.
const unclaimedMarker = ".myce-unclaimed"

// A completion POST can acknowledge release without accepting outputs (for
// example when cancellation races success). Confirm the exact terminal attempt
// before authorizing early scratch deletion; failed diagnostics keep their grace.
func (w Worker) publishedAttemptFiles(ctx context.Context, st workerState) (*Execution, error) {
	if st.Job == nil || st.Result == nil || st.Result.ReleasePending || st.Result.ReleaseOnly {
		return nil, nil
	}
	j, r := st.Job, st.Result
	if j.Spec.OutputDelivery == "" && !j.Spec.extensionJob() && len(jobInputFiles(j))+len(jobInputPaths(j)) == 0 && !sharedReaders(j.Spec) {
		return nil, nil
	}
	var accepted Job
	if err := w.Client.Call(ctx, "GET", "/api/jobs/"+j.ID, nil, &accepted); err != nil {
		return nil, err
	}
	if accepted.ID != r.ID || accepted.Attempt != r.Attempt || accepted.Session != r.Session || accepted.Machine != r.Machine || !accepted.ReleaseConfirmed {
		return nil, nil
	}
	if accepted.State == "succeeded" && !deliveryPending(&accepted) &&
		r.Success && !r.Interrupted && maps.Equal(accepted.OutputRefs, r.OutputRefs) {
		execution := r.Execution
		return &execution, nil
	}
	return nil, nil
}
