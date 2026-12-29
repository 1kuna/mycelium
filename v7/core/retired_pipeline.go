package core

import (
	"maps"
	"slices"

	"mycelium/v7/contract"
)

// retireLegacyPipelines settles unfinished jobs from older queues before the
// first plan. Physical grants still occupy their resources until the ordinary
// custody protocol confirms release. Finished rows remain readable.
func (q *Queue) retireLegacyPipelines() error {
	var ids []string
	for id, j := range q.jobs {
		if j.LegacyPipeline {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	slices.Sort(ids)
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.tx(func(w *txn) error {
		// Fence the whole batch before stop and dependency callbacks run.
		// Otherwise one item can settle another with a generic failure.
		for _, id := range ids {
			w.job(id).State = contract.StateFailed
		}
		for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
			a := q.attempts[id]
			if j := q.jobs[a.Ref.Job]; j != nil && j.LegacyPipeline {
				q.cancelAttempt(w, w.attempt(id))
			}
		}
		for _, id := range ids {
			q.finish(w, w.job(id), contract.StateFailed, "pipeline_removed", contract.PipelineRemoved)
		}
		return nil
	})
}
