package core

import (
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
		for _, id := range ids {
			w.walk(jobTask{ID: id, Op: stopGrants})
		}
		// Settle roots before their items so a batch cannot acquire a generic
		// piece failure while its legacy items are being retired.
		for _, items := range []bool{false, true} {
			for _, id := range ids {
				j := w.view(id)
				if (j.Parent != "") == items && !j.State.Terminal() {
					q.finish(w, w.job(id), contract.StateFailed, "pipeline_removed", contract.PipelineRemoved)
				}
			}
		}
		return nil
	})
}
