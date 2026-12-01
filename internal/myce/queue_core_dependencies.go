//go:build queuecore

package myce

import core "mycelium/internal/queue"

func corePieceOutcomeKey(id string) core.Key { return core.Key{Kind: core.PieceOutcome, ID: id} }

// A live parent needs the outcomes of its settled children. Hold only the
// fields used for aggregation and reconstruct them from job rows on restart.
func corePieceOutcome(j *Job) *coreRecord {
	return &coreRecord{job: &Job{ID: j.ID, State: j.State, Attempt: j.Attempt,
		Batch: j.Batch, OutputRefs: j.OutputRefs, OutputFiles: j.OutputFiles}}
}

// Bind one dependency using the producer's exact accepted result. The caller
// owns the dependent and the producer remains borrowed from the writer view.
func bindCoreDependency(tx *coreTx, job, producer *Job) error {
	if producer != nil && producer.State != "succeeded" && cancelled(producer) {
		if _, err := cancelCoreJobInTx(tx, job, false); err != nil {
			return err
		}
		if job.Reason == "cancel requested" {
			job.DiagnosticCode, job.Reason = "upstream_cancelled", "upstream parent cancelled"
		}
		return nil
	}
	editor := coreAttemptEditor(tx, state{}, job, nil)
	if producer != nil {
		editor.s.Jobs[producer.ID] = producer
	}
	editor.maintainPieceDependency(job)
	return nil
}

// Resolve only jobs indexed under the changed producer. Subsequent requests
// in this group see the accepted output and the unblocked work together.
func settleCoreDependents(tx *coreTx, producer *Job) error {
	for id := range tx.Pieces(producer.ID) {
		key := coreJobKey(id)
		row, _ := tx.Get(key)
		if row == nil || terminal(row.job.State) || cancelled(row.job) || dependencyReady(row.job) {
			continue
		}
		if !terminal(producer.State) && !cancelled(producer) && bindPieceDependency(producer, row.job.Spec.After) == nil {
			continue
		}
		dependent := tx.Edit(key).job
		if err := bindCoreDependency(tx, dependent, producer); err != nil {
			return err
		}
		markCoreJobChange(tx, dependent)
		if terminal(dependent.State) {
			if err := settleCoreJobRelations(tx, dependent); err != nil {
				return err
			}
		}
	}
	return nil
}

func settleCoreJobRelations(tx *coreTx, job *Job) error {
	if !terminal(job.State) {
		return nil
	}
	if job.FanOut != nil {
		for _, id := range job.FanOut.Children {
			child, _ := tx.Get(coreJobKey(id))
			if job.State != "succeeded" && child != nil && !terminal(child.job.State) && !cancelled(child.job) {
				if _, err := cancelCoreJobInTx(tx, tx.Edit(coreJobKey(id)).job, false); err != nil {
					return err
				}
			}
		}
	}
	if err := settleCoreDependents(tx, job); err != nil {
		return err
	}
	if job.Batch == nil || job.Batch.Parent == "" {
		return nil
	}
	key := coreJobKey(job.Batch.Parent)
	row, _ := tx.Get(key)
	if row == nil || row.job.FanOut == nil || terminal(row.job.State) || cancelled(row.job) {
		return nil
	}
	tx.Set(corePieceOutcomeKey(job.ID), corePieceOutcome(job))
	parent := tx.Edit(key).job
	editor := coreAttemptEditor(tx, state{}, parent, nil)
	for _, id := range parent.FanOut.Children {
		child, _ := tx.Get(coreJobKey(id))
		if child == nil {
			child, _ = tx.Get(corePieceOutcomeKey(id))
		}
		if child != nil {
			editor.s.Jobs[id] = child.job
		}
	}
	editor.maintainFanOutJob(parent)
	markCoreJobChange(tx, parent)
	if terminal(parent.State) {
		return settleCoreJobRelations(tx, parent)
	}
	return settleCoreDependents(tx, parent)
}
