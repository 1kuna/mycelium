package core

import (
	"cmp"
	"fmt"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

const maxNodeSetupTries = 3

// retryNodeSetup handles both attempted launches and background preparations.
// Ordinary environment retry holds steer the next try to another worker when
// one is available.
func (q *Queue) retryNodeSetup(w *txn, j *store.Job, machine, recipe string, keys []string, cause *contract.Cause) bool {
	e := j.Spec.Environment
	r := contract.EnvironmentRecipe{Backend: e.Backend, LockFile: e.LockFile}
	if !r.NeedsNodePackageLocks() || cause.BuildDiskReservationGrew() {
		return false
	}
	j.NodeSetupFailures++
	if j.NodeSetupFailures < maxNodeSetupTries {
		q.retryEnvironmentBuild(w, j, machine, recipe, keys, cause)
		return true
	}
	why := cmp.Or(cause.Reason, causeText(cause))
	if j.Spec.OptionalNode == nil {
		final := *cause
		final.Reason = fmt.Sprintf("%s setup failed after %d tries: %s", e.Backend, j.NodeSetupFailures, why)
		j.Cause = &final
		q.finish(w, j, contract.StateFailed, cmp.Or(cause.DetailCode, cause.Code), final.Reason)
		return true
	}

	q.useNodeFallback(w, j, fmt.Sprintf("after %d tries: %s", j.NodeSetupFailures, why))
	return true
}

func (q *Queue) useNodeFallback(w *txn, j *store.Job, why string) {
	manager := j.Spec.Environment.Backend
	j.Spec = j.Spec.WithoutOptionalNode()
	j.EnvironmentID = ""
	j.WorkRecipe, j.Program, j.MemoryRecipe = j.Spec.SiblingRecipe(), j.Spec.ProgramRecipe(), j.Spec.MemoryRecipe()
	j.Cause, j.Refusals = nil, nil
	j.RAMProbeTried, j.RAMProbeFloor = false, 0
	note := fmt.Sprintf("%s packages were not installed %s. Running with the project's previous toolchain.", manager, why)
	if j.Spec.Logs != "none" {
		w.log(store.LogRow{Job: j.ID, At: w.now, Text: note + "\n"})
	}
	q.requeue(w, j, note)
}

func (q *Queue) skipUnavailableNodeSetup(w *txn, j *store.Job) {
	if j == nil || j.State != contract.StateQueued || j.Spec.OptionalNode == nil {
		return
	}
	fits := func(s contract.Spec, variants []contract.Variant) bool {
		job := q.staticJob(s)
		job.Class = s.EffectiveClass()
		for _, m := range q.machines {
			if m.rec.Off != "" || m.rec.Leaving {
				continue
			}
			host := q.staticMachine(m)
			for i := range variants {
				if _, why := pour.StaticFit(&job, &variants[i], &host); why == "" {
					return true
				}
			}
		}
		return false
	}
	if fits(j.Spec, q.variants[j.ID]) {
		return
	}
	base := j.Spec.WithoutOptionalNode()
	variants, err := q.cfg.Variants(base, q.extensionFor(base))
	if err == nil && fits(base, variants) {
		q.useNodeFallback(w, w.job(j.ID), "because no eligible worker can prepare them")
	}
}
