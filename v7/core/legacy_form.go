package core

import (
	"cmp"
	"maps"
	"strings"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

const automaticChecksRemoved = "automatic GPU checks were removed"

func formsOf(i contract.Inventory) string { return cmp.Or(i.FormVersion, anygpu.Version()) }

// formVersion is the translation a rebuilt attempt was granted under, "" for
// one run as written. The worker that reports its end may have another.
func formVersion(a *store.Attempt) string {
	if len(a.RebuiltBy) == 0 {
		return ""
	}
	return a.RebuiltBy[0].Version
}

// dropFormSave takes from j what it saved in one form.
func (w *txn) dropFormSave(j *store.Job, form string) {
	s := j.FormSaves[form]
	w.name(j.Spec, append(refs(s.Files), s.Marker)...)
	j.FormSaves = maps.Clone(j.FormSaves) // memory keeps the original until the write commits
	delete(j.FormSaves, form)
}

// markRefused says on a job's reply which forms behind its result have been
// found wrong since. It may learn first, so call it without q.mu.
func markRefused(j *contract.Job, est contract.Estimator) {
	if est == nil || len(j.RebuiltBy) == 0 {
		return
	}
	for i := range j.RebuiltBy {
		j.RebuiltBy[i].Refused = est.Refused(j.RebuiltBy[i])
	}
	switch reason, next := j.RefusedResult(); {
	case reason == "":
	case j.State == contract.StateSucceeded:
		j.Reason, j.Next = reason, next
	default: // a fan-out that failed has a reason and a next step already
		j.Reason = strings.TrimSpace(j.Reason + " Also, " + reason)
	}
}

// takenBack says why even what a rebuilt form already did for a job doesn't
// count; "" means it does.
func takenBack(j *store.Job, fed map[string]bool) string {
	switch {
	case j.FormFailed != "":
		return "this job failed in a rebuilt form, so it runs as written"
	case fed[j.ID] || fed[j.Parent]:
		return "a production job takes its result, so it runs as written"
	}
	return ""
}

// forProduction is the work whose results a production job is waiting for,
// directly or through others. The caller holds q.mu.
func (q *Queue) forProduction() map[string]bool {
	fed := map[string]bool{}
	var mark func(*store.Job)
	mark = func(j *store.Job) {
		for j != nil {
			if after := j.Spec.After; after != nil && !fed[after.Job] {
				fed[after.Job] = true
				mark(q.jobs[after.Job])
			}
			j = q.jobs[j.Parent]
		}
	}
	for _, j := range q.jobs {
		if j.Spec.EffectiveClass() == "production" && !j.State.Terminal() {
			mark(j)
		}
	}
	return fed
}

// formWithdrawn reports a rebuilt run whose result may not be used: its form
// was refused, or production came to wait for it.
func (q *Queue) formWithdrawn(j *store.Job, a *store.Attempt) bool {
	return j.Trial == nil && j.Spec.Needs.Translate == "" && !contract.WrittenKey(a.VariantKey) &&
		(a.FormRefused || a.Stop != nil && a.Stop.Cause == contract.StopForm || takenBack(j, q.forProduction()) != "")
}
