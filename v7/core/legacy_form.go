package core

import (
	"cmp"
	"maps"
	"strings"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

const legacyTrialsSetting = "core.trials"

// updateLegacyTrials changes the previous release's pending checks in the
// same transaction as a result. This release never schedules or judges them.
func (w *txn) updateLegacyTrials(update func(store.Trial) (store.Trial, bool)) {
	w.extra = append(w.extra, func(tx *store.Tx) error {
		var pending []store.Trial
		ok, err := tx.Get(store.Settings, legacyTrialsSetting, &pending)
		if err != nil || !ok {
			return err
		}
		next := pending[:0]
		for _, trial := range pending {
			if trial, keep := update(trial); keep {
				next = append(next, trial)
			}
		}
		return tx.Put(store.Settings, legacyTrialsSetting, next)
	})
}

func legacyGPUAttempt(a *store.Attempt) bool {
	return strings.Contains(a.VariantKey, "/"+contract.FormGPU+"-from-")
}

func legacyFormFault(a *store.Attempt, outcome contract.Outcome, cause *contract.Cause) string {
	if cause == nil || !legacyGPUAttempt(a) {
		return ""
	}
	switch {
	case cause.Code == contract.CauseFormRefused:
		return cmp.Or(cause.Reason, "it can't run there")
	case legacyBuildFault(cause):
		return "its environment could not be rebuilt there: " + cmp.Or(cause.Reason, causeText(cause))
	case cause.Code == contract.CauseQualificationFailed:
		return "the extension's own check does not pass there"
	case outcome == contract.OutcomeJobFault:
		return cmp.Or(cause.Reason, "the program failed there: "+cause.Code)
	}
	return ""
}

func legacyBuildFault(c *contract.Cause) bool {
	return c != nil && c.Code == contract.CauseEnvironmentBuildFailed && !c.BuildDiskReservationGrew()
}

func legacyFormShortOfRoom(a *store.Attempt, c *contract.Cause) bool {
	switch {
	case c == nil || c.Code == contract.CauseFormRefused || c.Code == contract.CauseQualificationFailed:
		return false
	case c.Code == contract.CauseMemoryOverExpected || c.Code == "memory_killed" || c.Code == "wall_time_exceeded":
		return true
	}
	return a.StartedAt == nil
}

func (w *txn) legacyTrialEnded(j *store.Job, a *store.Attempt, outcome contract.Outcome, cause *contract.Cause, res *contract.AttemptResult, fault string) {
	t := j.Trial
	report := contract.FormReport{}
	if res != nil && res.Form != nil {
		report = *res.Form
	}
	report.Version = formVersion(a)
	if fault != "" && cause.Code == contract.CauseFormRefused {
		report.Refused = fault
	}
	keep := outcome == contract.OutcomeAccepted || fault != "" && !legacyBuildFault(cause) && !legacyFormShortOfRoom(a, cause)
	w.updateLegacyTrials(func(p store.Trial) (store.Trial, bool) {
		if p.Job != j.ID {
			return p, true
		}
		p.Report, p.Failed = &report, fault
		return p, keep
	})
	if keep {
		return
	}
	if legacyBuildFault(cause) {
		w.legacyBuildFailed(a.Machine, contract.FormBuild{Job: t.Source, Work: t.Work, Program: t.Program, Variant: t.Variant}, cause, report.Version)
	} else if fault != "" || a.Stop == nil || a.Stop.Cause == contract.StopMemory || a.Stop.Cause == contract.StopCancel {
		w.legacyVerdict(t.Source, t.Machine, t.Work, t.Variant, contract.FormResult{Program: t.Program, Version: report.Version,
			Unsettled: "its trial ended early: " + causeText(cause)})
	}
}

func (w *txn) legacyBuildFailed(machine string, f contract.FormBuild, cause *contract.Cause, version string) {
	v := contract.FormResult{Program: f.Program, Version: version}
	why := cmp.Or(cause.Reason, causeText(cause))
	switch {
	case cause.Code == contract.CauseFormRefused, cause.PackagesRefused():
		v.Refused = why
	case legacyBuildFault(cause), cause.LaunchFaultCode() != "":
		v.Unsettled = "its environment could not be rebuilt: " + why
	default:
		return
	}
	w.legacyVerdict(f.Job, machine, f.Work, f.Variant, v)
}

func (w *txn) legacyVerdict(job, machine string, work contract.WorkKey, variant string, f contract.FormResult) {
	if f.Version == "" {
		f.Version = anygpu.Version()
		if m := w.q.machines[machine]; m != nil {
			f.Version = formsOf(m.rec.Inventory)
		}
	}
	w.obs = append(w.obs, contract.Observation{Job: job, Work: work, Variant: variant, Machine: machine, At: w.now, Outcome: contract.OutcomePlanned, Form: &f})
	w.observed = append(w.observed, contract.AttemptRef{Job: job})
}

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
