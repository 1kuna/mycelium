package core

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// trialsSetting holds the form checks still without a verdict.
const trialsSetting = "core.trials"

// recheck is a finished job as its check runs it, kept while the check needs
// noise runs.
type recheck struct {
	job      *store.Job // the check's own spec under the finished job's ID
	source   *store.Job
	variants []contract.Variant
}

// rechecksDue lists the checks that need another noise run, so that one can
// follow the last on idle room without waiting for a later job of the kind.
// The caller holds q.mu.
func (q *Queue) rechecksDue() []contract.Recheck {
	if len(q.rebuildFor()) == 0 {
		q.unfinished = nil
		return nil
	}
	var out []contract.Recheck
	known := map[string]*recheck{}
	for _, t := range q.trials {
		if !t.NeedsNoise || q.jobs[t.Source] != nil || slices.Contains(q.hopeless, t.Job) || slices.ContainsFunc(q.trials, func(o store.Trial) bool { return o.Check == t.Job }) {
			continue
		}
		r := q.unfinished[t.Source]
		if r == nil {
			src := q.storedJob(t.Source)
			if src == nil {
				q.hopeless = append(q.hopeless, t.Job)
				continue
			}
			j := &store.Job{ID: src.ID, State: contract.StateQueued, Spec: trialSpec(src, contract.Variant{}), Trial: &store.Trial{Work: t.Work, Program: t.Program}}
			v, err := q.compileVariants(j.Spec, q.extensionFor(j.Spec))
			if err != nil { // it can no longer run anywhere
				q.hopeless = append(q.hopeless, t.Job)
				continue
			}
			r = &recheck{job: j, source: src, variants: v}
		}
		if q.expired(r.source) || q.private(r.source) {
			q.hopeless = append(q.hopeless, t.Job)
			continue
		}
		known[t.Source] = r
		v := q.jobView(r.job, nil)
		v.Variants = r.variants
		out = append(out, contract.Recheck{JobView: v, Variant: t.Variant})
	}
	q.unfinished = known
	return out
}

// startTrial runs job st.Job once more in a form not yet shown right. The run
// is its own job, so nothing it does can reach the job it checks: that job
// keeps its place, its attempts and its result.
func (q *Queue) startTrial(w *txn, st contract.Start, order int) {
	src, variants := w.view(st.Job), q.variants[st.Job]
	again := q.unfinished[st.Job]
	if src == nil && again != nil && !q.expired(again.source) {
		src, variants = again.source, again.variants
	} else {
		again = nil
	}
	if w.replicated() || src == nil || q.machines[st.Machine] == nil || src.Trial != nil || q.private(src) || st.Variant < 0 || st.Variant >= len(variants) || variants[st.Variant].Form == nil || !slices.Contains(q.rebuildFor(), variants[st.Variant].Target.Platform) {
		return
	}
	v := variants[st.Variant]
	t := store.Trial{Job: newID(), Source: src.ID, Work: q.work(src), Program: q.program(src), Variant: contract.VariantKeyOn(v, q.machines[st.Machine].rec.Inventory.KindFor(v.Target)), Machine: st.Machine, Kind: contract.TrialCheck}
	if again != nil { // the jobs around it that say what kind it is have gone too
		t.Work, t.Program = again.job.Trial.Work, again.job.Trial.Program
	}
	for _, other := range w.pendingTrials() {
		if other.Program != t.Program || other.Variant != t.Variant {
			continue
		}
		if !other.NeedsNoise || t.Check != "" {
			return // one at a time
		}
		if other.Report == nil || other.Report.Version != q.machineForms(st.Machine) {
			if q.goesOn(other) {
				return // a machine that still has that translation goes on with it
			}
			// None has it any more, so the check starts over.
			w.setTrials(func(p store.Trial) (store.Trial, bool) { return p, p.Job != other.Job })
			continue
		}
		// The noise run must repeat the same work, whichever job asked.
		first := cmp.Or(w.view(other.Source), q.storedJob(other.Source))
		if run := q.storedJob(other.Job); first == nil || run == nil || q.expired(first) || q.expired(run) || q.private(first) {
			// Its files have expired, or it may no longer be run again, so
			// there is nothing left to finish.
			w.setTrials(func(p store.Trial) (store.Trial, bool) { return p, p.Job != other.Job })
			continue
		}
		t.Kind, t.Check, t.Noise, t.Source, src = contract.TrialNoise, other.Job, other.Noise, other.Source, first
	}
	j := &store.Job{ID: t.Job, Spec: trialSpec(src, v), Trial: &t}
	j.MemoryRecipe = j.Spec.MemoryRecipe()
	q.initialize(w, j)
	w.create(j)
	st.Job = j.ID
	w.grant(st, order, j, v)
	w.trials = append(slices.Clone(w.pendingTrials()), t)
}

// trialSpec is the job's own program and inputs without what belongs to the
// job alone: its key, its deadline, its class and whoever waits for it.
func trialSpec(src *store.Job, v contract.Variant) contract.Spec {
	s := src.Spec
	s.Name = cmp.Or(s.Name, "job") + " (check on " + v.Target.Platform + ")"
	s.SubmissionKey, s.Supersedes, s.After, s.FanOut, s.Deadline, s.StartBy, s.StartWindow, s.GiveUpAt = "", "", nil, nil, nil, nil, "", nil
	s.Class, s.JobPriority, s.Preemptible, s.Resumable = "", "low", true, false
	s.KeepOnFailure = nil
	if d := src.Dependency; d != nil && len(d.Files) > 0 {
		s.Files = maps.Clone(s.Files)
		if s.Files == nil {
			s.Files = contract.FileManifest{}
		}
		maps.Copy(s.Files, d.Files)
	}
	return s
}

func (w *txn) pendingTrials() []store.Trial {
	if w.trials != nil {
		return w.trials
	}
	return w.q.trials
}

// setTrials replaces the pending list. An empty list is still a change.
func (w *txn) setTrials(fn func(store.Trial) (store.Trial, bool)) {
	next := []store.Trial{}
	for _, t := range w.pendingTrials() {
		if t, keep := fn(t); keep {
			next = append(next, t)
		}
	}
	w.trials = next
	w.kick = true
}

// formFault says why an attempt's form, rather than its job, was at fault.
// However a rebuilt program fails, its job gets the benefit of the doubt and
// runs again as written; if it fails there too, the job is at fault.
func (q *Queue) formFault(a *store.Attempt, outcome contract.Outcome, cause *contract.Cause) string {
	variants := q.variants[a.Ref.Job]
	if a.Variant < 0 || a.Variant >= len(variants) || variants[a.Variant].Form == nil || cause == nil {
		return ""
	}
	if cause.Code == contract.CauseFormRefused {
		return cmp.Or(cause.Reason, "it can't run there")
	}
	if rebuildFault(cause) {
		return "its environment could not be rebuilt there: " + cmp.Or(cause.Reason, causeText(cause))
	}
	if cause.Code == contract.CauseQualificationFailed {
		return "the extension's own check does not pass there"
	}
	if variants[a.Variant].Form.Check && outcome == contract.OutcomeJobFault {
		return cmp.Or(cause.Reason, strings.TrimSuffix("the program failed there: "+cause.Code, ": "))
	}
	return ""
}

// onlyRoom reports a fault that says a form had too little time or memory, or
// never began, and nothing of the answers it gives.
func onlyRoom(a *store.Attempt, c *contract.Cause) bool {
	switch {
	case c == nil || c.Code == contract.CauseFormRefused || c.Code == contract.CauseQualificationFailed:
		return false
	case c.Code == contract.CauseMemoryOverExpected || c.Code == "memory_killed" || c.Code == "wall_time_exceeded":
		return true
	}
	return a.StartedAt == nil
}

// rebuildFault reports a failure to rebuild an environment that may not
// happen again, such as a download that broke off.
func rebuildFault(c *contract.Cause) bool {
	return c != nil && c.Code == contract.CauseEnvironmentBuildFailed && !c.BuildDiskReservationGrew()
}

// rebuildFailed records how rebuilding an environment for a form ended. The
// job it was for keeps its tries: it can still run as written.
func (w *txn) rebuildFailed(machine string, f *contract.FormBuild, cause *contract.Cause, version string) {
	if cause == nil {
		return
	}
	v := contract.FormResult{Program: f.Program, Version: version}
	why := cmp.Or(cause.Reason, causeText(cause))
	switch {
	case cause.Code == contract.CauseFormRefused, cause.DetailCode == contract.BuildDiagnosticPlatform:
		v.Refused = why
	case rebuildFault(cause), cause.LaunchFaultCode() != "":
		v.Unsettled = "its environment could not be rebuilt: " + why
	default:
		return // it waits for room, or the machine can't build now
	}
	w.formVerdict(f.Job, machine, f.Work, f.Variant, v)
}

// goesOn says whether a machine that t's form is for still has the translation
// t ran under, so that a noise run there would say something about it.
func (q *Queue) goesOn(t store.Trial) bool {
	on := strings.SplitN(t.Variant, "/", 4)
	if t.Report == nil || len(on) < 4 {
		return false
	}
	for id, m := range q.machines {
		if _, ok := m.rec.Inventory.Lane(contract.ExecutionTarget{OS: on[0], Arch: on[1], Platform: on[2]}); ok && q.machineForms(id) == t.Report.Version {
			return true
		}
	}
	return false
}

// machineForms is the version of the translation a machine runs.
func (q *Queue) machineForms(machine string) string {
	if m := q.machines[machine]; m != nil && m.rec.Inventory.FormVersion != "" {
		return formsOf(m.rec.Inventory)
	}
	return anygpu.Version()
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

// dropSource gives up on checks against a job that has just finished in a
// rebuilt form: its result is itself unproven.
func (w *txn) dropSource(job string) {
	if slices.ContainsFunc(w.pendingTrials(), func(t store.Trial) bool { return t.Source == job }) {
		w.setTrials(func(t store.Trial) (store.Trial, bool) { return t, t.Source != job })
	}
}

func (w *txn) trialEnded(j *store.Job, a *store.Attempt, outcome contract.Outcome, cause *contract.Cause, res *contract.AttemptResult, fault string) {
	w.setTrials(func(t store.Trial) (store.Trial, bool) {
		if t.Job != j.ID {
			return t, true
		}
		t.Report = &contract.FormReport{}
		if res != nil && res.Form != nil {
			*t.Report = *res.Form
		}
		t.Report.Version = formVersion(a)
		t.Failed = fault
		if cause != nil && cause.Code == contract.CauseFormRefused {
			t.Report.Refused = fault
		}
		if outcome == contract.OutcomeAccepted || fault != "" && !rebuildFault(cause) && !onlyRoom(a, cause) {
			return t, true
		}
		// Nothing was learned, and it may run again: at once if it only made
		// way, later each time if it failed or its machine ran short.
		if rebuildFault(cause) {
			w.rebuildFailed(a.Machine, &contract.FormBuild{Job: t.Source, Work: t.Work, Program: t.Program, Variant: t.Variant}, cause, t.Report.Version)
		} else if fault != "" || a.Stop == nil || a.Stop.Cause == contract.StopMemory || a.Stop.Cause == contract.StopCancel {
			w.formVerdict(t.Source, t.Machine, t.Work, t.Variant, contract.FormResult{Program: t.Program, Version: t.Report.Version,
				Unsettled: "its trial ended early: " + causeText(cause)})
		}
		return t, false
	})
}

func (w *txn) formVerdict(job, machine string, work contract.WorkKey, variant string, f contract.FormResult) {
	f.Version = cmp.Or(f.Version, w.q.machineForms(machine))
	w.obs = append(w.obs, contract.Observation{Job: job, Work: work, Variant: variant, Machine: machine, At: w.now, Outcome: contract.OutcomePlanned, Form: &f})
	w.observed = append(w.observed, contract.AttemptRef{Job: job})
	w.kick = true
	if f.Refused != "" {
		w.withdrawForm(contract.RebuiltBy{Form: variant, Program: f.Program, Version: f.Version})
	}
}

// withdrawForm sends back every job of the kind still running in a form that
// has just been shown wrong, or that went on from a save made in it. They run
// again as written. Production never runs in a form that needs checking, so
// none of it is ever here to stop. Another translation's work stays.
func (w *txn) withdrawForm(r contract.RebuiltBy) {
	q := w.q
	for id := range q.jobs {
		j := w.view(id)
		if j == nil {
			continue
		}
		if s, ok := j.FormSaves[r.Form]; ok && slices.ContainsFunc(s.RebuiltBy, r.Same) {
			w.dropFormSave(w.job(id), r.Form)
		}
	}
	for id, a := range q.attempts {
		j := w.view(a.Ref.Job)
		if j == nil || j.Trial != nil || a.Class == "production" || j.State.Terminal() || a.EndedAt != nil || !slices.ContainsFunc(a.RebuiltBy, r.Same) {
			continue
		}
		w.attempt(id).FormRefused = true // also when it is already stopping for something else
		if a.Stop == nil {
			q.applyStop(w, contract.Stop{Ref: a.Ref, Cause: contract.StopForm})
		}
	}
}

// dropFormSave takes from j what it saved in one form.
func (w *txn) dropFormSave(j *store.Job, form string) {
	s := j.FormSaves[form]
	w.see = append(w.see, append(refs(s.Files), s.Marker)...)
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

// dropFormSaves drops what rebuilt runs saved for jobs that may no longer run
// that way: production waits for them, they failed there, or the queue was
// told to rebuild nothing for that GPU.
func (q *Queue) dropFormSaves(w *txn) {
	var fed map[string]bool
	for id := range q.jobs {
		j := w.view(id)
		if j == nil || len(j.FormSaves) == 0 {
			continue
		}
		if fed == nil {
			fed = q.forProduction()
		}
		all := takenBack(j, fed) != ""
		for form, s := range j.FormSaves {
			if all || q.cfg.RebuildFor != nil && !slices.Contains(q.cfg.RebuildFor, s.Target.Platform) {
				w.dropFormSave(w.job(id), form)
			}
		}
	}
}

// rebuildFor is the GPU platforms this queue runs rebuilt programs on. Intel
// waits until they have been seen to work there: its PyTorch lacks parts that
// programs written for NVIDIA ask for.
func (q *Queue) rebuildFor() []string {
	if _, ok := q.cfg.Planner.(contract.Rebuilder); !ok {
		return nil
	}
	if q.cfg.RebuildFor != nil {
		return q.cfg.RebuildFor
	}
	return []string{"cuda", "metal"}
}

// runsRebuilt reports a job started in a rebuilt form before they were turned
// off. It keeps that form until it ends, since its attempt names it by index.
func (q *Queue) runsRebuilt(id string) bool {
	j := q.jobs[id]
	if j == nil {
		return false
	}
	a := q.attempts[store.AttemptID(contract.AttemptRef{Job: id, Attempt: j.Attempt})]
	return a != nil && a.EndedAt == nil && !contract.WrittenKey(a.VariantKey)
}

// asWritten says why a job may start in no rebuilt form; "" means it may.
func (q *Queue) asWritten(j *store.Job, fed map[string]bool) string {
	if why := takenBack(j, fed); why != "" {
		return why
	}
	if q.private(j) {
		return "it is production's, uses its results or keeps no data on workers, so it runs as written"
	}
	return ""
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

// private is work no form is ever checked with, since a check runs it once
// more on another machine: production's own, work that uses production's
// results, directly or through others, and work that asks for its data not to
// stay on workers. Where the records behind it are gone it may be, so nothing
// new starts, but what already ran stands. The caller holds q.mu.
func (q *Queue) private(j *store.Job) bool {
	if j.Spec.WorkerData == contract.WorkerDataEphemeral || j.Spec.EffectiveClass() == "production" {
		return true
	}
	for _, id := range []string{j.Parent, afterJob(j)} {
		if id == "" {
			continue
		}
		known, ok := q.privateJobs[id]
		if !ok {
			known, ok = q.privateBefore[id]
		}
		if !ok {
			from := q.jobs[id]
			if from == nil {
				from = q.storedJob(id)
			}
			known = from == nil || q.private(from)
		}
		if q.privateJobs == nil {
			q.privateJobs = map[string]bool{}
		}
		q.privateJobs[id] = known
		if known {
			return true
		}
	}
	return false
}

func afterJob(j *store.Job) string {
	if j.Spec.After == nil {
		return ""
	}
	return j.Spec.After.Job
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
	return j.Trial == nil && !contract.WrittenKey(a.VariantKey) &&
		(a.FormRefused || a.Stop != nil && a.Stop.Cause == contract.StopForm || takenBack(j, q.forProduction()) != "")
}

// stopForProduction sends back work that was already running rebuilt when a
// production job asked for its result.
func (q *Queue) stopForProduction(w *txn) {
	var fed map[string]bool
	for _, a := range q.attempts {
		j, variants := w.view(a.Ref.Job), q.variants[a.Ref.Job]
		if j == nil || j.Trial != nil || j.State.Terminal() || a.Stop != nil || a.EndedAt != nil || a.Variant < 0 || a.Variant >= len(variants) ||
			variants[a.Variant].Form == nil || !variants[a.Variant].Form.Check {
			continue
		}
		if fed == nil {
			fed = q.forProduction()
		}
		if fed[j.ID] || fed[j.Parent] {
			q.applyStop(w, contract.Stop{Ref: a.Ref, Cause: contract.StopForm})
		}
	}
}

// startJudging compares finished trials in the background: reading two
// results can take a while, and nothing waits for the verdict.
func (q *Queue) startJudging(ctx context.Context) {
	q.mu.Lock()
	idle := len(q.trials) == 0
	q.mu.Unlock()
	if idle || !q.judging.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer q.judging.Store(false)
		if err := q.judgeTrials(ctx); err != nil && ctx.Err() == nil {
			log.Printf("queue: form check: %v", err)
		}
	}()
}

func (q *Queue) judgeTrials(ctx context.Context) error {
	q.mu.Lock()
	if len(q.hopeless) > 0 { // the next job of the kind starts the check over
		err := q.tx(func(w *txn) error {
			w.setTrials(func(t store.Trial) (store.Trial, bool) {
				return t, !t.NeedsNoise || !slices.Contains(q.hopeless, t.Job)
			})
			return nil
		})
		if err != nil {
			q.mu.Unlock()
			return err
		}
		q.hopeless = nil
	}
	pending := slices.Clone(q.trials)
	live := map[string]bool{}
	for _, t := range pending {
		live[t.Job], live[t.Source] = q.jobs[t.Job] != nil, q.jobs[t.Source] != nil
	}
	q.mu.Unlock()
	var failures []error
	for _, t := range pending {
		if live[t.Job] || live[t.Source] || t.NeedsNoise {
			continue
		}
		verdict, noise, err := q.judge(ctx, t)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil { // a result that can't be read now won't be there later
			failures = append(failures, err)
			verdict, noise = contract.FormResult{Version: t.Report.Version, Unsettled: "its result could not be read: " + err.Error()}, false
		}
		q.mu.Lock()
		err = q.tx(func(w *txn) error {
			if !slices.ContainsFunc(w.pendingTrials(), func(p store.Trial) bool { return p.Job == t.Job && !p.NeedsNoise }) {
				return nil // settled or dropped while this was reading
			}
			w.setTrials(func(p store.Trial) (store.Trial, bool) {
				switch {
				case p.Job == t.Job && noise && t.Check == "":
					p.NeedsNoise = true
				case p.Job == t.Job:
					return p, false
				case t.Check == p.Job && noise:
					p.Noise = append(slices.Clone(t.Noise), t.Job)
				case t.Check == p.Job:
					return p, verdict == contract.FormResult{} // the ordinary run is settled with its noise run
				}
				return p, true
			})
			if verdict != (contract.FormResult{}) {
				verdict.Program = t.Program
				w.formVerdict(t.Source, t.Machine, t.Work, t.Variant, verdict)
			}
			return nil
		})
		q.mu.Unlock()
		if err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// judge settles one finished trial against its job's accepted result. An
// empty verdict means there was nothing to compare it with.
func (q *Queue) judge(ctx context.Context, t store.Trial) (verdict contract.FormResult, noise bool, err error) {
	if t.Report != nil {
		verdict.Version = t.Report.Version
	}
	refuse := func(why string) (contract.FormResult, bool, error) {
		verdict.Refused = why
		return verdict, false, nil
	}
	unsettled := func(why string) (contract.FormResult, bool, error) {
		verdict.Unsettled = why
		return verdict, false, nil
	}
	if t.Report != nil && t.Report.Refused != "" {
		return refuse(t.Report.Refused)
	}
	src := q.storedJob(t.Source)
	if src == nil || src.State != contract.StateSucceeded || q.expired(src) {
		return contract.FormResult{}, false, nil
	}
	if t.Failed != "" {
		return refuse(t.Failed)
	}
	run := q.storedJob(t.Job)
	if run == nil || run.State != contract.StateSucceeded || t.Report == nil {
		return contract.FormResult{}, false, nil
	}
	if t.Report.Mismatch != "" {
		return refuse("a step gave a wrong answer there: " + t.Report.Mismatch)
	}
	if src.Spec.Extension != "" {
		// It ran, so the extension's own check passed there first. That is
		// the rule for its ordinary jobs, and there is no second one.
		verdict.Shown = true
		return verdict, false, nil
	}
	if t.Report.Checked == 0 {
		return unsettled("none of its work was seen to run on that GPU")
	}
	reference, candidate := q.outputs(ctx, src), q.outputs(ctx, run)
	// Only the comparison can show the form wrong. An answer that says
	// nothing can still not show it right.
	weak, err := anygpu.TooLittle(reference)
	if err != nil {
		return contract.FormResult{}, false, err
	}
	var moved []anygpu.Files
	if t.Kind == contract.TrialNoise {
		check := q.storedJob(t.Check)
		if check == nil || q.expired(check) {
			return contract.FormResult{}, false, nil // too late: the next job of the kind starts the check over
		}
		for _, id := range append(slices.Clone(t.Noise), t.Job) {
			n := q.storedJob(id)
			if n == nil || !slices.EqualFunc(check.RebuiltBy, n.RebuiltBy, contract.RebuiltBy.Same) {
				return contract.FormResult{}, false, nil // runs of two translations say nothing of either
			}
			moved = append(moved, q.outputs(ctx, n))
		}
		candidate = q.outputs(ctx, check)
	}
	result, why, err := anygpu.Compare(reference, candidate, moved...)
	switch {
	case err != nil:
		return contract.FormResult{}, false, err
	case result == anygpu.Same && weak:
		return unsettled("its result says too little to prove anything")
	case result == anygpu.Same:
		verdict.Shown = true
		return verdict, false, nil
	case result == anygpu.NeedsNoise && !(t.Kind == contract.TrialNoise && t.Report.Random):
		return contract.FormResult{}, true, nil
	case t.Report.Random:
		return refuse("its answer can't be checked: it draws random numbers, which each GPU maker draws differently (" + why + ")")
	case result == anygpu.Unproven:
		return refuse("its answer can't be checked: " + why)
	}
	return refuse("it gives a different answer there: " + why)
}

func (q *Queue) outputs(ctx context.Context, j *store.Job) anygpu.Files {
	out := anygpu.Files{}
	for name, ref := range j.Outputs {
		out[name] = func() (io.ReadCloser, error) { return q.cfg.Blobs.Open(ctx, ref) }
	}
	return out
}
