package core

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// noiseRuns is how many of a check's pieces run with noise.
const noiseRuns = anygpu.NoiseRuns

// Check submits one ordinary low-priority job that runs the program of job id
// as written and rebuilt for each GPU platform of r.On, or every one it can be.
// A match lets the kind of work use those GPUs until it is withdrawn, or the
// program or the translation changes.
func (q *Queue) Check(ctx context.Context, id string, r contract.CheckRequest) (contract.Job, error) {
	q.mu.Lock()
	src := cmp.Or(q.jobs[id], q.storedJob(id))
	if src != nil && len(src.Children) > 0 {
		src = cmp.Or(q.jobs[src.Children[0]], q.storedJob(src.Children[0]))
	}
	spec, err := q.checkOf(id, src, r)
	if err != nil {
		q.mu.Unlock()
		return contract.Job{}, err
	}
	if r.Withdraw {
		return q.readJob(src, nil)
	}
	for _, j := range q.jobs {
		if c := j.Spec.Check; c != nil && len(j.Children) > 0 && c.Program == spec.Check.Program && slices.EqualFunc(j.Spec.FanOut.Pieces, spec.FanOut.Pieces, func(a, b contract.FanOutPiece) bool { return a.Key == b.Key }) {
			return q.readJob(j, nil) // one is under way
		}
	}
	q.mu.Unlock()
	return q.Submit(ctx, contract.SubmitRequest{Spec: spec})
}

// checkOf is the job that checks src's program on the GPUs nothing is known of
// yet. When asked to withdraw it forgets what is known instead.
func (q *Queue) checkOf(id string, src *store.Job, r contract.CheckRequest) (contract.Spec, error) {
	refuse := func(why string) (contract.Spec, error) {
		return contract.Spec{}, fieldErr(contract.CodeRequestInvalid, "check", why)
	}
	switch {
	case src == nil:
		return refuse("no job " + id)
	case len(q.rebuildFor()) == 0:
		return refuse("this queue runs every job as written: its rebuild_for is empty, or its planner is not pour")
	case !q.rebuilds(src.Spec.Project):
		return refuse("this queue rebuilds the jobs of some projects only (rebuild_projects), and " + src.Spec.Project + " is not one")
	case src.Spec.Check != nil:
		return refuse("that job is a check itself; name the job whose program it checks, " + src.Spec.Check.Job)
	case q.private(src):
		return refuse("it is production's, uses its results or keeps no data on workers, so its kind of work always runs as written")
	case !r.Withdraw && src.State.Terminal() && q.expired(src):
		return refuse("its files have expired; name a newer job of its kind")
	}
	ext, err := q.resolveExtension(&src.Spec)
	if err != nil {
		return contract.Spec{}, err
	}
	all, err := q.cfg.Variants(src.Spec, ext)
	if err != nil {
		return contract.Spec{}, err
	}
	var forms []contract.Variant
	for _, v := range all {
		if v.Form != nil && v.Form.Check && slices.Contains(q.rebuildFor(), v.Target.Platform) && (len(r.On) == 0 || slices.Contains(r.On, v.Target.Platform)) {
			forms = append(forms, v)
		}
	}
	if len(forms) == 0 {
		return refuse("its program can't be rebuilt for another maker's GPU: that takes PyTorch, a locked environment, one GPU, and no --platform or reference in how it was submitted")
	}
	program := q.program(src)
	if r.Withdraw {
		return contract.Spec{}, q.tx(func(w *txn) error {
			for _, v := range forms {
				for m, key := range q.formKeys(v) {
					w.formVerdict(src.ID, m, key, contract.FormResult{Program: program, Withdrawn: true})
				}
			}
			return nil
		})
	}
	var known []string
	est := q.estimatesAt(q.clock.Now())
	forms = slices.DeleteFunc(forms, func(v contract.Variant) bool {
		for m, key := range q.formKeys(v) {
			on := v.Target.Platform
			switch f := est.Verdict(contract.RebuiltBy{Form: key, Program: program, Version: q.machineForms(m)}); {
			case f.Refused != "":
				known = append(known, "it was found wrong on "+on+": "+f.Refused+" (myce check "+id+" --withdraw forgets that)")
				return true
			case f.Shown:
				known = append(known, "jobs like it already use "+on)
				return true
			}
		}
		return false
	})
	if len(forms) == 0 {
		return refuse(strings.Join(known, "; "))
	}
	s := src.Spec
	s.Name = cmp.Or(s.Name, "job") + " (check)"
	s.SubmissionKey, s.Supersedes, s.After, s.Deadline, s.StartBy, s.StartWindow, s.GiveUpAt = "", "", nil, nil, nil, "", nil
	s.Class, s.JobPriority, s.Preemptible, s.Resumable, s.AuthoringOrigin = "", "low", true, false, ""
	s.KeepOnFailure = nil
	if d := src.Dependency; d != nil && len(d.Files) > 0 {
		s.Files = maps.Clone(s.Files)
		if s.Files == nil {
			s.Files = contract.FileManifest{}
		}
		maps.Copy(s.Files, d.Files)
	}
	s.Check = &contract.FormCheck{Job: src.ID, Program: program, Work: q.work(src)}
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: string(contract.FormWritten), Form: &contract.FormRun{On: forms[0].Form.From, Mode: contract.FormWritten}}}}
	for _, v := range forms {
		p := v.Target.Platform
		s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: p, Form: &contract.FormRun{On: p, Mode: contract.FormChecked}})
		for n := range noiseRuns {
			s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprintf("%s-noise-%d", p, n+1), Form: &contract.FormRun{On: p, Mode: contract.FormNoise}})
		}
	}
	return s, nil
}

// formKeys is v's variant key on each machine that could run it.
func (q *Queue) formKeys(v contract.Variant) map[string]string {
	out := map[string]string{}
	for id, m := range q.machines {
		if lane, ok := m.rec.Inventory.Lane(v.Target); ok && slices.Contains(lane.Kind.Platforms, v.Target.Platform) {
			out[id] = contract.VariantKeyOn(v, lane.Kind)
		}
	}
	return out
}

// formFault says why an attempt's form, rather than its job, was at fault.
// However a rebuilt program fails, its job gets the benefit of the doubt and
// runs again as written; if it fails there too, the job is at fault.
func (q *Queue) formFault(a *store.Attempt, outcome contract.Outcome, cause *contract.Cause) string {
	variants := q.variants[a.Ref.Job]
	if a.Variant < 0 || a.Variant >= len(variants) || variants[a.Variant].Form == nil || variants[a.Variant].Form.Mode != "" || cause == nil {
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

// rebuildFailed records that a form's environment can't be rebuilt there. The
// jobs it was for keep their tries: they can still run as written.
func (w *txn) rebuildFailed(machine string, f *contract.FormBuild, cause *contract.Cause, version string) {
	if cause != nil && (cause.Code == contract.CauseFormRefused || cause.DetailCode == contract.BuildDiagnosticPlatform || cause.Class == "job") {
		w.formVerdict(f.Job, machine, f.Variant, contract.FormResult{Program: f.Program, Version: version, Refused: cmp.Or(cause.Reason, causeText(cause))})
	}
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

func (w *txn) formVerdict(job, machine, variant string, f contract.FormResult) {
	f.Version = cmp.Or(f.Version, w.q.machineForms(machine))
	w.obs = append(w.obs, contract.Observation{Job: job, Variant: variant, Machine: machine, At: w.now, Outcome: contract.OutcomePlanned, Form: &f})
	w.observed = append(w.observed, contract.AttemptRef{Job: job})
	w.kick = true
	if f.Refused != "" || f.Withdrawn {
		w.withdrawForm(contract.RebuiltBy{Form: variant, Program: f.Program, Version: f.Version})
	}
}

// lateWrong takes a wrong answer from a run the queue no longer waits for. Its
// result is worth nothing, but its form gave the answer all the same, and its
// job may have gone on from a save made after that. The caller holds q.mu.
func (q *Queue) lateWrong(r contract.AttemptResult) error {
	a := q.attempts[store.AttemptID(r.Ref)]
	if a == nil || a.Machine != r.Machine || r.Form == nil || r.Form.Mismatch == "" || formVersion(a) == "" {
		return nil
	}
	j := q.jobs[r.Ref.Job]
	if j == nil {
		j = q.storedJob(r.Ref.Job)
	}
	if j == nil || j.Spec.Form != nil {
		return nil
	}
	return q.tx(func(w *txn) error { w.wrongAnswer(j, a, r.Form.Mismatch); return nil })
}

// wrongAnswer is proof by itself: others of the kind stop now, not once this
// job has succeeded as written.
func (w *txn) wrongAnswer(j *store.Job, a *store.Attempt, what string) {
	w.formVerdict(j.ID, a.Machine, a.VariantKey, contract.FormResult{Program: w.q.program(j), Version: formVersion(a), Refused: "a step gave a wrong answer there: " + what})
}

// withdrawForm sends back every job of the kind still running in a form that
// has just been shown wrong or withdrawn, or that went on from a save made in it. They run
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
		if now, ok := w.attempts[id]; ok { // it may just have ended
			a = now
		}
		j := w.view(a.Ref.Job)
		if j == nil || a.Class == "production" || j.State.Terminal() || a.EndedAt != nil || !slices.ContainsFunc(a.RebuiltBy, r.Same) {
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
		j.RebuiltBy[i].Refused = est.Verdict(j.RebuiltBy[i]).Refused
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
			if all || !slices.Contains(q.cfg.RebuildFor, s.Target.Platform) {
				w.dropFormSave(w.job(id), form)
			}
		}
	}
}

// rebuildFor is the GPU platforms this queue runs rebuilt programs on: only
// those its owner listed.
func (q *Queue) rebuildFor() []string {
	if _, ok := q.cfg.Planner.(contract.Rebuilder); !ok {
		return nil
	}
	return q.cfg.RebuildFor
}

// rebuilds reports whether a project's jobs may run in rebuilt forms at all.
func (q *Queue) rebuilds(project string) bool {
	return q.cfg.RebuildOnly == nil || slices.Contains(q.cfg.RebuildOnly, project)
}

// runsRebuilt reports a job started in a rebuilt form before they were turned
// off. It keeps that form until it ends, since its attempt names it by index.
func (q *Queue) runsRebuilt(id string) bool {
	return q.runs(id) && !contract.WrittenKey(q.attempts[store.AttemptID(contract.AttemptRef{Job: id, Attempt: q.jobs[id].Attempt})].VariantKey)
}

func (q *Queue) runs(id string) bool {
	j := q.jobs[id]
	if j == nil {
		return false
	}
	a := q.attempts[store.AttemptID(contract.AttemptRef{Job: id, Attempt: j.Attempt})]
	return a != nil && a.EndedAt == nil
}

// asWritten says why a job may start in no rebuilt form; "" means it may.
func (q *Queue) asWritten(j *store.Job, fed map[string]bool) string {
	if why := takenBack(j, fed); why != "" {
		return why
	}
	if !q.rebuilds(j.Spec.Project) {
		return "its project is not in this queue's rebuild_projects, so it runs as written"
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
	return j.Spec.Check == nil && !contract.WrittenKey(a.VariantKey) &&
		(a.FormRefused || a.Stop != nil && a.Stop.Cause == contract.StopForm || takenBack(j, q.forProduction()) != "")
}

// stopForProduction sends back work that was already running rebuilt when a
// production job asked for its result.
func (q *Queue) stopForProduction(w *txn) {
	var fed map[string]bool
	for _, a := range q.attempts {
		j, variants := w.view(a.Ref.Job), q.variants[a.Ref.Job]
		if j == nil || j.State.Terminal() || a.Stop != nil || a.EndedAt != nil || a.Variant < 0 || a.Variant >= len(variants) ||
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

// startJudging settles the checks whose pieces have all ended. Reading the
// results can take a while, so it happens in the background.
func (q *Queue) startJudging(ctx context.Context) {
	var ready []*store.Job
	q.mu.Lock()
	for _, j := range q.jobs {
		if j.Spec.Check != nil && len(j.Children) > 0 && !j.State.Terminal() && !slices.ContainsFunc(j.Children, func(id string) bool { return q.jobs[id] != nil }) {
			ready = append(ready, j)
		}
	}
	q.mu.Unlock()
	if len(ready) == 0 || !q.judging.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer q.judging.Store(false)
		for _, j := range ready {
			if err := q.judgeCheck(ctx, j); err != nil && ctx.Err() == nil {
				log.Printf("queue: check %s: %v", j.ID, err)
			}
		}
	}()
}

func (q *Queue) judgeCheck(ctx context.Context, parent *store.Job) error {
	pieces := map[string]*store.Job{}
	for i, id := range parent.Children {
		if pieces[parent.Spec.FanOut.Pieces[i].Key] = q.storedJob(id); pieces[parent.Spec.FanOut.Pieces[i].Key] == nil {
			return errors.New("piece " + id + " is gone")
		}
	}
	verdicts := map[string]contract.FormResult{}
	var says []string
	matched := 0
	for _, p := range parent.Spec.FanOut.Pieces {
		if p.Form.Mode != contract.FormChecked {
			continue
		}
		v, err := q.judge(ctx, pieces, p.Key)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil { // a result that can't be read now won't be there later
			v = contract.FormResult{Unsettled: "a result could not be read: " + err.Error()}
		}
		switch verdicts[p.Key] = v; {
		case v.Shown:
			matched++
			says = append(says, "matches on "+p.Key)
		case v.Refused != "":
			says = append(says, "stays off "+p.Key+": "+v.Refused)
		default:
			says = append(says, "showed nothing for "+p.Key+": "+v.Unsettled)
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.tx(func(w *txn) error {
		if j := w.view(parent.ID); j == nil || j.State.Terminal() {
			return nil // cancelled while this was reading
		}
		for on, v := range verdicts {
			if r := pieces[on].FormReport; r != nil {
				v.Program, v.Version = parent.Spec.Check.Program, r.Version
				w.formVerdict(parent.ID, "", r.Variant, v)
			}
		}
		state, code := contract.StateSucceeded, ""
		if matched == 0 {
			state, code = contract.StateFailed, "check_no_match"
		}
		q.finish(w, w.job(parent.ID), state, code, strings.Join(says, "; "))
		return nil
	})
}

// judge compares one rebuilt piece of a check with the one that ran as written.
func (q *Queue) judge(ctx context.Context, pieces map[string]*store.Job, on string) (verdict contract.FormResult, err error) {
	refuse := func(why string) (contract.FormResult, error) { return contract.FormResult{Refused: why}, nil }
	unsettled := func(why string) (contract.FormResult, error) { return contract.FormResult{Unsettled: why}, nil }
	written, run := pieces[string(contract.FormWritten)], pieces[on]
	r := run.FormReport
	switch {
	case r != nil && r.Refused != "":
		return refuse(r.Refused)
	case written.State != contract.StateSucceeded:
		return unsettled("it did not finish as written either: " + written.Reason)
	case run.State != contract.StateSucceeded && run.ExitCode != nil && *run.ExitCode != 0:
		return refuse("the program failed there: " + run.Reason)
	case run.State != contract.StateSucceeded || r == nil:
		return unsettled("it did not finish there: " + run.Reason)
	case r.Mismatch != "":
		return refuse("a step gave a wrong answer there: " + r.Mismatch)
	case run.Spec.Extension != "":
		// It ran, so the extension's own check passed there first. That is
		// the rule for its ordinary jobs, and there is no second one.
		return contract.FormResult{Shown: true}, nil
	case r.Checked == 0:
		return unsettled("none of its work was seen to run on that GPU")
	}
	reference := q.outputs(ctx, written)
	// Only the comparison can show the form wrong. An answer that says
	// nothing can still not show it right.
	weak, err := anygpu.TooLittle(reference)
	if err != nil {
		return verdict, err
	}
	var noise []anygpu.Files
	for n := range noiseRuns {
		// Runs of two translations say nothing of either.
		if p := pieces[fmt.Sprintf("%s-noise-%d", on, n+1)]; p.State == contract.StateSucceeded && p.FormReport != nil && p.FormReport.Version == r.Version {
			noise = append(noise, q.outputs(ctx, p))
		}
	}
	// A run is asked for only if those before it settle nothing.
	result, why := anygpu.NeedsNoise, ""
	for n := 0; n <= len(noise) && result == anygpu.NeedsNoise; n++ {
		if result, why, err = anygpu.Compare(reference, q.outputs(ctx, run), noise[:n]...); err != nil {
			return verdict, err
		}
	}
	unseen := ""
	if n := append(slices.Clone(r.Unchecked), r.Blank...); len(n) > 0 {
		unseen = "; the check of each operation could not judge " + strings.Join(n, ", ")
	}
	switch {
	case result == anygpu.Same && weak:
		return unsettled("its result says too little to prove anything" + unseen)
	case result == anygpu.Same && len(r.Unchecked) > 0:
		// Files that match by chance or hide an error say nothing about the next job's.
		return unsettled("its result matches, but nothing could judge " + strings.Join(r.Unchecked, ", "))
	case result == anygpu.Same:
		return contract.FormResult{Shown: true}, nil
	case r.Random:
		return refuse("its answer can't be checked: it draws random numbers, which each GPU maker draws differently (" + why + ")" + unseen)
	case result == anygpu.NeedsNoise:
		return unsettled("too few of its noise runs finished: " + why + unseen)
	case result == anygpu.Unproven:
		return refuse("its answer can't be checked: " + why + unseen)
	}
	return refuse("it gives a different answer there: " + why + unseen)
}

func (q *Queue) outputs(ctx context.Context, j *store.Job) anygpu.Files {
	out := anygpu.Files{}
	for name, ref := range j.Outputs {
		out[name] = func() (io.ReadCloser, error) { return q.cfg.Blobs.Open(ctx, ref) }
	}
	return out
}
