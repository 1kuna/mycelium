package core

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log"
	"maps"
	"slices"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// trialsSetting holds the form checks still without a verdict.
const trialsSetting = "core.trials"

// startTrial runs job st.Job once more in a form not yet shown right. The run
// is its own job, so nothing it does can reach the job it checks: that job
// keeps its place, its attempts and its result.
func (q *Queue) startTrial(w *txn, st contract.Start, order int) {
	src := w.view(st.Job)
	variants := q.variants[st.Job]
	if w.replicated() || src == nil || src.Trial != nil || src.Spec.Class == "production" || st.Variant < 0 || st.Variant >= len(variants) || variants[st.Variant].Form == nil {
		return
	}
	v := variants[st.Variant]
	t := store.Trial{Job: newID(), Source: src.ID, Work: q.work(src), Program: q.program(src), Variant: contract.VariantKey(v), Machine: st.Machine, Kind: contract.TrialCheck}
	for _, other := range w.pendingTrials() {
		if other.Program != t.Program || other.Variant != t.Variant {
			continue
		}
		if !other.NeedsNoise || t.Check != "" {
			return // one at a time
		}
		// The noise run must repeat the same work, whichever job asked.
		t.Kind, t.Check, t.Source = contract.TrialNoise, other.Job, other.Source
		if src = w.view(t.Source); src == nil {
			if src = q.storedJob(t.Source); src == nil {
				return
			}
		}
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

// formFault says why an attempt's form, rather than its job, was at fault. A
// command that fails in a translated program gets the benefit of the doubt
// and runs again as written; if it fails there too, the job is at fault.
func (q *Queue) formFault(a *store.Attempt, outcome contract.Outcome, cause *contract.Cause) string {
	variants := q.variants[a.Ref.Job]
	if a.Variant < 0 || a.Variant >= len(variants) || variants[a.Variant].Form == nil || cause == nil {
		return ""
	}
	if cause.Code == contract.CauseFormRefused {
		return cmp.Or(cause.Reason, "it can't run there")
	}
	if cause.Code == contract.CauseQualificationFailed {
		return "the extension's own check does not pass there"
	}
	if variants[a.Variant].Form.Check && outcome == contract.OutcomeJobFault && (cause.Class == "command_exit" || cause.Operation == "outputs") {
		return cmp.Or(cause.Reason, "the program failed there")
	}
	return ""
}

func (w *txn) trialEnded(j *store.Job, outcome contract.Outcome, cause *contract.Cause, res *contract.AttemptResult, fault string) {
	w.setTrials(func(t store.Trial) (store.Trial, bool) {
		if t.Job != j.ID {
			return t, true
		}
		if res != nil {
			t.Report = res.Form
		}
		t.Failed = fault
		if cause != nil && cause.Code == contract.CauseFormRefused {
			t.Report = &contract.FormReport{Version: anygpu.Version(), Refused: fault}
		}
		// Stopped or lost: nothing was learned, and it may run again.
		return t, outcome == contract.OutcomeAccepted || fault != ""
	})
}

func (w *txn) formVerdict(job, machine string, work contract.WorkKey, variant string, f contract.FormResult) {
	f.Version = cmp.Or(f.Version, anygpu.Version())
	w.obs = append(w.obs, contract.Observation{Job: job, Work: work, Variant: variant, Machine: machine, At: w.now, Outcome: contract.OutcomePlanned, Form: &f})
	w.observed = append(w.observed, contract.AttemptRef{Job: job})
	w.kick = true
	if f.Refused != "" {
		w.withdrawForm(f.Program, variant)
	}
}

// withdrawForm sends back every job of the kind still running in a form that
// has just been shown wrong. They run again as written. Production never runs
// in a form that needs checking, so none of it is ever here to stop.
func (w *txn) withdrawForm(program contract.WorkKey, variant string) {
	q := w.q
	for _, a := range q.attempts {
		j, variants := w.view(a.Ref.Job), q.variants[a.Ref.Job]
		if j == nil || j.Trial != nil || a.Class == "production" || j.State.Terminal() || a.Stop != nil || a.EndedAt != nil || a.Variant < 0 || a.Variant >= len(variants) ||
			variants[a.Variant].Form == nil || contract.VariantKey(variants[a.Variant]) != variant || q.program(j) != program {
			continue
		}
		q.applyStop(w, contract.Stop{Ref: a.Ref, Cause: contract.StopForm})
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
		if err != nil {
			failures = append(failures, err)
			continue
		}
		q.mu.Lock()
		err = q.tx(func(w *txn) error {
			w.setTrials(func(p store.Trial) (store.Trial, bool) {
				switch {
				case p.Job == t.Job && noise:
					p.NeedsNoise = true
				case p.Job == t.Job:
					return p, false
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
	refuse := func(why string) (contract.FormResult, bool, error) {
		return contract.FormResult{Refused: why}, false, nil
	}
	if r := t.Report; r != nil {
		verdict.Version = r.Version
		if r.Refused != "" {
			return refuse(r.Refused)
		}
	}
	src := q.storedJob(t.Source)
	if src == nil || src.State != contract.StateSucceeded {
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
	reference, candidate := q.outputs(ctx, src), q.outputs(ctx, run)
	var moved anygpu.Files
	if t.Kind == contract.TrialNoise {
		moved = candidate
		check := q.storedJob(t.Check)
		if check == nil {
			return contract.FormResult{}, false, nil
		}
		candidate = q.outputs(ctx, check)
	}
	result, why, err := anygpu.Compare(reference, candidate, moved)
	switch {
	case err != nil:
		return contract.FormResult{}, false, err
	case result == anygpu.Same:
		return contract.FormResult{Shown: true}, false, nil
	case result == anygpu.NeedsNoise:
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
