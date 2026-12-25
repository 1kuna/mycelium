package contract

import (
	"slices"
	"strings"
	"time"
)

// Form says how a Variant that nobody wrote came to be. The queue derives
// it from a variant the author did write, and a worker that lists its Kind
// can run it. A nil Form is the author's own variant.
type Form struct {
	Kind string `json:"kind"`           // what the worker must be able to do: FormGPU, FormGuest, ...
	From string `json:"from,omitempty"` // what it was written for, e.g. "cuda"
	// Check marks a form whose program is not the one the author ran. Its
	// result counts only once Estimate.Shown says this kind of work matched
	// a known-good result here. Until then it can only run as a trial, and
	// production never runs in it: a later sample may still find it wrong.
	Check bool `json:"check,omitempty"`
	// Private runs the attempt with everything it stages, builds and writes
	// under its own root, deleted when it ends. It is how a job pinned for its
	// data can run on a machine that may not keep that data.
	Private bool `json:"private,omitempty"`
}

const (
	FormGPU   = "gpu"   // rebuilt for the GPU that is there
	FormGuest = "guest" // runs in the small Linux guest
	FormFiles = "files" // its files, tools and environment follow it
	FormAway  = "away"  // off its pinned machine, deleted after the run
)

func (f *Form) key() string {
	if f == nil {
		return ""
	}
	if f.From != "" {
		return "/" + f.Kind + "-from-" + f.From
	}
	return "/" + f.Kind
}

// WrittenKey reports whether a variant key names a program run as its author
// wrote it, not one rebuilt from it.
func WrittenKey(variant string) bool { return !strings.Contains(variant, "-from-") }

// RebuiltBy names what made a result, or a checkpoint, that no program run as
// written made alone: the form, the kind of work and the translation it ran
// under. A verdict is about exactly these three.
type RebuiltBy struct {
	Form    string   `json:"form"` // variant key
	Program WorkKey  `json:"program,omitempty"`
	Version string   `json:"version,omitempty"`
	Pieces  []string `json:"pieces,omitempty"`  // of a fan-out: those made by it
	Refused string   `json:"refused,omitempty"` // only in replies: why that form was found wrong since
}

// Same reports whether one verdict is about both.
func (r RebuiltBy) Same(o RebuiltBy) bool {
	return r.Form == o.Form && r.Program == o.Program && r.Version == o.Version
}

// Platforms are the GPU platform the form runs on and the one it was written for.
func (r RebuiltBy) Platforms() (on, from string) {
	on, from, _ = strings.Cut(r.Form, "/"+FormGPU+"-from-")
	if parts := strings.Split(on, "/"); len(parts) > 2 {
		on = parts[2]
	}
	return on, from
}

// AddRebuilt is list with each of more in it once, leaving list as it was.
func AddRebuilt(list []RebuiltBy, more ...RebuiltBy) []RebuiltBy {
	out := slices.Clone(list)
	for _, r := range more {
		i := slices.IndexFunc(out, r.Same)
		if i < 0 {
			out = append(out, r)
			continue
		}
		for _, piece := range r.Pieces {
			if !slices.Contains(out[i].Pieces, piece) {
				out[i].Pieces = append(slices.Clip(out[i].Pieces), piece)
			}
		}
	}
	return out
}

// RefusedResult tells the owner of a finished job that a form its result came
// from has been found wrong since, and what to do. Both are empty for others.
// Pieces of a fan-out have results of their own, even when it failed.
func (j Job) RefusedResult() (reason, next string) {
	if j.State != StateSucceeded && (j.FanOut == nil || !j.State.Terminal()) {
		return "", ""
	}
	i := slices.IndexFunc(j.RebuiltBy, func(r RebuiltBy) bool { return r.Refused != "" })
	if i < 0 {
		return "", ""
	}
	r := j.RebuiltBy[i]
	on, from := r.Platforms()
	what := "its result"
	if len(r.Pieces) > 0 {
		what = "the result of " + strings.Join(r.Pieces, ", ")
	}
	next = "run it again with --platform " + from + " and a new --key"
	if d := j.Dependency; d != nil && slices.ContainsFunc(d.RebuiltBy, r.Same) {
		what, next = "a result it was made from", "do what myce status "+d.Job+" says, then run this one after it with a new --key"
	}
	return what + " comes from a program written for " + from + " and rebuilt for " + on + ", which was found wrong there later: " + r.Refused, next
}

// FormBuild says which form of which kind of work an environment is rebuilt
// for. How the build ends is a fact about that form, never about a job.
type FormBuild struct {
	Job     string  `json:"job"`
	Work    WorkKey `json:"work"`
	Program WorkKey `json:"program"`
	Variant string  `json:"variant"` // VariantKeyOn the machine
}

// TrialTier ranks unproven runs and what is built for them behind every real
// job, added engines included.
var TrialTier = BuildTier(true, "", "") + 1

// CanRunForm reports whether this machine's worker has the feature v needs.
// Moving off a pin needs only an attempt-private root, which every worker has.
func (i Inventory) CanRunForm(v Variant) bool {
	return v.Form == nil || v.Form.Kind == FormAway || slices.Contains(i.Forms, v.Form.Kind)
}

// FormReport is what the worker saw when it ran a derived form.
type FormReport struct {
	Version  string `json:"version,omitempty"`  // of the feature that made the form; a proof belongs to it
	Refused  string `json:"refused,omitempty"`  // why it can't run there
	Mismatch string `json:"mismatch,omitempty"` // a step of the program that gave a wrong answer
	Random   bool   `json:"random,omitempty"`   // it drew random numbers, which each GPU maker draws differently
	Checked  int    `json:"checked,omitempty"`  // operations on this GPU that were compared with the processor's answer
	// Unchecked names operations nothing could judge. While there are any, the
	// form is unproven, whatever its files say.
	Unchecked []string `json:"unchecked,omitempty"`
	// Blank names operations that agreed, but gave the same number all over.
	Blank []string `json:"blank,omitempty"`
}

// FormResult is a verdict on one form of one kind of work. With none of
// Shown, Refused and Unsettled, a real job of that kind used the form.
type FormResult struct {
	Program WorkKey `json:"program,omitempty"` // the kind of work
	Version string  `json:"version,omitempty"`
	From    string  `json:"from,omitempty"` // the lane's From, for files that follow a job
	Shown   bool    `json:"shown,omitempty"`
	Refused string  `json:"refused,omitempty"`
	// A proof made on some jobs is only a sample of its kind. The first check
	// that matches lets two results through before the next one is due, and
	// every later one four. The number must not keep growing: where one input
	// in ten differs, doubling lets ever more wrong answers out before a check
	// meets one, while a fixed number lets out about that number.
	Checks int `json:"checks,omitempty"` // that matched
	Used   int `json:"used,omitempty"`   // results since the last of them
	// Unsettled is why a try showed nothing either way, such as a download that
	// failed. It is tried again, but each such try in a row waits twice as long.
	Unsettled string    `json:"unsettled,omitempty"`
	Tries     int       `json:"tries,omitempty"`
	After     time.Time `json:"after,omitzero"`
}

// Left is how many more results real work may take from the form. At zero a
// check is due, and it goes back to being a trial until one matches again.
func (f FormResult) Left() int {
	if !f.Shown {
		return 0
	}
	return max(0, 2*min(f.Checks, 2)-f.Used)
}

const maxFormRetry = 24 * time.Hour

// Then is what is known after one more verdict or use. The first refusal of a
// version stands: no later match takes it back.
func (f FormResult) Then(next FormResult, at time.Time) FormResult {
	same := f.Version == next.Version && f.Program == next.Program
	switch {
	case next.Unsettled != "":
		if !same {
			f = FormResult{Program: next.Program, Version: next.Version, From: next.From}
		}
		f.Unsettled, f.After = next.Unsettled, at.Add(min(EnvironmentRetryDelay<<min(f.Tries, 20), maxFormRetry))
		f.Tries++
		return f
	case next.Refused != "":
		return next
	case next.Shown && same:
		if f.Refused != "" {
			return f
		}
		next.Checks, next.Used = f.Checks+1, 0
	case next.Shown:
		next.Checks, next.Used = 1, 0
	case same:
		f.Used++
		return f
	default:
		return f
	}
	return next
}

// FormBlocker says why a planner may not put a job on form v there, given what
// is known about it; "" means it may.
func (v Variant) FormBlocker(e Estimate) string {
	switch {
	case v.Form == nil:
		return ""
	case e.Refused != "":
		return e.Refused
	case v.Form.Check && e.FormLeft <= 0:
		return strings.TrimSuffix("not yet shown to give the same answer there: "+e.Unsettled, ": ")
	}
	return ""
}

// Trial runs: the ordinary one, and one with rounding-sized noise that shows
// how far the program's own answer moves.
const (
	TrialCheck = "check"
	TrialNoise = "noise"
)
