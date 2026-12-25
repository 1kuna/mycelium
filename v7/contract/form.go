package contract

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// Form says how a Variant that nobody wrote came to be. The queue derives
// it from a variant the author did write, and a worker that lists its Kind
// can run it. A nil Form is the author's own variant.
type Form struct {
	Kind string `json:"kind"`           // what the worker must be able to do: FormGPU, FormGuest, ...
	From string `json:"from,omitempty"` // what it was written for, e.g. "cuda"
	// Check marks a form whose program is not the one the author ran. No job
	// runs in it until Estimate.Shown says a check (FormCheck) of this kind of
	// work matched, and production never does.
	Check bool `json:"check,omitempty"`
	// Mode is set on a piece of such a check, which runs in this form only.
	Mode FormMode `json:"mode,omitempty"`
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

// FormCheck makes a fan-out the check of one job's program on other makers'
// GPUs. Its pieces are ordinary jobs: the program as written, and rebuilt for
// each of those GPUs once plainly and a few times with noise. When it ends the
// queue compares their outputs, and the verdict holds for the job's kind.
type FormCheck struct {
	Job     string  `json:"job"` // where the program came from
	Program WorkKey `json:"program"`
	Work    WorkKey `json:"work"`
}

// FormRun says which way one piece of a check runs its program.
type FormRun struct {
	On   string   `json:"on"` // the GPU platform
	Mode FormMode `json:"mode"`
}

type FormMode string

const (
	FormWritten FormMode = "written"
	FormChecked FormMode = "check" // rebuilt, with every kind of operation checked
	FormNoise   FormMode = "noise" // the same with rounding-sized noise, which shows how far the answer moves by itself
)

// CanRunForm reports whether this machine's worker has the feature v needs.
// Moving off a pin needs only an attempt-private root, which every worker has.
func (i Inventory) CanRunForm(v Variant) bool {
	return v.Form == nil || v.Form.Kind == FormAway || slices.Contains(i.Forms, v.Form.Kind)
}

// FormReport is what the worker saw when it ran a derived form. Of an ordinary
// job it says how much of the work was checked, over every run its result came through.
type FormReport struct {
	Variant  string `json:"variant,omitempty"`  // VariantKeyOn the machine, set by the queue
	Version  string `json:"version,omitempty"`  // of the feature that made the form; a proof belongs to it
	Refused  string `json:"refused,omitempty"`  // why it can't run there
	Mismatch string `json:"mismatch,omitempty"` // a step of the program that gave a wrong answer
	Random   bool   `json:"random,omitempty"`   // it drew random numbers, which each GPU maker draws differently
	Checked  int    `json:"checked,omitempty"`  // operations on this GPU that were compared with the processor's answer
	Skipped  int    `json:"skipped,omitempty"`  // calls a check was meant for that could not be judged, or not within the job's memory and time
	Kinds    int    `json:"kinds,omitempty"`    // of operations it was seen to use
	// NeverJudged counts those of them no check said anything about, and Never names the first.
	NeverJudged int      `json:"never_judged,omitempty"`
	Never       []string `json:"never,omitempty"`
	// Unchecked names operations nothing could judge. While there are any, the
	// form is unproven, whatever its files say.
	Unchecked []string `json:"unchecked,omitempty"`
	// Blank names operations that agreed, but gave the same number all over.
	Blank []string `json:"blank,omitempty"`
}

// After adds what an earlier run saw that this one went on from.
func (r FormReport) After(p *FormReport) *FormReport {
	if p == nil || p.Variant != r.Variant || p.Version != r.Version {
		return &r
	}
	both := func(a, b []string) []string {
		a = append(slices.Clone(a), b...)
		slices.Sort(a)
		a = slices.Compact(a)
		return a[:min(len(a), 20)]
	}
	r.Mismatch, r.Refused, r.Random = cmp.Or(r.Mismatch, p.Mismatch), cmp.Or(r.Refused, p.Refused), r.Random || p.Random
	r.Checked, r.Skipped, r.Kinds = r.Checked+p.Checked, r.Skipped+p.Skipped, max(r.Kinds, p.Kinds)
	r.Never, r.Unchecked, r.Blank = both(r.Never, p.Never), both(r.Unchecked, p.Unchecked), both(r.Blank, p.Blank)
	r.NeverJudged = max(r.NeverJudged, p.NeverJudged, len(r.Never)) // unjudged in one of its runs
	return &r
}

// String says how much of a rebuilt job's work was checked.
func (r FormReport) String() string {
	never := ""
	if r.NeverJudged > 0 {
		never = " (" + strings.Join(r.Never, ", ")
		if r.NeverJudged > len(r.Never) {
			never += ", ..."
		}
		never += ")"
	}
	return fmt.Sprintf("rebuilt for this GPU: %d of its calls checked, %d left unchecked, %d of %d kinds of operations never judged%s", r.Checked, r.Skipped, r.NeverJudged, r.Kinds, never)
}

// FormResult is a verdict on one form of one kind of work.
type FormResult struct {
	Program   WorkKey `json:"program,omitempty"` // the kind of work
	Version   string  `json:"version,omitempty"`
	From      string  `json:"from,omitempty"` // the lane's From, for files that follow a job
	Shown     bool    `json:"shown,omitempty"`
	Refused   string  `json:"refused,omitempty"`
	Unsettled string  `json:"unsettled,omitempty"` // why a check showed nothing either way
	Withdrawn bool    `json:"withdrawn,omitempty"` // forget what was known
}

// Then is what is known after one more verdict. A refusal stands until it is
// withdrawn: no later match takes it back.
func (f FormResult) Then(next FormResult) FormResult {
	switch {
	case next.Withdrawn:
		return FormResult{}
	case f.Refused != "", next.Unsettled != "" && f.Shown:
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
	case v.Form.Check && !e.Shown:
		return strings.TrimSuffix("not yet shown to give the same answer there: "+e.Unsettled, ": ")
	}
	return ""
}
