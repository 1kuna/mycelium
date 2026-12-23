package contract

import "slices"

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
}

// FormResult is a verdict on one form of one kind of work. With neither Shown
// nor Refused, a real job of that kind used the form.
type FormResult struct {
	Program WorkKey `json:"program,omitempty"` // the kind of work
	Version string  `json:"version,omitempty"`
	From    string  `json:"from,omitempty"` // the lane's From, for files that follow a job
	Shown   bool    `json:"shown,omitempty"`
	Refused string  `json:"refused,omitempty"`
	// A proof made on some jobs is only a sample of its kind. Each check that
	// matches lets twice as many results through before the next one is due,
	// so what an unseen mismatch could touch stays in step with the evidence.
	Checks int `json:"checks,omitempty"` // that matched
	Used   int `json:"used,omitempty"`   // results since the last of them
}

// Holds reports whether real work may use the form now. When a check is due,
// the form goes back to being a trial until one matches again.
func (f FormResult) Holds() bool { return f.Shown && f.Used < 1<<min(f.Checks, 30) }

// Then is what is known after one more verdict or use. The first refusal of a
// version stands: no later match takes it back.
func (f FormResult) Then(next FormResult) FormResult {
	same := f.Version == next.Version && f.Program == next.Program
	switch {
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
func (v Variant) FormBlocker(i Inventory, e Estimate) string {
	switch {
	case v.Form == nil:
		return ""
	case !i.CanRunForm(v):
		return "the worker cannot run this form"
	case e.Refused != "":
		return e.Refused
	case v.Form.Check && !e.Shown:
		return "not yet shown to give the same answer there"
	}
	return ""
}

// Trial runs: the ordinary one, and one with rounding-sized noise that shows
// how far the program's own answer moves.
const (
	TrialCheck = "check"
	TrialNoise = "noise"
)
