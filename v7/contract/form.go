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
	// a known-good result here. Until then it can only run as a trial.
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
