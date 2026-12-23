package install

import (
	"encoding/json"
	"io"
	"sync"
)

// Step is one line of join progress the personal apps draw: a step id, its
// state and what it is doing now. Apps read one JSON object per stdout line.
//
// Steps, in order: find (the fleet on the network or at the code's
// address), verify (the join code), then on Windows wsl (WSL2 itself), linux (the dedicated
// WSL2 distro) and sandbox (its runtime and job sandbox), on a Mac install
// (the worker), and last register (with the fleet, Off). Qualification
// checks follow as their own command.
type Step struct {
	ID     string    `json:"step"`
	State  StepState `json:"state"`
	Detail string    `json:"detail,omitempty"`
	// Done and Total count bytes or items when the step can measure them.
	Done  int64 `json:"done,omitempty"`
	Total int64 `json:"total,omitempty"`
}

type StepState string

const (
	StepRunning StepState = "running"
	StepDone    StepState = "done"
	StepFailed  StepState = "failed"
)

// stepWriter writes steps as JSON lines; a nil writer discards them.
func stepWriter(w io.Writer) func(Step) {
	if w == nil {
		return func(Step) {}
	}
	var mu sync.Mutex
	enc := json.NewEncoder(w)
	return func(s Step) {
		mu.Lock()
		defer mu.Unlock()
		enc.Encode(s)
	}
}

// runStep reports id running, runs f, then done or failed with the error.
func runStep(step func(Step), id, detail string, f func() error) error {
	step(Step{ID: id, State: StepRunning, Detail: detail})
	if err := f(); err != nil {
		step(Step{ID: id, State: StepFailed, Detail: err.Error()})
		return err
	}
	step(Step{ID: id, State: StepDone})
	return nil
}
