package contract

import "slices"

// Typed is a second copy of a command that somebody typed on Machine, where the
// first one runs as it would without a queue. Its files, tools and environment
// are that machine's and never pass through the queue: whoever runs it asks the
// waiting command, which reports itself as the Body named Call.
type Typed struct {
	Call    string `json:"call"`
	Machine string `json:"machine"`
}

// TypedProject has the jobs of typed commands. Each one's submission key is its Call.
const TypedProject = "default"

// Blocker says why the command can't run on this lane of machine, or "".
func (t *Typed) Blocker(machine string, lane ExecutionLane) string {
	switch {
	case t == nil:
	case t.Machine == machine:
		return "it runs there already, as typed"
	case slices.Contains(lane.Sandbox, SandboxGuest):
	default:
		return "this machine can't show it the files of the one it was typed on"
	}
	return ""
}

// From is the machine it was typed on, "" for any other job.
func (t *Typed) From() string {
	if t == nil {
		return ""
	}
	return t.Machine
}
