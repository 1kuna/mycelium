package contract

import "slices"

// Typed is a command that somebody typed on Machine and is waiting for there.
// Its files, tools, environment and typed input are that machine's, wherever
// it runs, and never pass through the queue: whoever runs it asks the waiting
// command, which reports itself as the Body named Call.
type Typed struct {
	Call    string `json:"call"`
	Machine string `json:"machine"`
}

// Blocker says why the command can't run on this lane of machine, or "".
func (t *Typed) Blocker(machine string, lane ExecutionLane) string {
	switch {
	case t == nil:
	case t.Machine == machine && lane.From == "", slices.Contains(lane.Sandbox, SandboxGuest):
	case t.Machine == machine:
		return "it runs there without a guest"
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

// Home says whether machine is the one the command was typed on.
func (t *Typed) Home(machine string) bool { return t != nil && t.Machine == machine }
