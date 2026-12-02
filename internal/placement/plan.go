package placement

import (
	"fmt"
	"time"
)

// Plan is what the queue applies: starts, preparations and stops, and one
// reason for every waiting job without a start.
type Plan struct {
	Starts   []Start
	Prepares []Prepare
	Stops    []Stop
	Waiting  map[string]Reason
}

// Start assigns a job to a machine. RAM and Card are its expected sizes
// (Card per device); PriorPeak is the largest high-water of its earlier
// attempts there.
type Start struct {
	Job, Machine, Platform string
	Devices                []string
	Cores                  int
	RAM, Card, PriorPeak   float64
	Measured               bool // RAM is a measurement, not a first-run estimate.
}

// Prepare builds a job's environment on the machine it will run on.
type Prepare struct {
	Job, Machine, Environment string
	Cores                     int
}

// Stop ends a running attempt. Save asks resumable work to save first.
type Stop struct {
	Job          string
	Attempt      int
	Machine      string
	Cause        string // "memory" or "priority"
	Pool, For    string // The short pool, or the demand a release serves.
	Save         bool
	Grace        time.Duration
	Need, Free   float64
	Overshoot    float64
	Forecast     float64
	ForecastUsed bool
}

// Wait is the kind of a reason, the one line status shows.
type Wait string

const (
	StartingSoon    Wait = "starting soon"
	WaitingForRoom  Wait = "waiting for room"
	Preparing       Wait = "preparing"
	WaitingUpstream Wait = "waiting on upstream"
	PausedByYou     Wait = "paused by you"
	NeedsYou        Wait = "needs you"
	NeedsOwner      Wait = "needs the machine's owner"
	CannotRun       Wait = "can't run anywhere"
)

// Reason explains one waiting job. Code names the check; Need and Free are in
// GiB, or cores and slots for those codes.
type Reason struct {
	Kind       Wait
	Code       string
	Machine    string
	Detail     string
	Need, Free float64
	Until      time.Time
}

func (r Reason) String() string {
	s := string(r.Kind)
	if r.Detail != "" {
		s += ": " + r.Detail
	}
	if r.Machine != "" {
		s += " on " + r.Machine
	}
	return s
}

// Owner is who acts next, and Next what they do.
func (r Reason) Owner() string {
	switch r.Kind {
	case CannotRun, NeedsYou, PausedByYou:
		return "you"
	case NeedsOwner:
		return "machine owner"
	}
	return "mycelium"
}

func (r Reason) Next() string {
	switch r.Kind {
	case CannotRun:
		return "change what the job needs, or add a machine that can run it"
	case NeedsYou:
		return "fix the job and resubmit it"
	case PausedByYou:
		return "resume the job"
	case NeedsOwner:
		return "turn the machine or card back on"
	}
	return "wait"
}

func waitFor(code, machine string, need, free float64, unit string) Reason {
	return Reason{Kind: WaitingForRoom, Code: code, Machine: machine, Need: need, Free: free,
		Detail: fmt.Sprintf("needs %s %s, %s free", trim(need), unit, trim(free))}
}

func cannot(code, machine, detail string) Reason {
	return Reason{Kind: CannotRun, Code: code, Machine: machine, Detail: detail}
}

func trim(v float64) string { return fmt.Sprintf("%.4g", v) }
