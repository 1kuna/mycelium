// Package placement decides where waiting work starts, which running work
// stops or moves, and why each waiting job waits. Place is a pure function of
// one snapshot of stored facts: no lock, no I/O and one clock reading. Every
// derived value (expected sizes, free room, rank, fair share, fences) is
// computed here when asked and never stored.
//
// Memory follows the memory v2 design (docs/design-memory-v2.md, MY-60).
// Quantities are GiB.
package placement

import "time"

// Clock is the queue's injected clock. Place reads it once.
type Clock interface{ Now() time.Time }

type Snapshot struct {
	Machines []Machine
	Jobs     []Job // Live jobs: queued, paused, waiting upstream, running and stopping.
	Policy   Policy
}

type Policy struct {
	Tiers    []Tier // Highest first. Empty means production, then everything else.
	Projects map[string]Project
}

// Tier selectors are "project/class" with "*" for any part.
type Tier struct {
	Name      string
	Selectors []string
}

type Project struct {
	Weight        float64 // Rank within a tier (MY-68, MY-70); zero means 1.
	MaxConcurrent int     // Zero means no limit.
}

// Machine is one worker's latest report plus the queue's facts about it.
type Machine struct {
	ID, OS, Arch string
	Cores        int
	Slots        int  // Concurrent attempts the worker accepts; zero means no limit.
	Gone         bool // Departed, leaving or taken off-limits: no new work.
	Builder      bool // Prepares environments for work that runs here.
	Environments []string
	Preparing    []Preparation // Issued preparations not yet reported prepared.
	Isolation    []string
	RAM          Pool
	Cards        []Card
	Disks        []Disk // The first volume guards admission.
}

// Pool is one memory pool's latest sample. Free is above keep: negative means
// the pool is inside its keep.
type Pool struct {
	Free     float64
	Capacity float64  // The allowance: the most this pool holds for jobs.
	Forecast *float64 // Free one reaction time ahead, when the worker forecasts.
	// Stale is a sample older than one check-in. The caller fills Free from
	// the host's fresh reading; a stale sample stops nothing.
	Stale bool
	// Unknown is a pool with no reading at all; it admits nothing.
	Unknown bool
	Usage   map[AttemptKey]Usage
}

// Usage is one attempt's sample in a pool. An attempt absent from the map is
// not in the sample yet.
type Usage struct {
	Footprint, HighWater float64
	Sampled              bool
}

type AttemptKey struct {
	Job     string
	Attempt int
}

// Card is an accelerator. A unified card uses the machine's RAM pool, so its
// own Pool is unused.
type Card struct {
	ID, Backend string
	Unified     bool
	Off         bool   // Quarantined by the worker or disabled by the operator.
	OffReason   string // What took it out, for the explanation.
	Pool
}

type Disk struct {
	ID          string
	Free, Floor float64
}

type Preparation struct {
	Environment, Job string
	Cores            int
}

type Job struct {
	ID, Project, Class string
	QueuedAt           time.Time
	Paused             bool
	NeedsYou           string // A problem only the submitter can fix.
	Upstream           string // An unfinished prerequisite.
	Continuation       bool   // Its earlier stages are done (stage ordering).
	Resumable          bool
	Environment        string // Key of the environment it runs in; empty for none.
	Needs              Needs
	History            []Run     // Clean runs of the same work, oldest first.
	Attempts           []Attempt // This job's attempts, oldest first.
}

type Needs struct {
	Backends   []string // Accepted accelerator backends; "any" accepts every one. Empty is CPU work.
	Cores      int      // Zero means one.
	MinRAM     float64  // Hard floors the submitter declared.
	MinCard    float64
	CardHint   float64 // Declared card memory: only a hint for how many cards.
	Targets    []Target
	Pin        Pin
	Exclusive  string // "", "device" or "host".
	Scratch    float64
	Isolation  []string
	AvoidUntil map[string]time.Time // Machines it failed on, avoided until then.
}

type Target struct{ OS, Arch string }

// Pin is the one reasoned hard placement requirement.
type Pin struct{ Machine, Device, Target string }

// Run is one clean completed run: the peak per pool and how long it took.
// Card is per card.
type Run struct {
	Platform  string
	RAM, Card float64
	Took      time.Duration
}

// Attempt facts. RAM and Card are the expected sizes it was started with.
type Attempt struct {
	Number                      int
	Machine, Platform           string
	Devices                     []string
	Cores                       int
	RAM, Card                   float64
	HighWaterRAM, HighWaterCard float64
	Started                     time.Time
	Live                        bool // Running or stopping: it holds its resources until release.
	Stopping                    bool
	StopCause                   string // "memory" for a memory stop, "priority" for a release.
	StopFor                     string // The demand a release serves.
	Ended                       string // "memory" for a memory stop, "lost" for a lost attempt.
}

func (j *Job) live() *Attempt {
	if n := len(j.Attempts); n > 0 && j.Attempts[n-1].Live {
		return &j.Attempts[n-1]
	}
	return nil
}
