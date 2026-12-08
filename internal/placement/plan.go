package placement

import (
	"fmt"
	"slices"
	"time"
)

// Plan is what the queue applies: starts, preparations and stops, and one
// reason for every waiting job without a start.
type Plan struct {
	Revision uint64 // The snapshot's queue revision.
	Starts   []Start
	Prepares []Prepare
	Stops    []Stop
	Waiting  map[string]Reason
	// Here is, for each ready or paused job, each machine's reason the job
	// can't start there at its turn in this pass; an empty Reason means it
	// fits there. It is the plan's own answer to "why not here".
	Here map[string]map[string]Reason
}

// Rules reports whether the reason rules the machine out for the job
// rather than making it wait for room, preparation or an owner.
func (r Reason) Rules() bool { return r.Kind == CannotRun || r.Kind == NeedsYou }

// Uses reports whether work with these needs runs on one slot of a machine:
// the CPU route ("cpu") for CPU work or opted-in fallback, or an accepted
// card (device "" is a host without per-card inventory).
func (n Needs) Uses(backend, device string) bool {
	if backend == "cpu" {
		return len(n.Backends) == 0 || slices.Contains(n.Backends, "cpu")
	}
	return accepts(n.Backends, backend) && (n.Pin.Device == "" || device == "" || n.Pin.Device == device)
}

// Fence is what applying one action must still find true. The adapter
// rechecks it under the queue lock and drops the action when it fails, then
// plans again rather than repairing the action:
//   - the queue revision is the one the plan was made at, so no fact the
//     plan read has changed;
//   - for a start or preparation, the worker session the plan saw still
//     holds the machine, so a restarted worker never receives an offer made
//     to its previous process;
//   - for a stop, the job's live attempt is still Attempt under the victim's
//     own Session, so a stale stop never reaches the retry and a stop for an
//     old process's attempt never lands on its successor;
//   - a start or preparation that waits on a release starts only once the
//     release is confirmed (the plan never offers one before it).
type Fence struct {
	Revision         uint64
	Machine, Session string
	Job              string
	Attempt          int // The attempt a stop ends; zero for a start or preparation.
}

// Holds reports whether the fence still matches the queue's current
// revision, the session (the machine's current one for a start or
// preparation, the victim attempt's own for a stop), and the attempt the
// action names (zero for a start or preparation).
func (f Fence) Holds(revision uint64, session string, attempt int) bool {
	return f.Revision == revision && f.Session == session && f.Attempt == attempt
}

// Start assigns a job to a machine. RAM and Card are its charges (Card per
// device); PriorPeak is the largest high-water of its earlier attempts there.
type Start struct {
	Job, Machine, Platform string
	Devices                []string
	Cores                  int
	RAM, Card, PriorPeak   float64
	// Measured is an offer spent from a measured pool (the queue's
	// MemoryPools.MeasuredRAM): a first run starts at its floor there.
	Measured    bool
	Solitary    bool
	MinimumRAM  float64
	RAMEvidence string
	Fence       Fence
}

// Prepare builds a job's environment on the machine it will run on. A
// device setup names its card, which it holds until it reports prepared.
type Prepare struct {
	Job, Machine, Environment string
	Backend, Target           string
	Cores                     int
	Device                    string
	Fence                     Fence
}

// Stop ends a running attempt or an authorized preparation. Save asks
// resumable work to save first.
type Stop struct {
	Job         string
	Attempt     int
	Machine     string
	Preparation string // Exact build launch ID; empty for a payload attempt.
	// Cause is "memory", "priority" (a higher tier's release), "rank" (rank
	// reclaim, #2660) or "move" (MY-26). Only "priority" counts toward
	// production's repeated-stop protection.
	Cause     string
	Pool, For string // The short pool, or the demand a release serves.
	// Trigger is what made the pool short: "host_pressure", "below_reserve"
	// or "attempt_forecast".
	Trigger      string
	Save         bool
	Grace        time.Duration
	Need, Free   float64
	Keep         float64 // The short pool's reserve.
	Expected     float64 // The victim's expected size in that pool.
	Peak         float64 // The victim's sampled peak there.
	Overshoot    float64
	Forecast     float64
	ForecastUsed bool
	// Destination is where a moved job resumes, chosen jointly with the
	// plan's other moves (MY-26).
	Destination string
	// Guard is the rank-reclaim protection the moved job earns (#2660).
	Guard time.Duration
	Fence Fence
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

// Owner is who acts next on a wait. The values are the queue's public hold
// owners.
type Owner string

const (
	OwnerMycelium Owner = "queue"         // Mycelium itself: it must bound the wait with By.
	OwnerYou      Owner = "consumer"      // The job's submitter.
	OwnerUpstream Owner = "producer"      // The job that produces a required input.
	OwnerOperator Owner = "operator"      // The machine's owner or operator.
	OwnerStorage  Owner = "storage owner" // Whoever runs the shared storage.
	OwnerPolicy   Owner = "queue owner"   // Whoever sets project and fleet policy.
	// OwnerWork is other work holding what the job waits for: an attempt or
	// preparation there, or a higher-ranked head the room is kept for.
	OwnerWork Owner = "other work"
)

// Reason explains one waiting job. Code names the check; Need and Free are in
// GiB, or cores and slots for those codes. Owner acts next and Clears is what
// ends the wait. By is when a Mycelium-owned wait should have cleared, from a
// measurement: a release grace, the machine's next report, or a head's
// expected start. Until is when a retry timer lets the job back; a timer is
// not a measurement, so it never sets By.
type Reason struct {
	Kind       Wait
	Code       string
	Machine    string
	Device     string
	Detail     string
	Need, Free float64
	Owner      Owner
	Clears     string
	By         time.Time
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

// waitFor is a wait for room on r, a physical limit: work there holds the
// room it lacks, or with none there, the machine's own use does.
func (r *room) waitFor(code string, need, free float64, unit string) Reason {
	why := Reason{Kind: WaitingForRoom, Code: code, Machine: r.m.ID, Need: need, Free: free,
		Owner: OwnerOperator, Clears: "the machine's own use leaves room",
		Detail: fmt.Sprintf("needs %s %s, %s free", trim(need), unit, trim(free))}
	if len(r.holders) > 0 || r.m.OccupiedCores > 0 || r.m.OccupiedSlots > 0 || r.m.RAM.OutsideCommitment > 0 {
		why.Owner, why.Clears = OwnerWork, "work there releases its room"
	}
	return why
}

func cannot(code, machine, detail string) Reason {
	return Reason{Kind: CannotRun, Code: code, Machine: machine, Detail: detail}
}

func trim(v float64) string { return fmt.Sprintf("%.4g", v) }
