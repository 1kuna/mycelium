// Package placement decides where waiting work starts, which running work
// stops or moves, and why each waiting job waits. Place is a pure function of
// one snapshot of stored facts: no lock, no I/O and one clock reading. Every
// derived value (expected sizes, free room, rank, fair share, fences) is
// computed here when asked and never stored.
//
// Admission, sizing and room arithmetic are the queue's: the two-arm host
// room, the route that decides how a first run is sized, hard floors and the
// backfill budget follow main's rules, cited where each is applied. The
// planner's own work is ordering and selection. Quantities are GiB.
package placement

import (
	"path"
	"time"
)

// Clock is the queue's injected clock. Place reads it once.
type Clock interface{ Now() time.Time }

type Snapshot struct {
	Machines []Machine
	Jobs     []Job // Live jobs: queued, paused, waiting upstream, running and stopping.
	Retained []RetainedAttempt
	Service  []Service
	Policy   Policy
	// FirstRuns are the first clean RAM peak of each work on a sizing
	// platform (OS/backend/layout): R6's platform median.
	FirstRuns map[string][]float64
	// Revision is the queue revision the facts were read at. Every action in
	// the plan carries it (see Fence).
	Revision uint64
}

// RetainedAttempt owns resources until the previous execution releases them.
type RetainedAttempt struct {
	Job     Job
	Attempt Attempt
}

// Service is one project's recent service in one tier and resource family,
// as stored: Seconds at At, halving every HalfLife. Zero HalfLife has not
// learned its horizon yet and does not decay.
type Service struct {
	Tier, Family, Project string
	Seconds               float64
	At                    time.Time
	HalfLife              time.Duration
}

type Policy struct {
	Tiers             []Tier // Highest first. Empty means production, then everything else.
	Projects          map[string]Project
	AcceleratorMemory float64 // Installed device memory used by the project share policy.
}

// Tier selectors are "project/class" with "*" for any part.
type Tier struct {
	Name      string
	Selectors []string
}

type Project struct {
	Weight                   float64 // Rank within a tier (MY-68, MY-70); zero means 1.
	MaxConcurrent            int     // Zero means no limit.
	MaxConcurrentExperiments int
	MaxMemoryShare           float64
}

type ProjectUsage struct {
	Active, Experiments int
	ExperimentMemory    float64
}

func (u *ProjectUsage) Add(experiment bool, memory float64) {
	u.Active++
	if experiment {
		u.Experiments++
		u.ExperimentMemory += memory
	}
}

func (p Policy) ProjectHold(j Job, u ProjectUsage) Reason {
	project := p.Projects[j.Project]
	hold := Reason{Kind: WaitingForRoom, Code: "project_limit", Owner: OwnerPolicy, Clears: "a running job of its project finishes"}
	switch {
	case project.MaxConcurrent > 0 && u.Active >= project.MaxConcurrent:
		hold.Need = float64(project.MaxConcurrent)
		hold.Detail = "its project runs its limit of " + trim(hold.Need) + " at once"
	case j.Experiment && project.MaxConcurrentExperiments > 0 && u.Experiments >= project.MaxConcurrentExperiments:
		hold.Need = float64(project.MaxConcurrentExperiments)
		hold.Detail = "its project runs its experiment limit of " + trim(hold.Need) + " at once"
	case j.Experiment && j.Family() == "accelerator" && project.MaxMemoryShare > 0 &&
		(p.AcceleratorMemory <= 0 || u.ExperimentMemory+j.DeclaredCardGB > p.AcceleratorMemory*project.MaxMemoryShare+1e-9):
		hold.Detail = "its project has reached its accelerator memory share limit of " + trim(project.MaxMemoryShare*100) + "%"
	default:
		return Reason{}
	}
	return hold
}

// Machine is one worker's latest report plus the queue's facts about it.
type Machine struct {
	ID, OS, Arch string
	Session      string // The worker session that reported; starts and stops are fenced by it.
	// MeasuredGroups is a worker that sizes a multi-card group from its
	// per-card measurements (measured_xpu_group_v1); elsewhere a group's
	// sizing is frozen at its declaration and the group never shares a card.
	MeasuredGroups bool
	// LastMemoryStop is when the queue last stopped an attempt here for
	// memory. A sample taken at or before it stops nothing more: one stop
	// per sample.
	LastMemoryStop               time.Time
	Cores                        int
	OccupiedCores, OccupiedSlots int     // Custody outside this worker's reported attempts.
	MemoryTotal                  float64 // Physical RAM: the smaller machine is the cheaper route.
	Slots                        int     // Concurrent attempts the worker accepts; zero means no limit.
	Gone                         bool    // Departed, leaving or replaced: no new work, and it supplies no scarce backend.
	Disabled                     bool    // Taken off limits by the operator: no new work, though its cards still count.
	Silent                       bool    // Past its expected check-in: no new work until it reports again.
	Dedicated                    bool    // No local user: a node that only runs Mycelium.
	Builder                      bool    // Prepares environments for work that runs here.
	SharedHost                   bool    // A build takes the entire shared CPU allowance.
	SingleBatch                  bool    // Scalar workers accept one new batch offer per check-in.
	Environments                 []string
	Preparing                    []Preparation // Issued preparations not yet reported prepared.
	Isolation                    []string
	Cached                       []string // Shared inputs it holds warm, by cache key.
	RAM                          Pool
	Cards                        []Card
	Disks                        []Disk // The first volume guards admission.
	// ReportBy is when its next report is due, from its measured cadence.
	ReportBy time.Time
}

// Pool is one memory pool: the worker's latest sample, which memory stops
// read, and the reading admission spends.
//
// Admission reads the sample's Free on a Measured route and Reading
// everywhere else (the queue's applyMeasuredRAMRoom and hostMemoryRoom).
type Pool struct {
	// Reading is the host's own free memory less its margin: the lower of
	// its available reading and its raw free memory less the margin (the
	// queue's hostLiveCapacity). Nil when the worker sends none; then the
	// sample's Free admits.
	Reading *float64
	// Measured is a route whose admission spends the worker's sample:
	// measured Darwin or Linux RAM, or a measured XPU card. A stale sample
	// admits nothing there.
	Measured bool
	// Allowance is the enforced allowance charges are held within; zero
	// when none is in force, and then only the live reading bounds room.
	Allowance         float64
	AllowanceActive   bool    // An enforced allowance may also be exhausted at zero.
	OutsideCommitment float64 // Other workers' custody in the same allowance.
	// Capacity is the most the pool can ever hold for jobs: the allowance,
	// else the physical total less keep (the queue's poolAllowance).
	Capacity float64
	Free     float64  // The sample's free memory above Keep; negative is inside it.
	Keep     float64  // The reserve Free is measured above.
	Forecast *float64 // Free one reaction time ahead, when the worker forecasts.
	// OwnersGrowth is how much the forecast expects memory nobody assigned
	// (the machine's own users and the OS) to grow in that time.
	OwnersGrowth float64
	Pressure     bool // The OS reports memory pressure.
	// Stale is a sample older than one check-in: it stops nothing, and on a
	// Measured route it admits nothing.
	Stale     bool
	SampledAt time.Time // When the sample was taken.
	// Unknown is a pool with no reading at all; it admits nothing.
	Unknown bool
	// Declared is a worker that does not sample attempts: each job is
	// charged its declared size (or its measured one) for its whole run.
	Declared bool
	Usage    map[AttemptKey]Usage
}

// Usage is one attempt's sample in a pool. An attempt absent from the map is
// not in the sample; one listed without a footprint is in it but not
// Sampled. Expected is the expected size the worker reports for it there,
// when it reports one.
type Usage struct {
	Footprint, HighWater, Expected float64
	ExpectedKnown                  bool
	Sampled                        bool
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
	Environment, Job, Launch string
	Project, Class           string // The work the authorized launch serves.
	Cores                    int
	Device                   string // The card a device setup runs on; empty for a build on a core.
	Started, StopDeadline    time.Time
	StopFor                  string
	PreemptionCount          int
	Stopping, StopOverdue    bool
	Whole                    bool // A shared-host build holds the host turn.
}

type Job struct {
	ID, Project, Class     string
	Experiment             bool    // Legacy experiment policy scope.
	DeclaredCardGB         float64 // The project share limit charges the declared memory.
	QueuedAt               time.Time
	Deadline               time.Time
	Front                  int64
	UnifiedProductionFloor float64
	// WaitingSince is when it last started waiting; zero means QueuedAt.
	WaitingSince      time.Time
	Paused            bool
	NeedsYou          string // A problem only the submitter can fix.
	Upstream          string // An unfinished prerequisite.
	Continuation      bool   // Its earlier stages are done (stage ordering).
	ReleasedMove      bool   // Its scarce-host move has freed room: its turn among equal ranks.
	MaintenanceResume bool   // Mycelium stopped it for its own maintenance.
	Resumable         bool
	// Unbounded is work with no end of its own (a served model, a fan-out
	// parent): it is never timed backfill and never a rank-reclaim demand or
	// victim (the queue's finiteYieldJob).
	Unbounded bool
	// PreemptionCount is how many times production preemption has stopped
	// it; two or more protect its new attempt briefly from further stops.
	PreemptionCount int
	PressureStopped bool     // The queue recorded an earlier memory pressure stop.
	SharedInputs    []string // Cache keys of the shared inputs it reads.
	Environment     string   // Key of the environment it runs in; empty for none.
	// SetupOnDevice is an environment whose preparation runs on the job's
	// accelerator, not just a core.
	SetupOnDevice bool
	Needs         Needs
	History       []Run     // Clean runs of the same work, oldest first.
	FamilyRuns    []Run     // Clean runs of its work family (project and name), oldest first.
	Attempts      []Attempt // This job's attempts, oldest first.
	// Guard is the rank-reclaim protection it earned when rank reclaim last
	// moved it, counted from its current attempt's offer (#2660).
	Guard time.Duration
	// MoveCost is its measured save plus cold setup time: what moving it costs.
	MoveCost time.Duration
	// Saved is a verified portable checkpoint of the live attempt, and Resume
	// the platforms ("os/arch/backend") that checkpoint is proven to resume
	// on (resume_compatibility). A MY-26 move needs both.
	Saved  bool
	Resume []string
	// Yield keeps a moved job off the machine it left while the demand it
	// moved for still waits (MY-26).
	Yield *Yield
	// Barred are the machines the queue rules out for it, with why, from facts
	// the planner doesn't model: a worker capability, an extension variant,
	// storage, or a previous attempt's process there not yet released.
	Barred map[string]Reason
	// Routes carries the queue's target-specific facts, keyed by machine and
	// card. An empty card key denotes the CPU route.
	Routes map[string]map[string]TargetFacts
	// Estimates is what it is expected to cost on each machine, by machine.
	Estimates map[string]Estimate
}

type TargetFacts struct {
	Barred          Reason
	Reservation     Reason
	FailedRecipe    string   // Worker report key for queue health accounting.
	Preparation     string   // The exact recipe that would be offered on this route.
	RequiredRecipes []string // Missing prerequisites when a job has several recipes.
	Resources       TargetResources
}

type TargetResources struct {
	Cores                              int
	HostRAM, MinRAM, MinCard, CardHint float64
}

type Yield struct{ Demand, Machine string }

type Needs struct {
	// Accepted accelerator backends; "any" accepts every one. Empty is CPU
	// work. "cpu" beside accelerator backends is GPU work's opted-in CPU
	// fallback (MY-54): it runs on a core only when no card route starts now.
	Backends []string
	Cores    int     // Zero means one.
	HostRAM  float64 // Declared host memory: the charge on a Declared pool.
	MinRAM   float64 // Hard floors the submitter declared.
	MinCard  float64
	CardHint float64 // Declared card memory: only a hint for how many cards.
	Targets  []Target
	// Reasons are the hard reasons the submitter recorded, by requirement:
	// "host", "device", "backend:<name>", "os:<name>" or "arch:<name>". A
	// MY-26 move needs one (the queue's scarceDemandHost).
	Reasons    map[string]string
	Pin        Pin
	Exclusive  string // "", "device" or "host".
	Scratch    float64
	Isolation  []string
	AvoidUntil map[string]time.Time // Machines it failed on, avoided until then.
}

type Target struct{ OS, Arch string }

// Pin is the one reasoned hard placement requirement. Its reason is recorded
// in Needs.Reasons under "host", "device" or "target", as the queue lowers
// it; a part with no recorded reason still binds placement but proves no
// scarcity for a move.
type Pin struct{ Machine, Device, Target string }

// Run is memory evidence from a clean run or a floor learned under pressure.
// Card is per card; Cards is how many it ran on (zero means one). A size is
// learned per card count, as the queue keys its evidence by concurrency.
type Run struct {
	Platform            string
	RAM, Card           float64
	RAMFloor, CardFloor float64
	Cards               int
	Took                time.Duration
}

// Attempt facts. RAM and Card are the charges it was started with.
type Attempt struct {
	Number                      int
	Machine, Platform, Session  string
	Devices                     []string
	Cores                       int
	RAM, Card                   float64
	HighWaterRAM, HighWaterCard float64
	UnifiedReleaseRAM           float64   // Unsampled unified-device overlap, for production stop planning only.
	Measured                    bool      // Offered from a measured pool (a Start's Measured).
	Offered                     time.Time // When the queue offered it; zero means Started.
	Started                     time.Time // The worker's start acknowledgement; zero before it.
	Live                        bool      // Running or stopping: it holds its resources until release.
	Stopping                    bool
	StopDeadline                time.Time
	StopOverdue                 bool   // Still in custody, with no forecast release credit.
	UnknownSizing               bool   // An unreleased attempt has no recoverable sizing.
	Solitary                    *bool  // Frozen pool custody when supplied by the queue.
	StopCause                   string // A Stop's Cause.
	StopFor                     string // The demand a release serves.
	// Ended is how a finished attempt ended: "memory" for a memory stop,
	// "lost", "succeeded", or a Stop's Cause.
	Ended string
}

func (j *Job) live() *Attempt {
	if n := len(j.Attempts); n > 0 && j.Attempts[n-1].Live {
		return &j.Attempts[n-1]
	}
	return nil
}

func (j *Job) waitingSince() time.Time {
	if j.WaitingSince.IsZero() {
		return j.QueuedAt
	}
	return j.WaitingSince
}

// Family is the job's fair-share resource family: accelerator time can't be
// traded for CPU time.
func (j *Job) Family() string {
	if len(j.Needs.Backends) > 0 {
		return "accelerator"
	}
	return "cpu"
}

// Tier names the first policy tier whose selector matches the job.
func (p Policy) Tier(project, class string) string {
	return p.tierName(p.tierIndex(project, class))
}

func (p Policy) tierIndex(project, class string) int {
	if len(p.Tiers) == 0 {
		if class == "production" {
			return 0
		}
		return 1
	}
	for i, t := range p.Tiers {
		for _, sel := range t.Selectors {
			if ok, _ := path.Match(sel, project+"/"+class); ok {
				return i
			}
		}
	}
	return len(p.Tiers)
}

func (p Policy) tierName(i int) string {
	switch {
	case i < len(p.Tiers):
		return p.Tiers[i].Name
	case len(p.Tiers) == 0 && i == 0:
		return "production"
	}
	return "default"
}
