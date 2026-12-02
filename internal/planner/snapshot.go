// Package planner turns one immutable queue snapshot into placement decisions.
package planner

import "time"

type Clock interface{ Now() time.Time }

type Snapshot struct {
	Machines       []Machine
	Jobs           []Job // Work waiting to start, including work with an upstream wait.
	Running        []Attempt
	Reserved       []Start        // Destinations already selected in this tentative relocation pass.
	ScarceHostFits []HostFit      // Permanent hardware fit, regardless of current occupancy.
	ReleaseRoutes  []ReleaseRoute // Feasible routes for the demand whose turn it is.
	Demands        []Job          // Demands competing for the next model, preparation or release turn.
	CardRelease    *CardRelease
	HostRelease    *HostRelease
}

// Memory quantities are bytes. A unified device uses the host's RAM pool.
// Readings and attempts must describe the same sample, except for assignments
// still absent from it, which the caller lists with a zero footprint.
type Memory struct {
	Total, Free  int64
	Measured     bool
	Fixed        bool // A discrete device's usable budget from a worker without a free-memory sample.
	IdleBurst    int64
	OwnerReserve int64
	StopMargin   int64
	OwnersHold   int64
}

type Device struct {
	ID, Backend string
	Unified     bool
	OffLimits   bool
	Memory      Memory
}

type Disk struct {
	ID          string
	Free, Floor int64
	Measured    bool
}

// Slice is the configured workstation allowance. The remaining memory is
// computed from the commitments of attempts charged to this slice.
type Slice struct {
	Memory int64
	Tiers  []Tier
}

type Machine struct {
	ID, OS, Arch                string
	Host                        string // Worker views on one physical host share RAM and cores.
	OffLimits, Departed         bool
	OwnerUnavailable, Preparing bool
	OwnerPresent                bool
	LastResort                  bool
	SingleBatch                 bool // Legacy worker admits one batch attempt across all its views.
	Isolation                   []string
	RAM                         Memory
	Cores                       int
	Devices                     []Device
	Disks                       []Disk
	StorageChecked              bool // The queue already checked storage for legacy workers.
	Slice                       *Slice
	// Scarcity is the caller's measured or configured relative value. A
	// machine with an accelerator also costs more for CPU-only work.
	Scarcity, InterruptionRisk int
}

type Tier int

const (
	Test Tier = iota
	Normal
	Production
)

type Wait string

const (
	StartingSoon     Wait = "starting soon"
	WaitingForMemory Wait = "waiting for memory"
	Preparing        Wait = "preparing"
	WaitingUpstream  Wait = "waiting on upstream"
	PausedByYou      Wait = "paused by you"
	NeedsYou         Wait = "needs you"
	NeedsOwner       Wait = "needs the machine's owner"
	CannotRun        Wait = "can't run anywhere"
)

type Job struct {
	ID, Project string
	Tier        Tier
	// Rank is the project's policy weight. Within a tier a higher rank always
	// starts first (MY-70); equal ranks share by Fairness.
	Rank float64
	// Fairness orders projects at equal tier and rank. Each new start increases
	// the project's use for the rest of this plan. Lower values start first.
	Fairness          float64
	QueuedAt          time.Time
	Continuation      bool
	MaintenanceResume bool
	ReleasedTurn      bool // This job paid for the exact placement through preemption.
	Warm              bool // A fitting route already holds the job's resources.
	Deadline          time.Time
	Front             int
	Wait              Wait // PausedByYou, WaitingUpstream, NeedsYou or Preparing, from job state.
	Blocker           Reason
	Isolation         []string
	Variants          []Variant
	Requirement       Requirement
	AvoidUntil        map[string]time.Time
	RepeatedStops     []string
	PreferredMachines []string
	Estimates         map[string]Estimate
}

// Restricting the software's runtime targets belongs in Variants. This
// restriction describes an independent requirement the submitter declared.
type Requirement struct {
	Category, Explanation                               string
	Machines, ExcludedMachines, Architectures, Backends []string
}

type Estimate struct {
	Runtime time.Duration // Measured runtime, when known.
	Setup   time.Duration // Environment preparation.
	Cached  bool
}

type Variant struct {
	ID, OS, Arch, Backend string           // Empty OS or Arch is portable. CPU uses "cpu".
	Machine               string           // Optional scope of host-specific evidence or a prepared variant.
	DeviceIDs             []string         // Optional eligible devices for this variant.
	Devices               int              // Required count for a sharded or multi-device variant.
	Cores                 int              // Learned demand or first-run core estimate.
	RAM, DeviceRAM        Size             // DeviceRAM is per device. Unified RAM is combined below.
	DiskBytes             map[string]int64 // Affected volume IDs. The first machine volume also guards admission.
	Preparing             bool
	Fallback              bool   // An explicitly opted-in CPU path for GPU work.
	PreferenceMisses      int    // Authored preferences, after hard requirements.
	HintsFit              bool   // The target can satisfy the job's advisory resource hints.
	Wait                  Reason // A temporary launch or custody constraint on this route.
}

type Size struct {
	Peak, FamilyPeak, Hint, Prior int64
	Minimum                       int64 // A declared hard requirement, independent of learned size.
	Commitment                    int64 // Reservation supplied by the current admission contract.
	CommitmentKnown               bool  // The adjacent scalar worker may admit an explicit zero card charge.
	// Raised is a learned retry estimate after a measured stop. On unified
	// machines provide combined measurements in RAM, with DeviceRAM zero.
	Raised     int64
	RetryFloor int64 // The capped retry must improve on this measured commitment.
}

type Footprint struct {
	Expected, Resident, HighWater int64
	// Lend unused expected growth on a contained, stable pool. The worker
	// qualifies this from its sample. A raised expectation is never lent.
	Lend bool
}

// AttemptKey identifies one execution, including replacement sessions.
type AttemptKey struct {
	Number  int
	Session string
}

type Attempt struct {
	Key                   AttemptKey
	Job                   Job
	Machine               string
	Cores                 int
	RAM                   Footprint
	Devices               map[string]Footprint
	StartedAt             time.Time
	Releasable, Resumable bool
}

type Start struct {
	Job, Machine, Variant string
	Devices               []string
	Cores                 int
	RAM                   int64
	DeviceRAM             []int64 // Parallel to Devices on discrete hardware.
	DiskBytes             map[string]int64
}

// CardRelease selects eligible co-tenants whose exact stops free a card.
// The queue supplies measured room and a reservation in GiB for its current
// worker contract. No released room is credited to an immediate start.
type CardRelease struct {
	FreeGB, RequiredGB float64
	Candidates         []ReleaseCandidate
}

type ReleaseCandidate struct {
	Move
	MemoryGB            float64
	Tier                Tier
	Stopping, Resumable bool
}

type Move struct {
	Job, From, ForJob string
	Slot              string
	Attempt           AttemptKey
	Destination       *Start // Nil releases the attempt back to the queue.
}

type Reason struct {
	Kind                                Wait
	Machine, Pool                       string
	Code, Summary, Detail               string
	Recipe                              string // Exact preparation failure evidence, when reported.
	Next                                string
	Until                               time.Time
	Need, Free, Margin, Held, Available int64
	Measured                            bool
}

type Plan struct {
	HostRelease  *HostReleasePlan
	Starts       []Start
	Moves        []Move
	Waiting      map[string]Reason // Exactly one entry per waiting job without a start.
	ScarceHost   string
	ScarcityWait Reason
	ReleaseRoute string // Route whose exact releases can be requested.
	Turn         string // Demand selected for this model or preparation turn.
}
