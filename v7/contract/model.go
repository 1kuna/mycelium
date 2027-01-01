package contract

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
)

// AttemptRef is the exact identity every worker report carries.
type AttemptRef struct {
	Job     string `json:"id"`
	Attempt int    `json:"attempt"`
}

// IdleEngine is one gateway connection, irrespective of its serving slots.
type IdleEngine struct {
	AttemptRef
	ReloadMS int64 `json:"reload_ms"`
}

type IdleRelease struct {
	Head       string       `json:"head,omitempty"`
	Engines    []AttemptRef `json:"engines,omitempty"`
	DeviceOnly bool         `json:"device_only,omitempty"` // head fits without reclaiming host memory
}

// Each set is an alternative on the same snapshot. Pieces within one
// set compete for room, just as they do on admission.
type ReplicaPreviewRequest struct {
	Sets     []Spec   `json:"sets"`
	Queued   bool     `json:"queued,omitempty"`
	LoadMS   []int64  `json:"load_ms,omitempty"`  // how long each set takes from its start to serving
	Replaces []string `json:"replaces,omitempty"` // replicas not serving yet, which leave if Best is set
}

type ReplicaPreview struct {
	Sequence uint64           `json:"sequence"`
	Sets     [][]ReplicaQuote `json:"sets"`
	Best     *int             `json:"best"`              // the set to submit; null when none is better than waiting
	Blocked  string           `json:"blocked,omitempty"` // why the nearest set can't start yet
}

type ReplicaQuote struct {
	Reason       Reason         `json:"reason"`
	Ready        bool           `json:"ready"`
	Machine      string         `json:"machine,omitempty"`
	Devices      []string       `json:"devices,omitempty"`
	Variant      int            `json:"variant"`
	WaitUS       *int64         `json:"wait_us"` // nil means no known opening
	SetupUS      *int64         `json:"setup_us"`
	MissingBytes uint64         `json:"missing_bytes"`
	Service      *PlacementTime `json:"service,omitempty"`
}

// ---- Machines ----------------------------------------------------------

// MachineKind is what production approval and portability name:
// never a host.
type MachineKind struct {
	OS           string   `json:"os"`            // darwin | linux | windows
	Arch         string   `json:"arch"`          // arm64 | amd64
	Platforms    []string `json:"platforms"`     // cpu plus any of cuda, xpu, metal, fake
	MemoryLayout string   `json:"memory_layout"` // unified | discrete
}

// Matches reports whether a machine of kind k runs target t: an empty OS
// or arch in t matches any, and k must offer t's platform.
func (t ExecutionTarget) Matches(k MachineKind) bool {
	return (t.OS == "" || t.OS == k.OS) && (t.Arch == "" || t.Arch == k.Arch) && slices.Contains(k.Platforms, t.Platform)
}

// On fills an empty OS or arch in t from the machine kind it runs on.
func (t ExecutionTarget) On(k MachineKind) ExecutionTarget {
	if t.OS == "" {
		t.OS = k.OS
	}
	if t.Arch == "" {
		t.Arch = k.Arch
	}
	return t
}

// Inventory changes rarely: on boot, driver change or device fault.
type Inventory struct {
	RAMProbes      bool   `json:"ram_probes,omitempty"` // worker supports enforced limits on native CPU payloads
	ResidentStages bool   `json:"resident_stages,omitempty"`
	BinarySHA256   string `json:"binary_sha256,omitempty"`
	WorkerService  string `json:"worker_service,omitempty"`

	Kind         MachineKind       `json:"kind"`
	Lanes        []ExecutionLane   `json:"lanes,omitempty"`
	LogicalCPUs  int               `json:"logical_cpus"`
	RAMBytes     uint64            `json:"ram_bytes"`
	Devices      []Device          `json:"devices"`
	Chassis      string            `json:"chassis"` // desktop | laptop | server; laptop or battery => personal
	Personal     bool              `json:"personal,omitempty"`
	Fingerprint  string            `json:"fingerprint"`             // hardware + driver; a change resets setup estimates
	Tools        []string          `json:"tools,omitempty"`         // which CheckinReply.Tools names this machine has on PATH; placement reads nothing else of PATH
	ToolsAsked   []string          `json:"tools_asked,omitempty"`   // names this worker has checked on PATH
	ToolVersions map[string]string `json:"tool_versions,omitempty"` // opaque identities of the executables found
	Sandbox      []string          `json:"sandbox,omitempty"`       // bwrap | landlock | seatbelt
	Features     []string          `json:"features,omitempty"`      // ExecutionLane.Features of its own lane
	Containment  string            `json:"containment"`             // cgroup-v2 | none
	Role         string            `json:"role,omitempty"`          // installed role: node | services | interactive
	StorageRole  string            `json:"storage_role,omitempty"`
	SliceGB      float64           `json:"slice_gb,omitempty"`    // interactive: the RAM it lends at most
	SliceCores   float64           `json:"slice_cores,omitempty"` // interactive: the CPU cores it lends at most

	WheelImages               bool   `json:"wheel_images,omitempty"`                // supports explicit wheel images and hides project caches from other jobs
	WheelImageProbePending    bool   `json:"wheel_image_probe_pending,omitempty"`   // has a wheel image runtime, proof in progress
	WheelImageViewFailure     string `json:"wheel_image_view_failure,omitempty"`    // launch failure that withdrew wheel image support
	IsolatedEnvironmentBuilds string `json:"isolated_environment_builds,omitempty"` // ready, or the reason this worker cannot retain isolated builds
	TargetedIsolatedStaging   bool   `json:"targeted_isolated_staging,omitempty"`   // can recover from a reduced cold staging estimate
	SourceParts               bool   `json:"source_parts,omitempty"`                // unpacks a source sent in parts, giving all its files one time
	UnhashedImages            bool   `json:"unhashed_images,omitempty"`             // builds an image from a lock with pins without hashes

	DarwinPlainJobFailure string              `json:"darwin_plain_job_failure,omitempty"` // unsafe worker storage used by locked-account jobs
	DarwinJobSlots        int                 `json:"darwin_job_slots,omitempty"`         // provisioned plain-job accounts
	DarwinJobRetirement   DarwinJobRetirement `json:"darwin_job_retirement,omitzero"`
	MachineCare           string              `json:"machine_care,omitempty"` // dedicated machine: "current", or what its settings need
	OOMD                  string              `json:"oomd,omitempty"`         // the systemd unit around the worker whose jobs systemd-oomd kills by itself

	GuestKernel string `json:"guest_kernel,omitempty"` // what the kernel that this machine gives guests lacks

	MovesJobs bool `json:"moves_jobs,omitempty"` // it is set to (NodeConfig.MovesJobs), ready for it now or not

	Forms       []string `json:"forms,omitempty"`        // derived forms this worker can run (Form.Kind)
	FormVersion string   `json:"form_version,omitempty"` // of its GPU translation; proofs belong to it
}

// OOMDAdvice says what it means that systemd-oomd watches unit, and how an
// administrator turns that off there, at once and for good.
func OOMDAdvice(unit string) string {
	if unit == "" {
		return ""
	}
	return "systemd-oomd watches " + unit + ", so when memory runs short it can kill any job here, production too, before the worker acts. " +
		"To turn that off: sudo systemctl set-property " + unit + " ManagedOOMMemoryPressure=auto ManagedOOMSwap=auto"
}

// CacheNeedsPermission lets a Linux worker have file cache dropped.
const CacheNeedsPermission = `let the worker drop file cache when a job needs the room: run sudo "$(command -v myce)" allow-cache there once`

const NoRetainedData = "no-retained-data"

const (
	IsolatedBuildProbePending = "pending isolated build probe"
	IsolatedViewsPending      = "waiting for protected copy-on-write views"
)

func (inv Inventory) SupportsTargetedStaging() bool {
	return inv.TargetedIsolatedStaging && inv.IsolatedEnvironmentBuilds == "ready"
}

// StorageMachine offers the worker's reservation for the fleet's kept files.
const StorageMachine = "storage"

// RetainsData governs storage offers and worker file lifetime. A live
// shared profile is independent of the installed role.
func (inv Inventory) RetainsData(interactiveReserveGB uint64) bool {
	return inv.StorageRole != NoRetainedData && inv.Role != "interactive" && interactiveReserveGB == 0
}

// KeepsEnvironments reports that the machine may reuse what it built from a
// project's lock. A shared one may, though it keeps no job's files: only an
// operator's no-retained-data means nothing at all.
func (inv Inventory) KeepsEnvironments() bool { return inv.StorageRole != NoRetainedData }

// KeepsEnvironment reports that a machine that keeps no job's files still
// keeps the environments v runs in. A job whose data must go never leaves one.
func (v Variant) KeepsEnvironment(ephemeral bool, inv Inventory) bool {
	return !inv.RetainsData(0) && inv.KeepsEnvironments() && !ephemeral && !v.LeavesPin() && v.HasEnvironment() && v.Extension == "" &&
		!v.UsesIsolatedImages() && !v.UsesWheelImages() && !inv.lent(v)
}

// DarwinRepair is the result of local repair for the currently withheld
// accounts. Only operation codes leave the worker.
type DarwinRepair struct {
	Operation string    `json:"operation,omitempty"`
	Repeated  bool      `json:"repeated,omitempty"`
	RetryAt   time.Time `json:"retry_at,omitzero"`
}

// DarwinJobRetirement describes permanently retired slot UIDs and what
// remains in their protected storage. Free disk already includes its use.
type DarwinJobRetirement struct {
	PendingCleanup    int                     `json:"pending_cleanup,omitempty"`
	Retired           int                     `json:"retired"`
	KnownBytes        uint64                  `json:"known_bytes"`
	Unmeasured        int                     `json:"unmeasured"`
	UnmeasuredByClass DarwinUnmeasuredResidue `json:"unmeasured_by_class,omitzero"`
	Fault             string                  `json:"fault,omitempty"`
}

// DarwinUnmeasuredResidue counts unreadable files or subtrees by cache class.
type DarwinUnmeasuredResidue struct {
	UserDir int `json:"user_dir,omitempty"`
	Temp    int `json:"temp,omitempty"`
	Cache   int `json:"cache,omitempty"`
	// Legacy classes are retained for readers of older worker reports.
	LaunchServices int `json:"launch_services,omitempty"`
	MetalTemp      int `json:"metal_temp,omitempty"`
	MetalCache     int `json:"metal_cache,omitempty"`
}

// ExecutionLane qualifies targets under one machine's physical ledger.
// A guest can have an additional RAM ceiling within the host's shared RAM.
type ExecutionLane struct {
	Kind            MachineKind       `json:"kind"`
	Tools           []string          `json:"tools,omitempty"`
	ToolsAsked      []string          `json:"tools_asked,omitempty"` // names checked in this lane
	ToolVersions    map[string]string `json:"tool_versions,omitempty"`
	ToolProbeFailed bool              `json:"tool_probe_failed,omitempty"` // last PATH request went unanswered
	Sandbox         []string          `json:"sandbox,omitempty"`
	RAMPool         string            `json:"ram_pool,omitempty"`
	ExclusiveGPU    bool              `json:"exclusive_gpu,omitempty"`
	PlainCommands   bool              `json:"plain_commands,omitempty"`
	// From is the machine whose tools and environments follow the job here.
	From string `json:"from,omitempty"`
	// Features are what programs in its guests find: what the processor can do,
	// and whose files.
	Features []string `json:"features,omitempty"`
	// GuestRAM is what the system each job gets of its own takes beside the job.
	GuestRAM uint64 `json:"guest_ram,omitempty"`
}

func (i Inventory) ExecutionLanes() []ExecutionLane {
	if len(i.Lanes) != 0 {
		return i.Lanes
	}
	return []ExecutionLane{{Kind: i.Kind, Tools: i.Tools, ToolsAsked: i.ToolsAsked, ToolVersions: i.ToolVersions, Sandbox: i.Sandbox, Features: i.Features}}
}

// CantWake says why a job that was put away whole can't go on here, "" if it can.
// needs is what the program may have found where it ran.
func (l ExecutionLane) CantWake(needs []string) string {
	if !slices.Contains(l.Sandbox, SandboxMoves) {
		return "it was put away while it ran, and this machine can't wake such jobs"
	}
	for _, f := range needs {
		if !slices.Contains(l.Features, f) {
			return "it ran with " + f + ", which this machine lacks"
		}
	}
	return ""
}

func (i Inventory) Lane(t ExecutionTarget) (ExecutionLane, bool) {
	for _, lane := range i.ExecutionLanes() {
		if t.Matches(lane.Kind) {
			return lane, true
		}
	}
	return ExecutionLane{}, false
}

// KindFor keeps wildcard variants concrete in custody and learning.
func (i Inventory) KindFor(t ExecutionTarget) MachineKind {
	if lane, ok := i.Lane(t); ok {
		return lane.Kind
	}
	return i.Kind
}

// EnforcesColdRAMLimit reports whether an existing per-job memory.max
// can size an unmeasured payload. Restrict this to native CPU commands
// with no accelerator or environment preparation outside the job cgroup.
func (i Inventory) EnforcesColdRAMLimit(v Variant) bool {
	lane, ok := i.Lane(v.Target)
	return ok && i.Kind.OS == "linux" && i.Kind.MemoryLayout == "discrete" && i.Containment == "cgroup-v2" &&
		lane.Kind.OS == "linux" && lane.Kind.MemoryLayout == "discrete" && lane.RAMPool == "" && !lane.PlainCommands &&
		slices.Contains(lane.Sandbox, "bwrap") &&
		v.Target.Platform == "cpu" && v.Cards == 0 && (v.Isolation == "sandboxed" || v.Isolation == "ci") &&
		v.Environment == nil && v.Extension == "" && !v.Sidecars
}

// EnforcesRAMProbe checks that this route uses the native Linux payload runner.
func (i Inventory) EnforcesRAMProbe(v Variant) bool {
	lane, ok := i.Lane(v.Target)
	return ok && i.RAMProbes && i.Kind.OS == "linux" && i.Containment == "cgroup-v2" &&
		lane.Kind.OS == "linux" && lane.From == "" && lane.RAMPool == "" && !lane.PlainCommands &&
		!slices.Contains(lane.Sandbox, SandboxGuest) && !slices.Contains(lane.Sandbox, SandboxMoves) &&
		v.Target.Platform == "cpu" && v.Cards == 0 && v.FirstRunHost == 0 &&
		v.Form == nil && v.Extension == "" && !v.Sidecars &&
		!slices.ContainsFunc(i.Devices, func(d Device) bool { return d.Platform == "xpu" })
}

// SandboxGuest marks a lane that runs each job in a guest of its own.
const SandboxGuest = "guest"

// SandboxMoves marks a lane whose guests can put a running job away whole, and
// wake one that was put away elsewhere (NodeConfig.MovesJobs).
const SandboxMoves = "moves"

// SupportsReadOnlyCache reports whether the lane can deny job writes
// to a shared package tree even for unsandboxed commands.
func (l ExecutionLane) SupportsReadOnlyCache() bool {
	if l.From != "" {
		return true // what a guest writes over its donor's files stays in the guest
	}
	switch l.Kind.OS {
	case "darwin":
		return slices.Contains(l.Sandbox, "seatbelt")
	case "linux":
		return slices.Contains(l.Sandbox, "bwrap")
	default:
		return false
	}
}

func (l ExecutionLane) Allows(v Variant) bool {
	if l.From != "" && (v.Sidecars || v.Extension != "" || v.Isolation == "unsandboxed") {
		return false // its guest has one command and is always a sandbox
	}
	return !l.PlainCommands || v.Extension == "" && v.Environment == nil && !v.Sidecars && v.Isolation != "unsandboxed"
}

type Device struct {
	ID          string `json:"id"`       // stable per host, e.g. "cuda:0"
	Platform    string `json:"platform"` // cuda | xpu | metal | fake
	Selector    string `json:"selector"` // what the job's env var gets
	Identity    string `json:"identity"` // PCI or UUID
	Fingerprint string `json:"fingerprint"`
	MemoryBytes uint64 `json:"memory_bytes"`
	Unified     bool   `json:"unified,omitempty"`
	Guest       bool   `json:"guest,omitempty"` // WSL GPU, only global memory readings
	Fault       string `json:"fault,omitempty"` // worker-quarantined device names its fault
}

func (d Device) UnifiedCUDA() bool { return d.Unified && d.Platform == "cuda" }

// Pool is one memory pool (memory v2): host RAM, or one discrete card.
type Pool struct {
	// Available RAM requiring reclaim on a unified CUDA host. Older
	// samples omit this and retain their original admission behavior.
	HostAccounted    *uint64 `json:"-"` // non-reclaimable host pages, when independently accounted
	ReclaimableBytes uint64  `json:"reclaimable_bytes,omitempty"`
	// The part of ReclaimableBytes that is file cache the worker can have
	// dropped, all at once, for a shared CUDA launch that needs it.
	ReleasableBytes uint64 `json:"releasable_bytes,omitempty"`
	// CacheAdvice is what a person can do so that it can.
	CacheAdvice string `json:"cache_advice,omitempty"`
	// NoGPUServer is a unified CUDA host whose worker could not start a GPU
	// server for the next job that needs one (UsesGPUServer). It keeps trying.
	NoGPUServer bool `json:"no_gpu_server,omitempty"`
	// NoGPUServerSince is when its tries began to fail.
	NoGPUServerSince time.Time `json:"no_gpu_server_since,omitzero"`

	SliceBytes              uint64 `json:"slice_bytes,omitempty"`
	InteractiveReserveBytes uint64 `json:"interactive_reserve_bytes,omitempty"`

	Name          string `json:"pool"` // "ram" or a Device.ID
	CapacityBytes uint64 `json:"capacity_bytes"`
	FreeBytes     uint64 `json:"free_bytes"`           // raw available memory
	ReserveBytes  uint64 `json:"reserve_bytes"`        // ruled RAM reserve
	Pressure      bool   `json:"pressure,omitempty"`   // the probe found no room for new starts, whatever FreeBytes says
	OSWarning     bool   `json:"os_warning,omitempty"` // raw memory warning or stall from the OS, reported only
}

// OthersCache is the part of FreeBytes that is file cache the worker cannot
// give back. Only RAM outside it can be made free at once.
func (p Pool) OthersCache() uint64 {
	cache := min(p.ReclaimableBytes, p.FreeBytes)
	return cache - min(cache, p.ReleasableBytes)
}

// AtReserve reports that the measured RAM is at or below the reserve.
func (p Pool) AtReserve() bool {
	return p.Name == "ram" && p.FreeBytes <= p.ReserveBytes
}

// WithInteractiveReserve raises the admission floor on a private copy.
func (s Sample) WithInteractiveReserve(gb uint64) Sample {
	if gb == 0 {
		return s
	}
	s.Pools = slices.Clone(s.Pools)
	for i := range s.Pools {
		if s.Pools[i].Name == "ram" {
			s.Pools[i].InteractiveReserveBytes = gb << 30
		}
	}
	return s
}

// RAMEvidence describes the reading behind a memory decision and the room
// calculated from it, for the log.
func (s Sample) RAMEvidence(room uint64, attempts int) string {
	var ram Pool
	if i := slices.IndexFunc(s.Pools, func(p Pool) bool { return p.Name == "ram" }); i >= 0 {
		ram = s.Pools[i]
	}
	return fmt.Sprintf("free_bytes=%d reclaimable_bytes=%d releasable_bytes=%d reserve_bytes=%d room_bytes=%d pressure=%t os_warning=%t stale=%t attempts=%d",
		ram.FreeBytes, ram.ReclaimableBytes, ram.ReleasableBytes, ram.AdmissionReserve(), room, ram.Pressure, ram.OSWarning, s.MemoryStale || ram.Name == "", attempts)
}

// AdmissionReserve protects a burst of interactive use without moving the
// worker's memory-stop threshold.
func (p Pool) AdmissionReserve() uint64 {
	return max(p.ReserveBytes, p.InteractiveReserveBytes)
}

// AtAdmissionReserve reports that no measured RAM is left for work to use.
func (p Pool) AtAdmissionReserve() bool {
	return p.InteractiveReserveBytes > 0 && p.FreeBytes <= p.InteractiveReserveBytes || p.AtReserve()
}

// BlocksStart holds new starts. Work that already holds a grant keeps its
// room through Pressure and answers only to AtAdmissionReserve.
func (p Pool) BlocksStart() bool {
	return p.AtAdmissionReserve() || p.Name == "ram" && p.Pressure
}

// Ceiling is the most this pool ever lends: all of it but the reserve, or its slice.
func (p Pool) Ceiling() uint64 {
	most := p.CapacityBytes - min(p.CapacityBytes, p.AdmissionReserve())
	if p.SliceBytes > 0 {
		return min(most, p.SliceBytes)
	}
	return most
}

// MemoryCharge is R1's commitment and its portion not already reflected in
// the pool's free reading. A missing footprint earns no credit.
func (r AttemptReading) MemoryCharge(pool string, expected uint64) (commit, hold uint64) {
	foot := r.Footprint[pool]
	commit = max(expected, foot, r.HighWater[pool])
	return commit, commit - foot
}

// InputFetch is present on workers that report refused speculative transfers.
type InputFetch struct {
	Job     string            `json:"job,omitempty"`
	Failed  string            `json:"failed,omitempty"`
	Done    uint64            `json:"done,omitempty"`
	Total   uint64            `json:"total,omitempty"`
	ETA     time.Duration     `json:"eta,omitempty"`
	Failure string            `json:"failure,omitempty"`
	Refused map[string]string `json:"-"` // queue-local, immutable between plan passes
}

func (f *InputFetch) Refusal(id string) string {
	if f == nil {
		return ""
	}
	if f.Failed == id {
		return cmp.Or(f.Failure, "transfer failed")
	}
	return f.Refused[id]
}

// CPUReading separates measured idle cores from the credit for a process
// that exited after the measured interval began.
type CPUReading struct {
	At         time.Time    `json:"at"`
	Idle       float64      `json:"idle"`
	ExitCredit float64      `json:"exit_credit,omitempty"`
	AfterExit  *CPUInterval `json:"after_exit,omitempty"`
}

// CPUInterval is a short reading of host idle time taken after an exit.
type CPUInterval struct {
	At           time.Time `json:"at"`
	IdleFraction float64   `json:"idle_fraction"`
}

// Sample is one live reading, taken together.
type Sample struct {
	InputFetch     *InputFetch     `json:"input_fetch,omitempty"`
	DiskAt         time.Time       `json:"disk_at,omitzero"`
	DiskStale      bool            `json:"disk_stale,omitempty"`
	Sequence       uint64          `json:"sequence,omitempty"` // monotone within the reporting worker session
	DeviceAt       time.Time       `json:"-"`                  // age of the CUDA snapshot used with this host sample
	LocalProcesses []ProcessMemory `json:"-"`
	At             time.Time       `json:"at"`
	MemoryStale    bool            `json:"memory_stale,omitempty"` // the sampler missed its check-in period
	Pools          []Pool          `json:"pools"`
	Relieves       bool            `json:"relieves,omitempty"`              // the worker makes room by itself once memory runs short, so work there may count for less than its grant
	CPU            *CPUReading     `json:"cpu,omitempty"`                   // nil on older workers
	FreeCPUs       float64         `json:"free_cpus"`                       // includes BuildCPUs, which builds give up to any job
	CPUFrom, CPUTo time.Time       `json:"-"`                               // the stretch FreeCPUs is the average of; zero when not measured
	BuildCPUs      float64         `json:"-"`                               // cores environment builds are using
	DiskBytes      uint64          `json:"-"`                               // physical bytes moved since boot, for the worker's own rates
	DiskRate       float64         `json:"disk_bytes_per_second,omitempty"` // over the last interval, by everything on the host

	LauncherPending bool `json:"launcher_pending,omitempty"` // the worker can report custody while it waits to launch new jobs

	// One entry per macOS job account withheld for cleanup or repair. A
	// zero ref is a withheld account with no known attempt.
	DarwinRepair          DarwinRepair `json:"darwin_repair,omitzero"`
	DarwinJobsUnavailable []AttemptRef `json:"darwin_jobs_unavailable,omitempty"`
	DarwinJobsTaken       int          `json:"darwin_jobs_taken,omitempty"` // accounts in use by none of this worker's attempts, such as another worker's

	Disk     []DiskVolume     `json:"disk"`
	Owner    OwnerPresence    `json:"owner"`
	Attempts []AttemptReading `json:"attempts,omitempty"`

	Stall   StallSense    `json:"stall,omitzero"`
	Devices []DeviceSense `json:"devices,omitempty"`
	Fill    Fill          `json:"fill,omitzero"`
}

// MeasuredCPUs supplies ordinary placement with observed room. Older workers
// report only FreeCPUs, which already includes their exit estimates.
func (s Sample) MeasuredCPUs(cores int) float64 {
	if s.CPU == nil {
		return s.FreeCPUs
	}
	if after := s.CPU.AfterExit; after != nil && after.At.After(s.CPU.At) {
		// The regular path lends CPU used by environment setup. Retain that
		// allowance without lending CPU that came from speculative exit credit.
		build := max(0, s.FreeCPUs-s.CPU.ExitCredit-s.CPU.Idle)
		return min(s.FreeCPUs, after.IdleFraction*float64(cores)+build)
	}
	return s.FreeCPUs - s.CPU.ExitCredit
}

// PendingWrite is one live reservation on a worker volume. IDs are
// monotonic within a worker session. Only Content can be shared across
// attempts. A finished writer retains its identity until cleanup.
type PendingWrite struct {
	ID        uint64     `json:"id"`
	Owner     AttemptRef `json:"owner,omitzero"`
	Content   string     `json:"content,omitempty"`
	Peak      uint64     `json:"peak"`
	Remaining uint64     `json:"remaining"`
}

type DiskVolume struct {
	StateRoot      bool           `json:"state_root,omitempty"`
	CacheRoot      bool           `json:"cache_root,omitempty"`
	WritesUnpaired bool           `json:"writes_unpaired,omitempty"`
	Writes         []PendingWrite `json:"writes,omitempty"`
	ID             string         `json:"id"`
	Roots          []string       `json:"roots,omitempty"`
	TotalBytes     uint64         `json:"total_bytes"`
	FreeBytes      uint64         `json:"free_bytes"`
	ReserveBytes   uint64         `json:"reserve_bytes,omitempty"` // disk space kept free for the system
	// RoomBytes is what Mycelium may still write on this volume without
	// evicting: inside the worker's storage reservation and physically
	// free. LentBytes is the most it may ever hold here (#3372).
	RoomBytes uint64 `json:"room_bytes"`
	LentBytes uint64 `json:"lent_bytes"`
	// OverBytes is what has to go before RoomBytes rises above zero.
	OverBytes uint64 `json:"over_bytes,omitempty"`
	// Idle is what evicting unused files would add to RoomBytes, as of the
	// worker's last count. It is nil before the first.
	Idle *IdleDisk `json:"idle,omitempty"`
	// Room after idle eviction if physical free space were unlimited.
	// Absent on workers without a storage quota or before their first count.
	QuotaRoom *IdleDisk `json:"quota_room,omitempty"`
}

// IdleDisk is larger for production, which may also take the files that other
// waiting production reads.
type IdleDisk struct {
	ForProduction uint64 `json:"for_production"`
	ForOthers     uint64 `json:"for_others"`
}

// Reach is the most room the volume can give work now, evictions included.
func (v DiskVolume) Reach(production bool) uint64 {
	switch {
	case v.Idle == nil:
		return math.MaxUint64
	case production:
		return AddBytes(v.RoomBytes, v.Idle.ForProduction)
	}
	return AddBytes(v.RoomBytes, v.Idle.ForOthers)
}

func (s Sample) HasVolumeLedger() bool {
	return slices.ContainsFunc(s.Disk, func(v DiskVolume) bool { return v.StateRoot || v.CacheRoot })
}

// DiskFull reports a volume with no room left in the storage reservation.
func (s Sample) DiskFull() bool {
	return slices.ContainsFunc(s.Disk, func(v DiskVolume) bool { return v.RoomBytes == 0 })
}

// OwnerPresence drives lending and freeze.
type OwnerPresence struct {
	Personal   bool `json:"personal"`
	LendingOn  bool `json:"lending_on"`  // the owner's switch (menu-bar app), default off for personal
	OwnerHere  bool `json:"owner_here"`  // input activity within the owner's usual pause
	OnExternal bool `json:"on_external"` // power
	Cool       bool `json:"cool"`
	Pressure   bool `json:"pressure,omitempty"` // accepted from pre-upgrade workers; use Pool.Short for decisions
	// Pause is the owner's measured usual pause: a frozen saving job moves
	// once the owner stays longer. 0 = not measured yet.
	Pause time.Duration `json:"usual_pause,omitempty"`
}

// DiskUse is what one process tree has moved to and from physical disks.
type DiskUse struct {
	ReadBytes    uint64  `json:"read_bytes"`
	WriteBytes   uint64  `json:"write_bytes"`
	Reads        uint64  `json:"reads,omitempty"`  // operations, where the kernel counts them
	Writes       uint64  `json:"writes,omitempty"` // operations, where the kernel counts them
	StallSeconds float64 `json:"stall_seconds,omitempty"`
}

func (d *DiskUse) Bytes() uint64 {
	if d == nil {
		return 0
	}
	return d.ReadBytes + d.WriteBytes
}

// Load is what a machine's shared resources carried, averaged over a time.
type Load struct {
	Cores              float64 `json:"cores"`                           // busy CPU cores
	DiskBytesPerSecond float64 `json:"disk_bytes_per_second,omitempty"` // zero where the host has no counter
}

// AttemptReading is one attempt's footprint by memory v2's counting rule.
type AttemptReading struct {
	ContainerUse  map[string]uint64 `json:"container_use,omitempty"` // memory that survives a stop
	Containers    string            `json:"containers,omitempty"`
	DeviceOverlap time.Duration     `json:"device_overlap,omitempty"` // shared time through this sample

	Ref           AttemptRef        `json:"ref"`
	Footprint     map[string]uint64 `json:"footprint"`  // pool name -> bytes
	HighWater     map[string]uint64 `json:"high_water"` // pool name -> bytes
	CPUSeconds    float64           `json:"cpu_seconds"`
	Disk          *DiskUse          `json:"disk,omitempty"`   // nil where the host has no per-tree counter
	Waited        time.Duration     `json:"waited,omitempty"` // it stood still, ready to run, because other work had the processors
	HostRAM       *uint64           `json:"-"`                // releasable host-only memory even when the driver has no reading
	DeviceMissing bool              `json:"-"`                // no current CUDA observation, independent of other read errors
	Incomplete    bool              `json:"-"`                // the current reading failed; local to the sampler
	Clean         bool              `json:"clean"`            // every counter read for the whole run so far

	// Quiet is how long the running command has shown no sign of work: no
	// disk or device activity, output, progress report or save, and under a
	// twentieth of the CPU it used while working. 0 also means a signal the
	// worker could not read, so silence is never assumed.
	Quiet time.Duration `json:"quiet,omitempty"`
	// SetupQuiet is the same for an extension's check before the command. It
	// has its own name because older queues would call Quiet a stall there.
	SetupQuiet time.Duration `json:"setup_quiet,omitempty"`
	DeviceWork uint64        `json:"-"` // moves while the attempt's devices compute
	Metered    bool          `json:"-"` // Disk and DeviceWork cover the disk and every device

	Cores   float64            `json:"cores,omitempty"`   // cores it uses now, where a pause of seconds is not yet a change; 0 says so only beside Wants
	Wants   *float64           `json:"wants,omitempty"`   // cores it would use now if it never waited for one; nil until the worker can tell
	Rate    *float64           `json:"rate,omitempty"`    // its own rate of work; nil means the worker cannot say
	Growth  map[string]float64 `json:"growth,omitempty"`  // pool -> bytes per second
	Frozen  bool               `json:"frozen,omitempty"`  // the worker froze it under memory pressure
	Movable string             `json:"movable,omitempty"` // cheapest safe way off this machine; "" means it must not be stopped
}

// ---- Learning ----------------------------------------------------------

// Unknown marks a duration or spread with no evidence.
const Unknown = time.Duration(math.MaxInt64)

// WorkKey is the work-observation identity: command, entry or extension digest.
type WorkKey string

// Variant is one way a job can run: a target and a card count, with the
// environment and needs that go with it. Package env compiles a Spec (and
// its Extension) into variants; nothing else does.
type Variant struct {
	CompareTools   bool               `json:"compare_tools,omitempty"`
	Target         ExecutionTarget    `json:"target"`
	Cards          int                `json:"cards"` // 0 = CPU only; GPU width is decided by placement
	Shardable      bool               `json:"shardable,omitempty"`
	Exclusive      bool               `json:"exclusive,omitempty"` // whole card(s): advanced.exclusive: device
	Environment    *EnvironmentRecipe `json:"environment,omitempty"`
	Extension      string             `json:"extension,omitempty"` // digest; needs a derived qualification
	CPUCores       int                `json:"cpu_cores"`
	MinCPUCores    int                `json:"min_cpu_cores,omitempty"`
	MinHostBytes   uint64             `json:"min_host_bytes,omitempty"`
	MinDeviceBytes uint64             `json:"min_device_bytes,omitempty"`
	FirstRunHost   uint64             `json:"first_run_host_bytes"`   // memory v2 first-run floor or declared estimate
	FirstRunDevice uint64             `json:"first_run_device_bytes"` // total across assigned cards
	MinScratch     uint64             `json:"min_scratch_bytes,omitempty"`
	Network        bool               `json:"network,omitempty"`
	Isolation      string             `json:"isolation,omitempty"` // "" | sandboxed | ci | unsandboxed
	Tools          []string           `json:"tools,omitempty"`
	ToolHints      []string           `json:"tool_hints,omitempty"`
	Sidecars       bool               `json:"sidecars,omitempty"`
	CPUFallback    bool               `json:"cpu_fallback,omitempty"` // allowed by advanced.allow_cpu_fallback

	SidecarEnvironments []EnvironmentRecipe `json:"sidecar_environments,omitempty"`

	// Keep incompatible variants in place for grants persisted by older queues.
	PlatformConflict bool `json:"-"`

	Form *Form `json:"form,omitempty"` // nil: as the author wrote it
}

// HasToolHints reports positive evidence for the entire preference on this lane.
func (v Variant) HasToolHints(inv Inventory) bool {
	if len(v.ToolHints) == 0 {
		return false
	}
	lane, ok := inv.Lane(v.Target)
	return ok && !slices.ContainsFunc(v.ToolHints, func(tool string) bool {
		return !slices.Contains(lane.Tools, tool)
	})
}

// MacToolHints names inferred executables shipped as Apple developer tools.
// Seeing an arbitrary tool on just one OS does not establish exclusivity.
func (v Variant) MacToolHints() []string {
	var tools []string
	for _, tool := range v.ToolHints {
		switch tool {
		case "xcodebuild", "xcrun":
			tools = append(tools, tool)
		}
	}
	return tools
}

// HasMacTools verifies the required tools on a macOS execution lane.
func (l ExecutionLane) HasMacTools(tools []string) bool {
	return l.Kind.OS == "darwin" && len(tools) != 0 && !slices.ContainsFunc(tools, func(tool string) bool {
		return !slices.Contains(l.Tools, tool)
	})
}

// Observation records one ended attempt or one completed background build.
// A build has no job or outcome and teaches only setup time.
type Observation struct {
	BuildRecipe      string      `json:"build_recipe,omitempty"`
	Form             *FormResult `json:"form,omitempty"` // a verdict on the variant's form
	Comparison       Comparison  `json:"comparison,omitzero"`
	ReadyEnvironment bool        `json:"ready_environment,omitempty"` // grant confirmed every environment was reusable
	// Time with another running process tree on the same device. Nil when
	// the worker did not observe the full attempt, including after adoption.
	DeviceOverlap *time.Duration `json:"device_overlap,omitempty"`

	Job         string              `json:"job"` // a job's own attempts outrank its kind's
	Work        WorkKey             `json:"work"`
	MemoryWork  WorkKey             `json:"memory_work,omitempty"` // frozen execution and input recipe
	Program     WorkKey             `json:"program,omitempty"`     // the kind of work, Spec.ProgramRecipe
	Variant     string              `json:"variant"`               // VariantKey
	Machine     string              `json:"machine"`
	Platform    MachineKind         `json:"platform"`
	Fingerprint string              `json:"fingerprint"`
	At          time.Time           `json:"at"`
	Outcome     Outcome             `json:"outcome"`
	Run         time.Duration       `json:"run"`                // command start to exit
	Setup       time.Duration       `json:"setup"`              // worker grant receipt to process custody
	NoGuest     string              `json:"no_guest,omitempty"` // why a guest of version Guest couldn't run Program
	Guest       int                 `json:"guest,omitempty"`
	Prepared    bool                `json:"prepared,omitempty"` // grant required no build or qualification
	Staging     time.Duration       `json:"staging"`            // the staging part of Setup
	StagedBytes uint64              `json:"staged_bytes"`
	Peaks       map[string]PoolPeak `json:"peaks,omitempty"`        // "ram", "card" -> peak
	MemoryFloor map[string]uint64   `json:"memory_floor,omitempty"` // observed over-grant use, exact recipe only
	Stopped     bool                `json:"stopped,omitempty"`      // a started run was asked to end: its peak is a lower bound
	CPUCores    float64             `json:"cpu_cores"`              // measured average cores used
	Disk        *DiskUse            `json:"disk,omitempty"`
	Beside      *Load               `json:"beside,omitempty"` // everything else on the machine during the run
	SaveSeconds float64             `json:"save_seconds,omitempty"`
	Name        string              `json:"name,omitempty"`  // project/name: what its runs are compared by for stalls
	Quiet       time.Duration       `json:"quiet,omitempty"` // longest stretch without a sign of work (AttemptReading.Quiet)

	CheckoutMemory WorkKey `json:"-"` // derived from retained checkout jobs for RAM admission
}

// MemoryShort reports a proven shortage above the admission estimate, or a
// kernel kill attributed to the job. A host fault within its grant is not one.
func (o Observation) MemoryShort(pk PoolPeak) bool {
	return (o.Outcome == OutcomeJobFault || o.Outcome == OutcomeHostFault) &&
		(pk.Killed || o.Outcome == OutcomeJobFault && pk.OverE) &&
		!(pk.Killed && o.Outcome == OutcomeHostFault && pk.Expected > 0 && pk.Bytes <= pk.Expected)
}

// A failed command consumes a trial key but gives no output verdict.
// Remember only its most recent identity, separately from the comparison.
type FailedTrial struct {
	Fingerprint string `json:"fingerprint"`
	Job         string `json:"job,omitempty"`
	Revision    string `json:"revision,omitempty"`
}

// Fingerprint is set only for an output verdict. Failed is private to
// qualification and never authorizes or rules out a placement.
type Comparison struct {
	Fingerprint string       `json:"fingerprint"`
	Trial       string       `json:"trial,omitempty"`
	Failed      *FailedTrial `json:"failed,omitempty"`
	Devices     []string     `json:"devices,omitempty"`
	Matched     bool         `json:"matched"`
	Invalidated bool         `json:"invalidated,omitempty"` // implementation changed during execution
	Timing      *RunTiming   `json:"timing,omitempty"`      // estimates only, never taken from a trial
}

// TrialRevision adopts a repeated failure, but rotates the key after a
// different implementation ran, even on rollback. Don't expose job IDs.
func (c Comparison) TrialRevision(current string) string {
	if current == "" {
		return ""
	}
	fingerprint, job := c.Fingerprint, c.Trial
	if f := c.Failed; f != nil {
		if f.Fingerprint == current && f.Revision != "" {
			return f.Revision
		}
		fingerprint, job = f.Fingerprint, f.Job
	}
	sum := sha256.Sum256([]byte(current + "\x00" + fingerprint + "\x00" + job))
	return hex.EncodeToString(sum[:])
}

// RunTiming prices accepted commands on one implementation and card set.
type RunTiming struct {
	Duration     time.Duration `json:"duration,omitempty"`
	Spread       time.Duration `json:"spread,omitempty"`
	Samples      float64       `json:"samples,omitempty"`
	DeviceTiming DeviceTiming  `json:"device_timing,omitzero"`
}

// Comparisons are specific to the sorted set of awarded cards. A pass on
// a pair proves neither card alone, and CPU evidence has an empty set.
type Comparisons []Comparison

func (cs Comparisons) For(devices []string) Comparison {
	for _, c := range cs {
		if slices.Equal(c.Devices, devices) {
			return c
		}
	}
	return Comparison{}
}

// Only include the tools used by this implementation on its execution
// lane. Installing a compiler for another backend must not erase a pass.
func (i Inventory) ComparisonFingerprint(v Variant) string {
	// Inventory covers OS, hardware and drivers. A worker upgrade can
	// also change preparation and launch behavior.
	if i.Fingerprint == "" {
		return ""
	}
	base := i.Fingerprint + "/" + i.BinarySHA256
	if v.Form != nil && v.Form.Kind == FormCUDAOnMetal {
		base += "/" + i.FormVersion
	}
	// The same lock can run as an isolated image or as a local
	// installation. Worker capability selects the implementation.
	// Eviction alone only changes the cost of preparing it again.
	if r := v.Environment; r != nil && r.ImageKey != "" {
		key, lent := r.Key, i.lent(v)
		if i.IsolatedEnvironmentBuilds == "ready" && !lent && !i.withholdsImage(*r, lent) {
			key = r.ImageKey
		} else if r.IsolatedImage() {
			return "" // capability disappeared after delivery
		}
		if !i.withholdsImage(*r, lent) {
			sum := sha256.Sum256([]byte(key))
			base += "/env-" + hex.EncodeToString(sum[:])
		}
	}
	if len(v.Tools) == 0 {
		return base
	}
	lane, ok := i.Lane(v.Target)
	if !ok || lane.ToolProbeFailed {
		return ""
	}
	h := sha256.New()
	for _, name := range v.Tools {
		revision := lane.ToolVersions[name]
		if revision == "" {
			return ""
		}
		h.Write([]byte(name + "\x00" + revision + "\x00"))
	}
	return base + "/" + hex.EncodeToString(h.Sum(nil))
}

func (i Inventory) ToolBlocker(v Variant) string {
	if v.CompareTools && i.ComparisonFingerprint(v) == "" {
		return "the worker could not identify the required executables, check its PATH and version"
	}
	return ""
}

func (c Comparison) Blocker(verifiedOnly bool) string {
	if c.Fingerprint != "" && !c.Matched {
		return "output differed from the reference on this target, check the implementation or reference"
	}
	if verifiedOnly && !c.Matched {
		return "no matching result on this target, use --qualify with --reference only for a repeatable test or run once with --reference"
	}
	return ""
}

// Outcome attributes an attempt end. Planned and cancelled teach nothing.
type Outcome string

const (
	OutcomeAccepted  Outcome = "accepted"   // succeeded, outputs verified
	OutcomeJobFault  Outcome = "job_fault"  // command failed, OOM over E, bad output
	OutcomeHostFault Outcome = "host_fault" // build failure, device fault, staging failure, launch refused, loss
	OutcomePlanned   Outcome = "planned"    // preemption, yield, owner return, leave, upgrade
	OutcomeCancelled Outcome = "cancelled"
)

type PoolPeak struct {
	Bytes    uint64 `json:"bytes"`
	Expected uint64 `json:"expected,omitempty"` // E on the grant
	Clean    bool   `json:"clean"`
	OverE    bool   `json:"over_e,omitempty"` // high-water exceeded the grant (R5)
	Killed   bool   `json:"killed,omitempty"` // kernel OOM kill (R5)
	Seen     uint64 `json:"seen,omitempty"`   // with Killed, the most a reading showed: Bytes is the kernel's count, with file cache in it
}

// Outgrew is what the run is known to need more than. The kernel's count at a
// kill holds file cache too. Unless a reading of the job's own memory reached
// its grant, others may have filled the machine, and the same grant can do.
func (p PoolPeak) Outgrew() uint64 {
	switch {
	case !p.Killed || p.Expected == 0: // an old record has no grant
		return max(p.Bytes, p.Expected)
	case p.Seen >= p.Expected:
		return p.Seen
	}
	return p.Expected - 1
}

// ReadyKey is the Ready entry a machine reports once an extension variant
// is qualified there, and "" for a variant that needs no qualification.
func ReadyKey(v Variant) string {
	if v.Extension == "" {
		return ""
	}
	return "qualified:" + v.Extension + "/" + VariantKey(v)
}

// FailedKey is the Ready entry a machine reports while an extension
// variant's qualification check has failed there under the current device
// and host fingerprints, and "" for a variant that needs no qualification.
// The route is unqualified: a fingerprint change, a new digest or an
// explicit `myce extension check` decides it again (#2913).
func FailedKey(v Variant) string {
	if v.Extension == "" {
		return ""
	}
	return "check_failed:" + v.Extension + "/" + VariantKey(v)
}

// CheckDeviceSet identifies a collective check regardless of allocation order.
func CheckDeviceSet(ids []string) string {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	key, _ := json.Marshal(sorted)
	return string(key)
}

// FailedDevice applies only to single-card checks. An explicit recheck
// can replace the failed receipt.
func (j *JobView) FailedDevice(v Variant, ready []string, id string) bool {
	return !j.Recheck && v.Extension != "" && v.Cards == 1 && slices.Contains(ready, FailedKey(v)+"/"+id)
}

// QualifiedDevices checks the worker's receipts for this exact card set.
func (j *JobView) QualifiedDevices(v Variant, ready, ids []string) bool {
	if v.Extension == "" || j.Recheck || len(ids) == 0 {
		return true
	}
	if len(ids) == 1 {
		return !j.FailedDevice(v, ready, ids[0])
	}
	v.Cards = len(ids)
	return !slices.Contains(ready, FailedKey(v)+"/"+CheckDeviceSet(ids))
}

// ReusesRecipe is the boundary between an attempt-owned install and a
// retained recipe. Only the latter can use a Ready key or share build space.
func (v Variant) ReusesRecipe(r *EnvironmentRecipe, ephemeral bool, m *MachineView) bool {
	return v.KeepsEnvironment(ephemeral, m.Inventory) || m.Inventory.RetainsData(0) && (!ephemeral || r.IsolatedImage() || r.LockedWheels() || v.RetainsPublicEnvironment(m))
}

func (v Variant) HasEnvironment() bool {
	return v.Environment != nil || len(v.SidecarEnvironments) != 0
}

// Prepared reports that this launch needs no build or qualification.
func (v Variant) Prepared(ephemeral bool, m *MachineView) bool {
	if v.missingEnvironment(ephemeral, m, m.Ready) != nil {
		return false
	}
	return v.Extension == "" || slices.Contains(m.Ready, ReadyKey(v))
}

func (v Variant) missingEnvironment(ephemeral bool, m *MachineView, ready []string) *EnvironmentRecipe {
	missing := func(r *EnvironmentRecipe) bool {
		return !slices.Contains(ready, r.Key) || !v.ReusesRecipe(r, ephemeral, m)
	}
	if v.Environment != nil && v.Environment.Key != "" && missing(v.Environment) {
		return v.Environment
	}
	for i := range v.SidecarEnvironments {
		if r := &v.SidecarEnvironments[i]; missing(r) {
			return r
		}
	}
	return nil
}

func (v Variant) ProjectNPM() bool {
	return v.Extension == "" && v.Environment.LockedNPM()
}

func (v Variant) UsesLockedNPM() bool {
	return v.Environment.LockedNPM() || slices.ContainsFunc(v.SidecarEnvironments, func(r EnvironmentRecipe) bool {
		return r.LockedNPM()
	})
}

func (v Variant) AllowsNodeTarget(t ExecutionTarget) bool {
	return v.Environment.allowsNodeTarget(t) && !slices.ContainsFunc(v.SidecarEnvironments, func(r EnvironmentRecipe) bool {
		return !r.allowsNodeTarget(t)
	})
}

// EnvironmentBlocker explains known lock coverage limits on an execution lane.
func (v Variant) EnvironmentBlocker(t ExecutionTarget) string {
	switch {
	case !v.AllowsNodeTarget(t):
		return "its locked Pixi Node layer does not cover this system"
	case v.Environment == nil || allowsLockedTarget(v.Environment.LockTargets, t):
		return ""
	case v.Environment.Backend == "pixi":
		return "its frozen Pixi workspace does not cover " + t.OS + "/" + t.Arch + "; add the platform to pixi.toml and run pixi lock"
	default:
		return "its frozen uv lock does not cover " + t.OS + "/" + t.Arch + "; add the platform to tool.uv.environments in pyproject.toml and run uv lock"
	}
}

func (v Variant) SharedGPUEnvironment() bool {
	return v.Cards > 0 && (v.Environment != nil && v.Environment.Key != "" || len(v.SidecarEnvironments) > 0)
}

// SameLocks reports whether v and o install the same frozen packages.
func (v Variant) SameLocks(o Variant) bool {
	same := func(a, b EnvironmentRecipe) bool {
		return a.Key == b.Key || a.Retarget == b.Retarget && a.Backend == b.Backend && a.Environment == b.Environment && a.Python == b.Python &&
			a.LockFile == b.LockFile && maps.EqualFunc(a.Files, b.Files, bytes.Equal) && a.FilesRef == nil && b.FilesRef == nil
	}
	if v.Environment == nil || o.Environment == nil {
		return v.Environment == o.Environment && slices.EqualFunc(v.SidecarEnvironments, o.SidecarEnvironments, same)
	}
	return same(*v.Environment, *o.Environment) && slices.EqualFunc(v.SidecarEnvironments, o.SidecarEnvironments, same)
}

// ForInventory selects the isolated image and its cold staging estimate
// only when the worker proved its build and view capabilities.
func (v Variant) ForInventory(inv Inventory) Variant {
	lent := inv.lent(v)
	withheld := func(r EnvironmentRecipe) bool { return inv.withholdsImage(r, lent) }
	if v.Environment != nil && withheld(*v.Environment) || slices.ContainsFunc(v.SidecarEnvironments, withheld) {
		v = v.mapRecipes(func(r EnvironmentRecipe) EnvironmentRecipe {
			if withheld(r) {
				r.ImageKey, r.UnhashedImage = "", false
			}
			return r
		})
	}
	if inv.IsolatedEnvironmentBuilds != "ready" || lent {
		return v
	}
	target := v.isolatedBuildTarget(inv)
	return v.mapRecipes(func(r EnvironmentRecipe) EnvironmentRecipe {
		return r.SelectImage().withTargetStaging(target)
	})
}

// withholdsImage reports that r's image must not be named to this worker. One
// from before UnhashedImages refuses such a lock for good, which would fail
// the job. A guest's environment comes from a machine this inventory does not
// describe, so it installs as before.
func (inv Inventory) withholdsImage(r EnvironmentRecipe, lent bool) bool {
	return r.UnhashedImage && (lent || !inv.UnhashedImages)
}

// BuildsImages reports whether this worker can build every image v selected.
func (inv Inventory) BuildsImages(v Variant) bool {
	builds := func(r EnvironmentRecipe) bool {
		return !r.IsolatedImage() || inv.IsolatedEnvironmentBuilds == "ready" && (inv.UnhashedImages || !r.UnhashedImage)
	}
	return (v.Environment == nil || builds(*v.Environment)) &&
		!slices.ContainsFunc(v.SidecarEnvironments, func(r EnvironmentRecipe) bool { return !builds(r) })
}

// lent reports that inv's machine runs v in a guest. Its environment then
// comes from another machine, so what this one can build doesn't count.
func (inv Inventory) lent(v Variant) bool {
	l, ok := inv.Lane(v.Target)
	return ok && l.From != ""
}

// ForPrewarmStage persists the estimate for this worker while leaving
// recipe selection to delivery's fresh inventory check.
func (v Variant) ForPrewarmStage(inv Inventory) Variant {
	if !inv.SupportsTargetedStaging() || inv.lent(v) {
		return v
	}
	target := v.isolatedBuildTarget(inv)
	return v.mapRecipes(func(r EnvironmentRecipe) EnvironmentRecipe {
		if estimate, ok := r.TargetStaging[target]; ok {
			r.StagingHint = &TargetStagingEstimate{Target: target, Bytes: estimate}
		}
		return r
	})
}

func (v Variant) mapRecipes(fn func(EnvironmentRecipe) EnvironmentRecipe) Variant {
	if v.Environment != nil {
		selected := fn(*v.Environment)
		v.Environment = &selected
	}
	v.SidecarEnvironments = slices.Clone(v.SidecarEnvironments)
	for i := range v.SidecarEnvironments {
		v.SidecarEnvironments[i] = fn(v.SidecarEnvironments[i])
	}
	return v
}

func (v Variant) isolatedBuildTarget(inv Inventory) ExecutionTarget {
	if !inv.SupportsTargetedStaging() {
		return ExecutionTarget{}
	}
	kind := inv.KindFor(v.Target)
	return ExecutionTarget{OS: kind.OS, Arch: kind.Arch}
}

func (r EnvironmentRecipe) withTargetStaging(target ExecutionTarget) EnvironmentRecipe {
	estimate, ok := r.TargetStaging[target]
	if hint := r.StagingHint; !ok && hint != nil && hint.Target == target {
		estimate, ok = hint.Bytes, true
	}
	if ok {
		r.AllPlatformStagingEstimate = r.StagingEstimate
		r.StagingEstimate = estimate
	}
	r.TargetStaging = nil
	r.StagingHint = nil
	return r
}

func (v Variant) UsesWheelImages() bool {
	return v.Environment.LockedWheels() || slices.ContainsFunc(v.SidecarEnvironments, func(r EnvironmentRecipe) bool {
		return r.LockedWheels()
	})
}

func (v Variant) UsesIsolatedImages() bool {
	return v.Environment.IsolatedImage() || slices.ContainsFunc(v.SidecarEnvironments, func(r EnvironmentRecipe) bool {
		return r.IsolatedImage()
	})
}

// RetainsPublicEnvironment requires a worker that can expose the public
// recipe read-only, including when the job runs without a full sandbox.
func (v Variant) RetainsPublicEnvironment(m *MachineView) bool {
	if !m.Inventory.RetainsData(0) || !m.PublicEnvironments || v.Extension != "" || v.Environment == nil || !v.Environment.PublicPackages {
		return false
	}
	lane, ok := m.Inventory.Lane(v.Target)
	return ok && (slices.Contains(lane.Sandbox, "bwrap") || slices.Contains(lane.Sandbox, "seatbelt"))
}

func (v Variant) PreparesBeforeGrant(ephemeral bool, m *MachineView) bool {
	if !m.Inventory.RetainsData(0) {
		return false
	}
	if lane, ok := m.Inventory.Lane(v.Target); ok && lane.From != "" {
		return false // its donor prepares it, and this machine's own ready keys say nothing about it
	}
	return v.UsesIsolatedImages() || v.UsesWheelImages() ||
		v.SharedGPUEnvironment() && (!ephemeral || v.RetainsPublicEnvironment(m))
}

func (v Variant) MissingBeforeGrant(ephemeral bool, m *MachineView, ready []string) *EnvironmentRecipe {
	if !v.PreparesBeforeGrant(ephemeral, m) {
		return nil
	}
	if !ephemeral || !(v.UsesIsolatedImages() || v.UsesWheelImages()) {
		return v.missingEnvironment(ephemeral, m, ready)
	}
	missingImage := func(r *EnvironmentRecipe) bool {
		return (r.LockedWheels() || r.IsolatedImage()) && !slices.Contains(ready, r.Key)
	}
	if missingImage(v.Environment) {
		return v.Environment
	}
	for i := range v.SidecarEnvironments {
		if r := &v.SidecarEnvironments[i]; missingImage(r) {
			return r
		}
	}
	return nil
}

// VariantKey is the stable variant identity: "os/arch/platform/cards", then
// the form if nobody wrote it, so its times, sizes and failures are its own.
func VariantKey(v Variant) string {
	return v.Target.OS + "/" + v.Target.Arch + "/" + v.Target.Platform + "/" + itoa(v.Cards) + v.Form.key()
}

// VariantKeyOn is the variant key of v as it runs on a machine of kind k,
// its target's empty OS and arch filled from k. Learning records every
// attempt's history and looks every route up under this key, so the same
// work on the same machine finds its history whether its entry named the
// OS and arch or left them to the machine.
func VariantKeyOn(v Variant, k MachineKind) string {
	v.Target = v.Target.On(k)
	return VariantKey(v)
}

// DeviceTiming separates comparable single-card runs when sharing has
// measurably increased their duration.
type DeviceTiming struct {
	Solo, Shared             time.Duration
	SoloSpread, SharedSpread time.Duration
}

// Estimate is the one estimate per (work, variant, machine).
type Estimate struct {
	Comparisons Comparisons `json:"comparisons,omitempty"`
	// Resolve uses the displaced trial to key a repeat. A fresh PATH
	// answer during a first trial must not create a second submission.
	Superseded         Comparisons   `json:"-"`
	DeviceTiming       DeviceTiming  `json:"device_timing,omitzero"`
	Sharing            Sharing       `json:"sharing,omitzero"`        // this kind of GPU, whatever ran on it
	MissingBytes       uint64        `json:"missing_bytes,omitempty"` // known input transfer, used to break a timing tie
	Duration           time.Duration `json:"duration"`                // decayed mean of accepted run time; Unknown with no history
	Spread             time.Duration `json:"spread"`                  // decayed spread; Unknown with no history
	Setup              time.Duration `json:"setup"`                   // 0 when prepared; Unknown when unprepared with no history
	Success            float64       `json:"success"`                 // accepted / attributed ends; 1 with no history
	Samples            float64       `json:"samples"`                 // effective sample count
	PeakHost           uint64        `json:"peak_host"`               // memory v2 E for RAM (first-run floor with no history)
	CheckoutHost       bool          `json:"-"`                       // RAM was guessed from earlier source
	HostSource         MemorySource  `json:"-"`
	CardSource         MemorySource  `json:"-"`
	LostHost, LostCard uint64        `json:"-"`         // temporary observed floor, capped across compatible routes
	KindHost, KindCard uint64        `json:"-"`         // the most its kind of work has needed in this form; 0 = not seen
	HostPast           uint64        `json:"-"`         // with MemoryDoubled: it ran out of memory at this much, so it needs more
	KindPast           uint64        `json:"-"`         // one of its kind ran out of memory here at this much, and KindHost is double it
	CardPast           uint64        `json:"-"`         // the same for its GPU
	DeclaredHost       bool          `json:"-"`         // changing the declared size would change PeakHost
	PeakCard           uint64        `json:"peak_card"` // total balanced device need on discrete cards
	Cores              float64       `json:"cores"`     // measured cores; declared with no history
	SaveTime           time.Duration `json:"save_time"` // measured save; Unknown with none
	FetchRate          float64       `json:"-"`         // bytes a second files have reached this machine at; 0 when none have

	FormLeft int    `json:"form_left,omitempty"` // results real work may still take from a Form.Check form before its next check; 0 = it may only be tried
	Refused  string `json:"refused,omitempty"`   // why this form can never run this work here
	KindRuns uint64 `json:"-"`                   // jobs of its kind that ended well as written
}

// OnDevices starts from an unoccupied card. Placement can then apply
// that card's measured contention for the expected command overlap.
func (e Estimate) OnDevices(devices []string) Estimate {
	c := e.Comparisons.For(devices)
	if t := c.Timing; c.Matched && t != nil {
		e.Duration, e.Spread, e.Samples = t.Duration, t.Spread, t.Samples
		e.DeviceTiming = t.DeviceTiming
		if d := t.DeviceTiming; d.Solo > 0 && d.Shared > 0 {
			e.Duration, e.Spread = d.Solo, d.SoloSpread
		}
	}
	return e
}

// T is the expected time to an accepted result for a route that starts
// after wait: wait + setup + duration / success. Unknown terms give Unknown.
func (e Estimate) T(wait time.Duration) time.Duration {
	if e.Duration == Unknown || e.Setup == Unknown || wait == Unknown || e.Success <= 0 {
		return Unknown
	}
	return wait + e.Setup + time.Duration(float64(e.Duration)/e.Success)
}

// EstimateInput keeps the identity used for learning separate from this
// placement's download. Incomplete sizes rely on history for the remainder.
type EstimateInput struct {
	Job                       string
	Work, MemoryWork          WorkKey
	CheckoutMemory            WorkKey
	Program                   WorkKey // the kind of work; empty: Work
	MissingBytes, CachedBytes uint64
	CompleteSizes             bool
	UnsizedDownload           bool // a known cache miss needs transfer history, unlike a legacy estimate
	Ephemeral                 bool
}

// TransferHints combines the reported cache and recent producer outputs
// for transfer estimates only. Disk admission needs the reported cache.
func (m *MachineView) TransferHints() map[string]bool {
	if len(m.Cached) == 0 {
		return m.RecentInputs
	}
	cached := make(map[string]bool, len(m.Cached)+len(m.RecentInputs))
	maps.Copy(cached, m.RecentInputs)
	for _, key := range m.Cached {
		cached[key] = true
	}
	return cached
}

// EstimateInput prices known files even if a model has no declared size.
// Private staging downloads every key, regardless of shared cache contents.
func (j *JobView) EstimateInput(cached map[string]bool) EstimateInput {
	input := EstimateInput{Job: j.ID, Work: j.Work, MemoryWork: j.MemoryWork, Program: j.Program, Ephemeral: j.Ephemeral}
	if j.Class != "production" && j.Class != "interactive" && !j.Replica && !j.ResidentStage && !j.ProductionHelper && j.RAMLimit == 0 {
		input.CheckoutMemory = j.CheckoutMemory
	}
	d := j.SetupDisk
	if !j.PriceInputs {
		return input
	}
	if d == nil {
		d = &SetupDisk{} // only snapshots without a byte declaration
	}
	// A restore contributes one download, not its writable copy.
	restore := d.RestoreBytes
	for key, size := range d.Restore {
		if !j.Ephemeral && cached[key] {
			restore -= min(restore, size)
			input.CachedBytes = AddBytes(input.CachedBytes, size)
		}
	}
	input.MissingBytes = AddBytes(restore, d.UnkeyedCache-d.modelBytes)
	var hit, miss bool
	for _, key := range j.Inputs {
		warm := !j.Ephemeral && cached[key]
		size, known := d.Cache[key]
		if !known {
			hit, miss = hit || warm, miss || !warm
			continue
		}
		if archive, ok := d.ArchiveBytes[key]; ok {
			size = archive
		}
		if warm {
			input.CachedBytes = AddBytes(input.CachedBytes, size)
		} else {
			input.MissingBytes = AddBytes(input.MissingBytes, size)
		}
	}
	// An aggregate declaration prices all the snapshots together. Do
	// not guess the share of a partially cached set.
	if miss && !hit && d.modelBytes > 0 {
		input.MissingBytes = AddBytes(input.MissingBytes, d.modelBytes)
	} else if miss {
		input.UnsizedDownload = true
	}
	input.CompleteSizes = !input.UnsizedDownload
	return input
}

// Estimator answers estimates. Package learn builds it from Observations.
// The job's own attempts outrank its work's.
type Estimator interface {
	Estimate(input EstimateInput, variant Variant, machine MachineView) Estimate
	// Refused is why a rebuilt form was found wrong, "" if it was not.
	Refused(RebuiltBy) string
	// Unsuited is why a guest couldn't run this program, "" if none has tried
	// or it could.
	Unsuited(program WorkKey) string
}

// ---- Planner input and output -------------------------------------------

// Opening records a prepared placement and the finite set of attempts
// whose settlement it may rely on. A new grant never joins that set.
type Opening struct {
	GroupLimit int `json:",omitempty"` // immutable fan-out limit on the selected piece
	PeakCard   uint64
	CardSource MemorySource
	Since      time.Time // when it began on this machine
	By         time.Time `json:",omitzero"` // the room was first due then: later work must be out by it
	Generation uint64
	Machine    string
	Variant    int
	Devices    []string
	Whole      bool
	Cores      float64
	Expected   map[string]uint64
	Scratch    uint64
	Releases   []AttemptRef
}

// Snapshot contains the in-memory placement inputs for one queue decision.
type Snapshot struct {
	StoreHost   string `json:"-"`
	StoreVolume string `json:"-"`

	// During all-or-nothing admission, charge each proposed copy against
	// the space its set can reclaim before considering the next copy.
	AdmitReplicas string `json:",omitempty"` // proposed fan-out parent

	Now        time.Time
	Machines   []MachineView
	Jobs       []JobView // queued, running, stopping and paused jobs
	Policy     Policy
	Usage      map[string]float64 // project -> decayed slot-seconds (24 h half-life)
	BuildTiers map[string]int     `json:",omitempty"` // recipe -> best live job tier
}

type MachineView struct {
	LastProductionEnd time.Time `json:"-"`
	PendingProduction bool      `json:"-"` // production reservation or first offer in this check-in

	AgentHost    bool              `json:"agent_host,omitempty"`
	Holds        HostHolds         `json:"holds,omitempty"`
	LastSeen     time.Time         `json:"-"`          // when the queue accepted the last check-in
	Preparing    map[string]uint64 `json:",omitempty"` // builds offered or under way -> the disk each was admitted with
	ID           string
	Session      string               `json:"-"`
	Version      string               // the release the machine's worker last checked in with
	Refusals     map[WorkKey]Refusals `json:"-"` // engine recipe -> why an earlier engine of it couldn't launch here
	Inventory    Inventory
	Sample       Sample
	Role         string            // node | services | interactive
	Fresh        bool              // an accepted report from this queue session is still on time
	Silent       bool              // past the check-in deadline or declared lost
	Lost         bool              // the queue has declared the machine lost, beyond a late check-in
	Allowance    time.Duration     // measured check-in allowance: bounds waits on this machine's next report
	Off          string            // non-empty: operator maintenance reason (whole host)
	DevicesOff   map[string]string // device ID -> reason
	Lending      bool              // personal: lending switch on and owner away (or "on lends fully")
	Ready        []string          // prepared environment keys, qualified (ReadyKey) and failed (FailedKey) extension variant keys
	Cached       []string          // input cache keys present
	RecentInputs map[string]bool   `json:"-"` // transfer hints only, never volume evidence
	Running      []RunningAttempt
	DiskLeaving  uint64               `json:",omitempty"` // what attempts whose processes are gone still have on disk, and will give back
	FilesStay    int                  `json:",omitempty"` // how many of them have files that their worker can't delete
	Reserve      uint64               // ruled owner reserve on RAM, already reflected in Pool.ReserveBytes
	AwaitingRAM  bool                 // an immediate stop needs a newer memory reading
	Unsized      []UnsizedRun         `json:"-"` // the last jobs of unknown size that ended here
	SetUp        map[string]time.Time `json:"-"` // environment recipe -> when a command last began in one set up here for it

	CustodyIncomplete bool // worker cannot verify its local launch ledger

	BuildCleanup       *BuildCleanupHold `json:",omitempty"`
	BuildRAM           uint64            `json:",omitempty"` // canceled installers hold this RAM until they exit
	SetupPermits       int               `json:",omitempty"`
	Prewarm            bool              // worker supports environment builds outside a grant
	PublicEnvironments bool              // worker can retain read-only public environments for ephemeral jobs
	Environments       map[string]EnvironmentPreparation
	BuildStaging       map[string]uint64
}

// UnsizedRun is one job that ended before anybody knew its size.
type UnsizedRun struct {
	Work       WorkKey
	Start, End time.Time
	RAM        uint64 // the most it was seen to use
	CPU        bool   // native CPU payload with no assigned device
	Well, Over bool   // it ended by itself, or in trouble over memory
}

type RunningAttempt struct {
	Ref                AttemptRef
	LaunchProofSHA256  string `json:"launch_proof_sha256,omitempty"`
	Variant            int    // index into the job's variants
	Machine            string
	Devices            []string
	Whole              bool // holds its devices whole (SharesDevice)
	Cores              float64
	Threads            int               `json:",omitempty"` // told to its command, which may borrow spare cores beyond Cores
	Expected           map[string]uint64 // pool -> E at start
	StartedAt          time.Time         // grant time while launching, then the observed start
	RunBeforeReport    time.Duration     `json:",omitempty"` // worker elapsed at first start report, for forecast progress only
	ForecastStart      time.Time         `json:",omitzero"`  // fixed at grant until the command starts
	Launching          bool              // the worker has not reported a command start
	Prepare            bool              `json:",omitempty"` // its environment was not ready when it was granted
	Exited             bool              `json:",omitempty"` // the worker has reported that the process tree is gone
	ExitedAt           time.Time         `json:",omitzero"`  // when it reported that; its result is accepted a moment later
	Stopping           bool
	StopAt             time.Time // when the stop began (zero unless Stopping)
	Inactive           bool      `json:",omitempty"` // execution authority has expired or ended, but the reservation remains
	UnconfirmedCustody bool      `json:",omitempty"` // the bound worker cannot reconcile this reservation by omission
	CustodyInactiveAt  time.Time `json:"-"`          // when an unconfirmed reservation lost execution authority
	Resumable          bool      // stopping it keeps what it has done, by its own saves or as CanMove says
	Backfill           bool      // started as movable backfill behind a higher-ranked fence
	LetInBy            string    `json:",omitempty"` // the waiting job this was started beside, as work there is room for with it
	LastSave           time.Time
	Class              string

	ReleaseBy time.Time `json:"-"` // fixed release forecast from the queue's stop record
	StopFor   string    `json:"-"` // waiter that already requested this release

	Known    map[string]uint64 `json:"-"`          // the size a guess has turned out to have, by the plan whose grants are being rechecked
	Guessed  bool              `json:",omitempty"` // Expected was a guess, so what it has used since replaces it
	Stated   []string          `json:",omitempty"` // the pools of a guess whose own size was none
	Trial    bool              `json:",omitempty"` // checks an unproven form; its result is compared, never delivered
	CanPause bool              `json:",omitempty"` // its processors can stop and restart in place; memory and cards stay held
	Paused   bool              `json:",omitempty"` // it is stopped in place now
	CanMove  string            `json:",omitempty"` // MoveProgram, MoveSaves, or "" when stopping it loses its work
	StaysWhy string            `json:",omitempty"` // why CanMove is ""
	StopTo   string            `json:",omitempty"` // machine a stop in progress is carrying it to
	CutOff   bool              `json:",omitempty"` // it came here because its machine went silent
}

const (
	MoveProgram = "program" // frozen whole and carried on
	MoveSaves   = "saves"   // continues from its own checkpoint
)

// JobView is one schedulable job as the planner sees it.
type JobView struct {
	CheckoutMemory WorkKey `json:"-"`

	TranslationBlocker string `json:",omitempty"` // why current policy forbids this translation opt-in

	ProductionHelper bool `json:"-"` // an upstream job that production needs

	PlacementCost *PlacementCost `json:",omitempty"`
	VerifiedOnly  bool           `json:",omitempty"`
	NoGPUServer   bool           `json:",omitempty"` // it starts without one (Launch.NoGPUServer)
	ResidentStage bool
	Entry         string `json:",omitempty"`
	PortField     string `json:",omitempty"`

	Opening       *Opening `json:",omitempty"`
	ID            string
	Project       string
	Class         string // production | interactive | deadline | experiment | ci | test | batch | rollout | eval
	State         JobState
	Ready         bool   // dependencies accepted; false => ReasonUpstream
	Upstream      string // the producer job while not Ready: of one split into pieces, the last piece still to come
	Queued        time.Time
	WaitingSince  time.Time
	Deadline      *time.Time
	StartBy       *time.Time
	GiveUpAt      *time.Time
	Stage         int // pipeline depth: later stages of a started pipeline go first (within project)
	Priority      string
	Work          WorkKey
	MemoryWork    WorkKey
	Program       WorkKey // Spec.ProgramRecipe
	RAMProbeTried bool    `json:"-"`
	RAMProbeFloor uint64  `json:"-"` // lower bound from an attempt stopped at its limit
	RAMLimit      uint64  `json:"-"` // the opted-in cap, usable only on an enforcing route
	Variants      []Variant
	ParityKinds   []string      // nil when approval is unnecessary, empty when none is approved
	PriceInputs   bool          `json:",omitempty"` // what it would download is worth pricing
	ModelInputs   []string      `json:",omitempty"` // snapshot keys among Inputs
	Inputs        []string      // input cache keys (InputKeys): the warm-cache tie
	Group         string        // fan-out parent: its pieces share GroupLimit
	GroupLimit    int           // the parent's max_concurrency, 0 = none
	ReplicaDrain  time.Duration `json:",omitempty"`
	Replica       bool          // replica placement may displace only resumable work
	Spare         bool          `json:",omitempty"` // placed after all other waiting jobs, displacing nothing
	Allowed       []string      // project and job allow-lists, intersected; nil = any
	Excluded      []string
	Closed        map[string]string `json:",omitempty"` // machines the policy closes to its class, with why (Policy.Closed)
	PinHost       string
	PinDevice     string
	CheckIdentity string
	Resumable     bool
	Thrown        time.Duration `json:",omitempty"` // what it ran for nothing since its last save, as it was stopped for other work
	Preemptible   bool
	WallTime      time.Duration                // declared execution upper bound; 0 = unbounded
	ResumeTargets []ExecutionTarget            // where its last save as written may resume (resume_compatibility); nil: anywhere
	FormSaves     map[string][]ExecutionTarget `json:",omitempty"` // by variant key: a rebuilt form with a save of its own goes on from that instead, on these
	Frozen        bool                         `json:",omitempty"` // its save is the whole job, which only a guest can wake
	Needs         []string                     `json:",omitempty"` // and only where a lane has these Features
	SourceInParts bool                         `json:",omitempty"` // only a worker that knows parts can unpack it (Inventory.SourceParts)
	NoGuest       string                       `json:",omitempty"` // why a guest can't run it (CauseGuestUnsuited)
	YieldTo       string                       `json:"-"`          // job this attempt yielded to, until the next grant
	Running       *RunningAttempt
	Estimates     map[RouteKey]Estimate `json:"-"` // filled by core from the Estimator
	Reason        *Reason               // set by core for paused / needs_you; planner keeps it
	Extension     string                // the extension as submitted (name@version), named when its check fails
	Recheck       bool                  // `myce extension check`: runs the check even where it failed
	Logs          bool                  `json:",omitempty"` // keeps its logs, including a failed build's tail

	SetupDisk   *SetupDisk `json:",omitempty"` // split of PrivateDisk.InputBytes on workers reporting volume roles
	PrivateDisk DiskNeeds  // input manifests and job disk declarations before selecting a host
	Ephemeral   bool       // job-owned data must stay under its attempt's private root

	Refusals Refusals `json:"-"` // why machines could not take it, until it starts there

	ReplacementUntil time.Time `json:"-"` // a replacement awaiting release or fresh capacity defers further stops for this job

	CarryTo string `json:",omitempty"` // machine its last stop meant it for: a preference, never a pin
	CutOff  bool   `json:",omitempty"` // it ran until its machine went silent: its room elsewhere is due now

	Copy *JobCopy `json:",omitempty"` // while it runs: what it goes on from if its machine is lost
}

// JobCopy is a recent copy of a whole running job, safe outside its machine.
type JobCopy struct {
	Missing  map[string]int64 // bytes yet to fetch, by destination
	Standby  string           // previous destination, retained while it can take over
	Takeover time.Duration    // time to notice the loss
}

// Resumes reports whether v could go on from its save on machines of kind k.
func (j *JobView) Resumes(v *Variant, k MachineKind) bool {
	targets := j.ResumeTargets
	if len(j.FormSaves) > 0 && v.Form != nil {
		if own, ok := j.FormSaves[VariantKeyOn(*v, k)]; ok {
			targets = own
		}
	}
	return targets == nil || slices.ContainsFunc(targets, func(t ExecutionTarget) bool { return t.On(k) == v.Target.On(k) })
}

// PinnedOff reports a placement field that keeps the job off this slot.
func (j *JobView) PinnedOff(machine, slot string) bool {
	return j.PinHost != "" && j.PinHost != machine || j.PinDevice != "" && j.PinDevice != slot ||
		j.Allowed != nil && !slices.Contains(j.Allowed, machine) || slices.Contains(j.Excluded, machine) || j.Closed[machine] != ""
}

type SetupDisk struct {
	RestoreBytes uint64            `json:"-"` // checkpoint download, unless the cache has some of it
	Restore      map[string]uint64 `json:"-"` // its files by cache key
	ArchiveBytes map[string]uint64 `json:"-"` // compressed transfer when the disk reservation includes expansion
	modelBytes   uint64            // aggregate part of UnkeyedCache without per-snapshot sizes
	UnkeyedCache uint64
	Copies       uint64
	Cache        map[string]uint64
}

// StagingDisk accounts for downloads and writable copies in both live
// preflight and queue admission. Only known content can share a download.
// Pass a fresh setup to request the per-volume breakdown. Files in shared
// add to those in the spec.
func (s *Spec) StagingDisk(shared *SharedFiles, dependencies FileManifest, setup *SetupDisk) DiskNeeds {
	var d DiskNeeds
	if s.Disk != nil {
		d = *s.Disk
	}
	var inputs uint64
	borrowed := false
	if shared != nil {
		copies, sizes := shared.disk()
		inputs = AddBytes(inputs, AddBytes(copies, copies))
		if setup != nil {
			setup.Copies = AddBytes(setup.Copies, copies)
			setup.Cache, borrowed = sizes, true
		}
	}
	cache := func(key string, size uint64) {
		inputs = AddBytes(inputs, size)
		if setup != nil {
			if borrowed {
				setup.Cache, borrowed = maps.Clone(setup.Cache), false
			}
			if setup.Cache == nil {
				setup.Cache = map[string]uint64{}
			}
			setup.Cache[key] = max(setup.Cache[key], size)
		}
	}
	copies := func(files FileManifest) {
		for _, f := range files {
			size := uint64(max(0, f.SizeBytes))
			inputs = AddBytes(inputs, size)
			if setup != nil {
				setup.Copies = AddBytes(setup.Copies, size)
			}
			cache(FileKey(f), size)
		}
	}
	copies(s.Files)
	copies(dependencies)
	for _, in := range s.SharedInputs {
		var size uint64
		if len(in.Manifest) > 0 {
			for _, f := range in.Manifest {
				size = AddBytes(size, uint64(max(0, f.SizeBytes)))
			}
		} else {
			size = AddBytes(uint64(max(0, in.SizeBytes)), uint64(max(0, in.UnpackedBytes)))
		}
		key := SharedInputKey(in)
		cache(key, size)
		if setup != nil && in.Archive != "" {
			if setup.ArchiveBytes == nil {
				setup.ArchiveBytes = map[string]uint64{}
			}
			setup.ArchiveBytes[key] = uint64(max(0, in.SizeBytes))
		}
	}
	if setup != nil && d.InputBytes > inputs {
		extra := d.InputBytes - inputs
		switch len(s.ModelSnapshots) {
		case 0:
			setup.Copies = AddBytes(setup.Copies, extra)
		case 1:
			for _, model := range s.ModelSnapshots {
				cache(ModelKey(model), extra)
			}
		default:
			// An aggregate declaration gives no per-model sizes.
			setup.modelBytes = extra
			setup.UnkeyedCache = AddBytes(setup.UnkeyedCache, extra)
		}
	}
	d.InputBytes = max(inputs, d.InputBytes)
	return d
}

func (j *JobView) DiskDemand(v Variant, m *MachineView, launching bool) uint64 {
	return j.PrivateDisk.DiskDemand(v, m, launching)
}

// AddBytes caps independent file estimates at the representable maximum.
func AddBytes(a, b uint64) uint64 { return a + min(b, math.MaxUint64-a) }

func (r *EnvironmentRecipe) BuildDisk(staging map[string]uint64) uint64 {
	if r.IsolatedImage() {
		return r.PreparationDisk(0, staging)
	}
	if measured := staging[r.Key]; measured != 0 {
		return measured
	}
	if r.StagingEstimate == 0 && (r.LockFile != "" || len(r.Build) > 0) {
		return r.IsolatedStagingBytes(0)
	}
	return r.StagingEstimate
}

// Writes is what an attempt's own command may put on disk beside its inputs and
// environment. Its worker holds that much until the command ends.
func (d DiskNeeds) Writes(v Variant) uint64 {
	return AddBytes(max(v.MinScratch, d.MinScratchBytes, d.ScratchBytes), AddBytes(d.OutputBytes, d.CheckpointBytes))
}

// DiskDemand includes the cold build and staging peak on hosts that own
// every byte per attempt. Once started, the free-space sample already pays
// for the installed environment and inputs. Keep room for job writes.
func (d DiskNeeds) DiskDemand(v Variant, m *MachineView, launching bool) uint64 {
	if m.Inventory.RetainsData(0) {
		return v.MinScratch
	}
	need := d.Writes(v)
	add := func(n uint64) { need += min(n, math.MaxUint64-need) }
	if launching {
		add(d.InputBytes)
		target := v.isolatedBuildTarget(m.Inventory)
		build := func(recipe *EnvironmentRecipe) {
			if recipe == nil {
				return
			}
			if recipe.ImageKey != "" && m.Inventory.IsolatedEnvironmentBuilds == "ready" && !m.Inventory.withholdsImage(*recipe, false) {
				selected := recipe.withTargetStaging(target)
				add(2 * selected.IsolatedStagingBytes(m.BuildStaging[recipe.ImageKey]))
			} else {
				add(max(recipe.StagingEstimate, m.BuildStaging[recipe.Key]))
			}
		}
		build(v.Environment)
		for i := range v.SidecarEnvironments {
			build(&v.SidecarEnvironments[i])
		}
	}
	return need
}

type RouteKey struct {
	Variant int
	Machine string
}

// ExtensionDeviceHold follows a physical card through ordinal changes.
type ExtensionDeviceHold struct {
	QualificationOnly bool   `yaml:"qualification_only,omitempty" json:"qualification_only,omitempty"`
	Machine           string `yaml:"machine" json:"machine"`
	Identity          string `yaml:"identity" json:"identity"`
	Digest            string `yaml:"digest" json:"digest"`
}

// DeviceHeld also withholds an unidentified card until the worker can
// distinguish it from a held card on the same machine.
func (p Policy) DeviceHeld(machine string, d Device, j *JobView, v *Variant) bool {
	if j.CheckIdentity != "" && j.CheckIdentity != d.Identity {
		return true
	}
	for _, h := range p.ExtensionDeviceHolds {
		if h.Machine != machine || d.Identity != "" && d.Identity != h.Identity {
			continue
		}
		if h.QualificationOnly {
			// Reserve the physical device before maintenance is lifted.
			// Exclusive alone is insufficient: ordinary jobs can request it.
			if d.Identity == "" || !j.Recheck || j.PinDevice != d.ID || !v.Exclusive || v.Extension != h.Digest {
				return true
			}
		} else if h.Digest == v.Extension {
			return true
		}
	}
	return false
}

// Policy restricts eligibility independently of job order.
type Policy struct {
	ExtensionDeviceHolds []ExtensionDeviceHold `json:"extension_device_holds,omitempty"`
	Revision             uint64
	Allow                map[string][]string
	ClassAllow           map[string]map[string][]string `json:",omitempty"`
	MachineClasses       map[string][]string            `json:",omitempty"` // the only job classes a machine takes, for every project
	StoredOn             map[string][]string            `json:",omitempty"` // the only machines that keep a project's files
	QueueNever           []string                       `json:",omitempty"` // machines that hold no copy of the queue
	Warning              string                         `json:"-"`          // what SetPolicy found odd in it
}

// Stores reports whether machine may keep a file for longer than its own jobs
// need it, given everyone the file was stored for. The strictest of them
// decides. Files of production work go only where its project names the
// machine, so a rule nobody wrote leaves them with the queue. The queue's own
// file store, its disk and its NAS, keeps every file and isn't asked.
func (p Policy) Stores(owners map[string]int, machine string) bool {
	for owner := range owners {
		if owner == ownerPrivate || owner == OwnersEarlier {
			return false
		}
		project, production := strings.CutPrefix(owner, ownerProduction)
		if !production {
			project = strings.TrimPrefix(owner, ownerProject)
		}
		if on, ruled := p.StoredOn[project]; (ruled || production) && owner != OwnerFleet && !slices.Contains(on, machine) {
			return false
		}
	}
	return true
}

// Whose a stored file is. Names from a project carry its prefix.
const (
	ownerProject    = "project:"
	ownerProduction = "production:" // the project's production work
	ownerPrivate    = "private"
	OwnerFleet      = "fleet" // extensions, which every project may use

	// OwnersEarlier marks a file that had owners before they were noted, until
	// the queue has looked them up. It could be anyone's.
	OwnersEarlier = "earlier"
)

// FileOwners says whose this job's files are.
func (s Spec) FileOwners() map[string]int {
	owners := map[string]int{ownerProject + s.Project: 1}
	if s.EffectiveClass() == "production" {
		owners[ownerProduction+s.Project] = 1
	}
	if s.WorkerData == WorkerDataEphemeral {
		owners[ownerPrivate] = 1
	}
	return owners
}

// OwnedFile is a stored file and everyone it was stored for. For is empty
// while nothing has named an upload.
type OwnedFile struct {
	FileRef
	For map[string]int `json:"for,omitzero"`
}

// MachineRestriction explains the first owner policy rule that excludes a host.
func (p Policy) MachineRestriction(project, class, machine string) string {
	if why := p.closed(class, machine); why != "" {
		return why
	}
	if allow, ok := p.Allow[project]; ok && !slices.Contains(allow, machine) {
		return "outside the project's machine allow-list"
	}
	if allow, ok := p.ClassAllow[project][class]; ok && !slices.Contains(allow, machine) {
		return "outside the project's " + class + " machine allow-list"
	}
	return ""
}

// closed says why machine takes no jobs of this class, whatever their project.
func (p Policy) closed(class, machine string) string {
	takes, ruled := p.MachineClasses[machine]
	class = cmp.Or(class, "experiment")
	if !ruled || slices.Contains(takes, class) {
		return ""
	}
	return "the policy lets " + machine + " take only " + strings.Join(takes, " and ") + " jobs, and this one is " + class
}

// Closed lists the machines that take no jobs of this class, with why.
func (p Policy) Closed(class string) map[string]string {
	var out map[string]string
	for machine := range p.MachineClasses {
		if why := p.closed(class, machine); why != "" {
			if out == nil {
				out = map[string]string{}
			}
			out[machine] = why
		}
	}
	return out
}

// AllowedMachines intersects owner policy and authored selectors. A nil list
// means unrestricted. An empty intersection must keep its non-nil slice.
func (p Policy) AllowedMachines(s Spec) []string {
	class := s.EffectiveClass()
	allowed := s.AllowedMachines
	if allowed == nil {
		allowed = p.Allow[s.Project]
	}
	if allowed == nil {
		allowed = p.ClassAllow[s.Project][class]
	}
	if allowed == nil {
		return nil
	}
	return slices.DeleteFunc(slices.Clone(allowed), func(machine string) bool {
		return p.MachineRestriction(s.Project, class, machine) != ""
	})
}

// JobTier is the interruptible part of rank. Smaller values run first.
// An omitted level (including every existing job) means normal.
func JobTier(class, priority string) int {
	band := 6
	switch class {
	case "production":
		band = 0
	case "interactive":
		band = 3
	}
	switch priority {
	case "urgent":
		return band
	case "low":
		return band + 2
	default:
		return band + 1
	}
}

// BuildTier puts work for an added engine behind every other job's.
func BuildTier(spare bool, class, priority string) int {
	if spare {
		return JobTier("experiment", "low") + 1
	}
	return JobTier(class, priority)
}

// ReplaceableBuild is the least urgent of the active builds that must give
// up its room to work of tier, or "". A build without live demand is
// released independently. One with production demand always finishes.
func ReplaceableBuild(tier int, builds map[string]int, active []string) string {
	worst, name := max(tier, JobTier("production", "low")), ""
	for _, key := range active {
		prior, ok := builds[key]
		if !ok {
			prior = JobTier("experiment", "normal")
		}
		if prior > worst {
			worst, name = prior, key
		}
	}
	return name
}

// YieldForDisk says whether a job of tier that lacks only disk on m would fit
// once less urgent builds gave up what they have reserved, written or not,
// and which of them stops next. That is "" while the disk of those already
// stopped is on its way. fits is asked with the bytes freed on each volume.
func (m *MachineView) YieldForDisk(tier int, tiers map[string]int, fits func(freed map[string]uint64) bool) (key string, ok bool) {
	active := ActiveBuilds(m.Environments)
	freed, held := map[string]uint64{}, map[string]map[string]uint64{}
	for _, v := range m.Sample.Disk {
		for _, w := range v.Writes {
			build, isBuild := strings.CutPrefix(w.Content, "env/")
			switch {
			case !isBuild || w.Remaining == 0:
			case !slices.Contains(active, build):
				freed[v.ID] = AddBytes(freed[v.ID], w.Peak)
			default:
				if held[build] == nil {
					held[build] = map[string]uint64{}
				}
				held[build][v.ID] = AddBytes(held[build][v.ID], w.Peak)
			}
		}
	}
	active = slices.DeleteFunc(active, func(key string) bool { return held[key] == nil })
	for !fits(freed) {
		next := ReplaceableBuild(tier, tiers, active)
		if next == "" {
			return "", false
		}
		key = cmp.Or(key, next)
		for id, bytes := range held[next] {
			freed[id] = AddBytes(freed[id], bytes)
		}
		active = slices.DeleteFunc(active, func(key string) bool { return key == next })
	}
	return key, true
}

// ActiveBuilds lists every build that holds a setup permit on m: those it
// reports, and offers it has yet to answer.
func (m *MachineView) ActiveBuilds() []string {
	active := ActiveBuilds(m.Environments)
	for key := range m.Preparing {
		if !slices.Contains(active, key) {
			active = append(active, key)
		}
	}
	slices.Sort(active)
	return active
}

func ValidPriority(level string) bool {
	return level == "urgent" || level == "normal" || level == "low"
}

// SharesDevice applies the same exclusivity rule at grant and launch.
func SharesDevice(heldWhole, wantedWhole bool) bool { return !heldWhole && !wantedWhole }

// ReplicaLocation identifies one device in one replica set's placement.
type ReplicaLocation struct {
	Parent, Machine, Device string
}

// Plan is the planner's whole answer for one snapshot.
type Plan struct {
	ProductionReservations map[string][]string `json:"-"` // machine -> queued production jobs protecting it at delivery

	ColdJob        string                     `json:"-"`
	ColdFree       uint64                     `json:"-"` // physical free space needed for ColdJob, including the floor
	Openings       map[string]*Opening        `json:",omitempty"`
	ReplicaReasons map[ReplicaLocation]string `json:"-"`

	At         time.Time
	Starts     []Start
	Stops      []Stop
	Reasons    map[string]Reason // every non-running, non-terminal job
	Fences     []Fence
	Idle       []IdleSlot
	DeviceFits []DeviceFit `json:",omitempty"`
	Capacity   []CapacityAction
	Ranked     []string                     // job IDs in rank order (status and tests read it)
	VolumeNeed map[string]map[string]uint64 `json:",omitempty"` // worker -> volume -> headroom needed
	DiskNeed   map[string]uint64            // worker -> scratch room wanted in the storage reservation

	// ProductionNeed is the same for waiting production, which alone may take
	// the files that production reads. It leaves out the writes already held there.
	ProductionNeed   map[string]map[string]uint64 `json:",omitempty"`
	Tools            []string                     `json:",omitempty"` // every needs.tools name of live jobs; each check-in asks the worker about them
	PublicModelsOnly map[string]bool              `json:",omitempty"` // newly eligible prefetch, no prior authority for gated downloads
	Prefetch         map[string]string            `json:",omitempty"` // worker -> waiting job whose inputs stage there while it waits (#3378)
	Yields           map[string]string            `json:",omitempty"` // worker -> build to stop for a job that lacks only its disk, or "" while one is stopping. No other build begins there

	PrewarmTargets map[string]ExecutionTarget        `json:",omitempty"` // approval-gated job -> selected build lane
	Builds         map[string][]*Build               `json:",omitempty"` // worker -> the environments it should have ready, by the rank of their first jobs
	Environments   map[string]EnvironmentPreparation // selected placement's recipe state per waiting job

	// Standby is where each running job with a copy would go on if its
	// machine were lost: job -> machine. Nothing is kept free for it.
	Standby map[string]string `json:",omitempty"`

	// Paused is a wanted state, not an event: attempt -> the job it makes
	// room for, "" for pressure. An attempt left out runs.
	Paused map[AttemptRef]string `json:"-"`
	// Failed is a crash of the planner. The queue sets it on the last plan
	// that worked, with nothing in it left to do, and keeps going.
	Failed *PlanFailure `json:",omitempty"`
}

type PlanFailure struct {
	Since time.Time
	Text  string
}

// Build is one environment a machine should prepare, and what the jobs
// waiting for it need. A check-in reads this instead of the jobs, so its cost
// does not grow with their number.
type Build struct {
	LostBuilders []LostBuilder `json:"-"` // recheck before offering this fallback

	Recipe *EnvironmentRecipe
	Jobs   []string   `json:",omitempty"` // in rank order
	Form   *FormBuild `json:",omitempty"` // it is rebuilt for this form, and its failure is charged to no job

	Lead       string   // highest-ranked waiting job; openings ranked ahead of it constrain the builder
	Replaces   string   `json:",omitempty"` // lower-priority build this one needs the room of
	Logs       bool     `json:",omitempty"` // a waiting job keeps logs
	Scratch    uint64   `json:",omitempty"` // the largest scratch a waiting job adds to the build
	DiskWeight int      `json:",omitempty"` // the lead job's Share
	Stage      *JobView `json:",omitempty"` // the lead's setup demand, rechecked against volume commitments
}

// LostBuilder identifies a build the planner discounted because its machine was lost.
type LostBuilder struct {
	Machine, Key string
}

// NeedsDarwinJobSlot identifies native plain payloads dispatched through the
// worker's locked macOS accounts.
func (m *MachineView) NeedsDarwinJobSlot(v *Variant, lane ExecutionLane, extension string) bool {
	return m.Inventory.DarwinJobSlots > 0 && lane.From == "" && extension == "" &&
		(v.Isolation == "" || v.Isolation == "unsandboxed")
}

// StillBuilding says whether m has key under way and is blocked only until its
// next report. The build goes on meanwhile, so none should begin elsewhere. A
// block that waits for a person, such as an owner's, has no such end.
func (m *MachineView) StillBuilding(key string, block *Reason) bool {
	return block != nil && block.By != nil && !m.Silent && m.Environments[key].State == EnvironmentBuilding
}

// Build finds what p wants of key on machine, if anything.
func (p *Plan) Build(machine, key string) *Build {
	for _, b := range p.Builds[machine] {
		if b.Recipe.Key == key {
			return b
		}
	}
	return nil
}

// AddBuild makes j wait on machine for r. The first job to ask for r leads it
// and brings the only fields a check-in needs to recheck its setup there.
func (p *Plan) AddBuild(m *MachineView, r *EnvironmentRecipe, j *JobView, v *Variant) *Build {
	b := p.Build(m.ID, r.Key)
	if b == nil {
		stage := *j
		if m.Inventory.SupportsTargetedStaging() {
			stage.Variants = slices.Clone(j.Variants)
			for i, v := range stage.Variants {
				stage.Variants[i] = v.ForPrewarmStage(m.Inventory)
			}
		}
		b = &Build{Recipe: r, Lead: j.ID, DiskWeight: Share(j.Class, j.Priority), Stage: &stage}
		if j.Spare {
			b.DiskWeight = 1
		}
		if p.Builds == nil {
			p.Builds = map[string][]*Build{}
		}
		p.Builds[m.ID] = append(p.Builds[m.ID], b)
	}
	b.Jobs = append(b.Jobs, j.ID)
	b.Logs, b.Scratch = b.Logs || j.Logs, max(b.Scratch, v.MinScratch)
	if j.ParityKinds != nil {
		if p.PrewarmTargets == nil {
			p.PrewarmTargets = map[string]ExecutionTarget{}
		}
		p.PrewarmTargets[j.ID] = v.Target.On(m.Inventory.KindFor(v.Target))
	}
	return b
}

// SizedFrom records which sizes in a's grant were guesses.
func (a *RunningAttempt) SizedFrom(sources map[string]MemorySource) {
	a.Guessed, a.Stated = false, nil
	for pool := range a.Expected {
		if sources[pool] == MemoryGuess {
			a.Guessed = true
		} else {
			a.Stated = append(a.Stated, pool)
		}
	}
	slices.Sort(a.Stated)
}

// MemorySource names the evidence or rule that set a grant's pool charge.
type MemorySource string

const (
	MemoryDeclared  MemorySource = "declared"
	MemoryLearned   MemorySource = "learned"
	MemorySibling   MemorySource = "sibling"
	MemoryDoubled   MemorySource = "doubled"
	MemoryMedian    MemorySource = "platform_median"
	MemoryCapacity  MemorySource = "capacity"
	MemoryWhole     MemorySource = "whole_device"
	MemoryMinimum   MemorySource = "minimum"
	MemoryHardLimit MemorySource = "hard_limit"
	MemoryRAMProbe  MemorySource = "ram_probe"
	MemoryGuess     MemorySource = "guess" // tried to learn its size: never a reason to stop it
)

// Sized is what a running attempt that began as a guess counts for.
type Sized struct {
	Ref  AttemptRef        `json:"ref"`
	Need map[string]uint64 `json:"need"`
}

type Start struct {
	HostChoice    string    `json:"host_choice,omitempty"`
	ForecastStart time.Time `json:"-"`          // passed directly to the grant writer
	AfterOpenings []string  `json:",omitempty"` // preceding protected heads on this machine
	BuildRoom     int64     `json:",omitempty"` // RAM left for build claims already at their turn
	AfterPrewarm  string    `json:",omitempty"` // recipe selected before this start on the same machine
	Job           string
	Machine       string
	Variant       int
	Devices       []string
	Whole         bool   // holds its devices whole (SharesDevice)
	Backfill      bool   // admitted as movable backfill behind a fence
	LetInBy       string `json:",omitempty"` // the waiting job it fits beside for good
	Cores         float64
	Expected      map[string]uint64 // pool -> E reserved
	MemorySources map[string]MemorySource
	WholePeaks    map[string]uint64 `json:",omitempty"` // required free bytes, distinct from the whole card reservation
	Guesses       []Sized           `json:",omitempty"` // the guesses running there whose size is known by now
	Prepare       bool              // the route needs setup first (staging, build, check)
	Why           string            // short: "T 41m vs 1h3m elsewhere", "tie: least scarce"
}

// StopCause names why a running attempt is stopped. All go through the
// one move path (design-proposal.md, "Moving work").
type StopCause string

const (
	StopPreempt  StopCause = "preempt"      // higher tier needs the room
	StopRank     StopCause = "rank"         // higher priority in the same class band
	StopYield    StopCause = "scarce_yield" // portable work leaves a scarce host
	StopMemory   StopCause = "memory"       // memory v2 R4
	StopOwner    StopCause = "owner"        // owner return / pressure (worker freezes first)
	StopLeave    StopCause = "leave"
	StopOff      StopCause = "maintenance"
	StopUpgrade  StopCause = "upgrade"
	StopCancel   StopCause = "cancel"
	StopSplit    StopCause = "split" // network-split duplicate (keep the newest save)
	StopPipeline StopCause = "resident_retire"
	StopSidecar  StopCause = "sidecar_failed"
	StopPause    StopCause = "pause" // myce pause --yield
	StopForm     StopCause = "form"  // its rebuilt form may give a different answer: it runs as written
	StopMove     StopCause = "move"  // it finishes sooner elsewhere, even after the cost of moving
)

type Stop struct {
	Ref   AttemptRef
	Cause StopCause
	Save  bool          // ask a saving job to save and exit
	Grace time.Duration // time allowed to exit after the worker signals the stop
	For   string        // job ID the room is for, if any

	Replacement bool `json:"-"` // this stop makes room around an overdue release

	To string `json:",omitempty"` // where it should carry on; its own machine means give the memory back and continue here later
}

// Fence keeps room on one machine for a named head until its start.
type Fence struct {
	Machine string
	Pool    string // "ram", a device ID, or "cpu"
	Bytes   uint64
	Cores   float64
	Head    string
	Until   time.Time
}

// IdleSlot is a slot (card or CPU pool) with room while a ready job that
// could use it doesn't start there. Legitimate only under another owner's
// reason, or a Mycelium reason still inside its By.
type IdleSlot struct {
	Machine     string
	Slot        string // device ID or "cpu"
	Job         string // the waiting job that could use it
	Code        string // the blocking reason code
	Legitimate  bool
	Opportunity bool // the author could add a route by adapting the job
}

// Planner is the pure placement function (package pour).
type Planner interface {
	Plan(s Snapshot) Plan
}

// Deliverer is a planner that also rechecks its own grants.
type Deliverer interface {
	Delivery(now time.Time, policy Policy, m MachineView, jobs []JobView) Delivery
}

// Delivery tests planned starts and builds, in grant order, against the
// check-in that would deliver them, and charges those that still fit.
type Delivery interface {
	IncludePeer(MachineView)
	ReservePeer(Start)
	Check(Start) (lacks string, disk bool)
	ResendFits(expected map[string]uint64, whole bool, devices []string) bool
	CanStage(j JobView, recipe string) bool
	AdmitPreparation(openings []string, recipe string, disk uint64, replaces string) bool
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// WantCold asks for the smallest physical target that lets one start fit.
// The worker can evict its idle files once the store covers the remaining gap.
// Neither another volume nor a storage quota can be helped by a cold copy.
func (p *Plan) WantCold(job, volume string, sample Sample, production bool, need func(string) uint64) {
	if sample.DiskStale || volume == "" {
		return
	}
	var target uint64
	for _, v := range sample.Disk {
		if v.WritesUnpaired {
			return
		}
		n := need(v.ID)
		if n <= v.RoomBytes {
			continue
		}
		if v.Idle == nil {
			return
		}
		reach := v.Reach(production)
		if n <= reach {
			continue
		}
		if v.ID != volume || n > v.LentBytes {
			return
		}
		if v.QuotaRoom != nil {
			limit := v.QuotaRoom.ForOthers
			if production {
				limit = v.QuotaRoom.ForProduction
			}
			if n > limit {
				return
			}
		}
		target = AddBytes(AddBytes(v.FreeBytes, v.OverBytes), n-reach)
		if target > v.TotalBytes {
			return
		}
	}
	if target > 0 && (p.ColdFree == 0 || target < p.ColdFree) {
		p.ColdJob, p.ColdFree = job, target
	}
}

// WantDisk asks a worker to make room on a volume for waiting work. A request
// that nothing there can meet now never hides one that can be met. When none
// can, the smallest keeps the worker's count of its idle files current.
func (p *Plan) WantDisk(machine string, v DiskVolume, need uint64, production bool) {
	p.DiskNeed[machine] = max(p.DiskNeed[machine], need)
	to, reach := &p.VolumeNeed, v.Reach(production)
	if production {
		to = &p.ProductionNeed
		for _, write := range v.Writes {
			need -= min(need, write.Remaining)
			reach -= min(reach, write.Remaining)
		}
	}
	if *to == nil {
		*to = map[string]map[string]uint64{}
	}
	if (*to)[machine] == nil {
		(*to)[machine] = map[string]uint64{}
	}
	asked := (*to)[machine]
	if last, ok := asked[v.ID]; ok {
		if need > reach || last > reach {
			need = min(need, last)
		} else {
			need = max(need, last)
		}
	}
	asked[v.ID] = need
}

// Short says why work that adds bytes can't start on v even once every
// idle file there is gone, or "" when it can.
func (v DiskVolume) Short(bytes uint64, production bool) string {
	reach := v.Reach(production)
	if bytes <= reach {
		return ""
	}
	return fmt.Sprintf("%s. This machine can free only %s for jobs now", v.WriteSpace(bytes), DiskSize(reach))
}

// DiskSize formats a human-facing disk measurement. The wire format uses bytes.
func DiskSize(bytes uint64) string {
	const mib, gib = 1 << 20, 1 << 30
	switch {
	case bytes >= gib:
		return fmt.Sprintf("%.1f GiB", float64(bytes)/gib)
	case bytes > 0 && bytes < mib:
		return "<1 MiB"
	default:
		return fmt.Sprintf("%.0f MiB", float64(bytes)/mib)
	}
}

// WriteSpace describes a requested write against the worker's disk reading.
// Older workers report free bytes without a measured reserve.
func (v DiskVolume) WriteSpace(requested uint64) string {
	text := fmt.Sprintf("disk write needs %s, with %s free", DiskSize(requested), DiskSize(v.FreeBytes))
	if v.ReserveBytes != 0 {
		text += fmt.Sprintf(" and %s held back for the system", DiskSize(v.ReserveBytes))
	}
	var held uint64
	for _, write := range v.Writes {
		held = AddBytes(held, write.Remaining)
	}
	if held != 0 {
		text += fmt.Sprintf(" and %s held for pending writes", DiskSize(held))
	}
	return text
}
