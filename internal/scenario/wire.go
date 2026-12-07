package scenario

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

// The fixture uses just the documented wire fields it sends or observes.
type resumeContract struct {
	CheckpointFormat string         `json:"checkpoint_format"`
	ResultContract   string         `json:"result_contract"`
	Targets          []resumeTarget `json:"targets"`
}

type resumeTarget struct {
	Target      ExecutionTarget `json:"target"`
	Environment string          `json:"environment"`
	ResultCheck string          `json:"result_check"`
}

type Sidecar struct {
	Name     string   `json:"name"`
	Command  []string `json:"command"`
	MemoryGB float64  `json:"memory_gb"`
}

type Spec struct {
	ResumeCompatibility *resumeContract   `json:"resume_compatibility,omitempty"`
	RequirementReasons  map[string]string `json:"requirement_reasons,omitempty"`

	Name            string                   `json:"name"`
	Project         string                   `json:"project"`
	Extension       string                   `json:"extension,omitempty"`
	SubmissionKey   string                   `json:"submission_key,omitempty"`
	Class           string                   `json:"class,omitempty"`
	AuthoringOrigin string                   `json:"authoring_origin,omitempty"`
	ProfileMemory   string                   `json:"profile_memory,omitempty"`
	RequireTarget   bool                     `json:"require_target,omitempty"`
	ExclusiveDevice bool                     `json:"exclusive_device,omitempty"`
	AllowedMachines []string                 `json:"allowed_machines,omitempty"`
	GiveUpAt        *time.Time               `json:"give_up_at,omitempty"`
	Targets         []ExecutionTarget        `json:"targets,omitempty"`
	Files           FileManifest             `json:"files,omitempty"`
	Outputs         map[string]string        `json:"outputs,omitempty"`
	Advanced        *Advanced                `json:"advanced,omitempty"`
	SizeHint        *SizeHint                `json:"size_hint,omitempty"`
	Environment     *Environment             `json:"environment,omitempty"`
	ModelSnapshots  map[string]ModelSnapshot `json:"model_snapshots,omitempty"`
	SharedInputs    map[string]SharedInput   `json:"shared_inputs,omitempty"`
	FanOut          *FanOut                  `json:"fan_out,omitempty"`
	After           *PieceDependency         `json:"after,omitempty"`
	Run             struct {
		Command  []string          `json:"command"`
		Env      map[string]string `json:"env,omitempty"`
		Sidecars []Sidecar         `json:"sidecars,omitempty"`
	} `json:"run"`
	Needs struct {
		MemoryGB          float64 `json:"memory_gb,omitempty"`
		CPUCores          int     `json:"cpu_cores,omitempty"`
		HostMemoryGB      float64 `json:"host_memory_gb,omitempty"`
		MinHostMemoryGB   float64 `json:"min_host_memory_gb,omitempty"`
		MinDeviceMemoryGB float64 `json:"min_device_memory_gb,omitempty"`
		Platform          struct {
			Any      bool     `json:"any,omitempty"`
			Required []string `json:"required,omitempty"`
		} `json:"platform"`
	} `json:"needs"`
}

// SharedInput is a read-only input a worker caches across jobs; here a
// stored hash uploaded to the queue.
type SharedInput struct {
	SHA256    string `json:"sha256,omitempty"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
}

// cacheKey is the key a worker lists in cached_shared_inputs once it holds
// the input: a hash of its content identity, never of where it came from.
func (s SharedInput) cacheKey() string {
	b, _ := json.Marshal(struct {
		Ref      FileRef
		Archive  string
		Tree     bool
		Manifest FileManifest
	}{Ref: FileRef{SHA256: s.SHA256, SizeBytes: s.SizeBytes}})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

type SizeHint struct {
	HostMemoryGB float64 `json:"host_memory_gb,omitempty"`
	MemoryGB     float64 `json:"memory_gb,omitempty"`
}

type DiskNeeds struct {
	MinScratchBytes uint64 `json:"min_scratch_bytes,omitempty"`
}

type Environment struct {
	Backend  string            `json:"backend"`
	LockFile string            `json:"lock_file"`
	Python   string            `json:"python"`
	Files    map[string][]byte `json:"files"`
}

type ModelSnapshot struct {
	Repo     string `json:"repo"`
	Revision string `json:"revision"`
}

type ExecutionTarget struct {
	OS       string `json:"os,omitempty"`
	Arch     string `json:"arch,omitempty"`
	Platform string `json:"platform,omitempty"`
}

type Advanced struct {
	Pin              *Pin       `json:"pin,omitempty"`
	Exclusive        string     `json:"exclusive,omitempty"`
	AllowCPUFallback bool       `json:"allow_cpu_fallback,omitempty"`
	Isolation        string     `json:"isolation,omitempty"`
	ExclusiveDevice  bool       `json:"exclusive_device,omitempty"`
	Disk             *DiskNeeds `json:"disk,omitempty"`
	Resumable        bool       `json:"resumable,omitempty"`
	CheckpointPolicy string     `json:"checkpoint,omitempty"`
}

// Pin is the one reasoned way to require a host, device or target.
type Pin struct {
	Host   string `json:"host,omitempty"`
	Device string `json:"device,omitempty"`
	Target string `json:"target,omitempty"`
	Reason string `json:"reason"`
}

type FanOut struct {
	Pieces []FanOutPiece `json:"pieces"`
}
type FanOutPiece struct {
	Key string `json:"key"`
}
type PieceDependency struct {
	Job     string            `json:"job"`
	Outputs map[string]string `json:"outputs"`
}
type Job struct {
	ID                    string           `json:"id"`
	Memory                json.RawMessage  `json:"memory,omitempty"`
	State                 string           `json:"state"`
	Machine               string           `json:"machine"`
	AllocatedDevices      []string         `json:"allocated_devices"`
	Session               string           `json:"session"`
	Attempt               int              `json:"attempt"`
	Losses                int              `json:"losses"`
	InfrastructureRetries int              `json:"infrastructure_retries"`
	PreemptionCount       int              `json:"preemption_count"`
	ReleaseConfirmed      bool             `json:"release_confirmed"`
	Reason                string           `json:"reason"`
	DiagnosticCode        string           `json:"diagnostic_code"`
	Pause                 *json.RawMessage `json:"pause"`
	PauseRevision         uint64           `json:"pause_revision"`
	StartedAt             *time.Time       `json:"started_at"`
	HostAvoidance         map[string][]struct {
		Cause string    `json:"cause"`
		Until time.Time `json:"until"`
	} `json:"host_avoidance"`
	Copies []struct {
		Attempt          int    `json:"attempt"`
		Machine          string `json:"machine"`
		ReleaseConfirmed bool   `json:"release_confirmed"`
	} `json:"copies"`
	Spec struct {
		Files FileManifest `json:"files"`
	} `json:"spec"`
	ResumeFiles  *FileCheckpoint `json:"resume_files"`
	OutputRefs   FileManifest    `json:"output_refs"`
	FilesExpired bool            `json:"files_expired"`
	Dependency   *struct {
		Execution Execution    `json:"execution"`
		Files     FileManifest `json:"files"`
	} `json:"dependency"`
	FanOut *struct {
		Children []string `json:"children"`
	} `json:"fan_out"`
	Batch *struct {
		Parent string        `json:"parent"`
		Pieces []FanOutPiece `json:"pieces"`
	} `json:"batch"`
	Hold *struct {
		Kind   string `json:"kind"`
		Owner  string `json:"owner"`
		Next   string `json:"next"`
		Detail string `json:"detail"`
	} `json:"hold"`
}

type Machine struct {
	ID                    string              `json:"id"`
	HostID                string              `json:"host_id"`
	Session               string              `json:"session"`
	GPU                   string              `json:"gpu"`
	MaxJobs               int                 `json:"max_jobs,omitempty"`
	CPUIsolation          string              `json:"cpu_isolation,omitempty"`
	Capabilities          []string            `json:"capabilities,omitempty"`
	Release               *RunningRelease     `json:"release,omitempty"`
	Environments          []string            `json:"environments,omitempty"`
	EnvironmentBuilder    bool                `json:"environment_builder,omitempty"`
	EnvironmentReports    []EnvironmentReport `json:"environment_reports,omitempty"`
	FreeMemoryGB          float64             `json:"free_memory_gb"`
	TotalMemoryGB         float64             `json:"total_memory_gb"`
	MemoryMeasured        bool                `json:"memory_measured,omitempty"`
	UnifiedMemory         bool                `json:"unified_memory,omitempty"`
	HostMemoryMeasured    bool                `json:"host_memory_measured"`
	MemoryEnforcement     string              `json:"memory_enforcement,omitempty"`
	HostAvailableMemoryGB float64             `json:"host_available_memory_gb"`
	FreeHostMemoryGB      float64             `json:"free_host_memory_gb"`
	CapabilityProfile     *CapabilityProfile  `json:"capability_profile"`
	// nil is a legacy worker; an empty list is a current worker without accelerators.
	Devices            []Device           `json:"devices"`
	HostMemoryBudgetGB float64            `json:"host_memory_budget_gb,omitempty"`
	MemoryObservation  *MemoryObservation `json:"memory_observation,omitempty"`
	MemoryShadow       *MemorySample      `json:"memory_shadow,omitempty"`
	DiskVolumes        []DiskVolume       `json:"disk_volumes,omitempty"`
	MemoryContainment  *MemoryContainment `json:"memory_containment,omitempty"`
	CachedSharedInputs []string           `json:"cached_shared_inputs,omitempty"`
}

// MemoryContainment is the worker's kernel memory containment state.
type MemoryContainment struct {
	State string `json:"state"`
}

// MemoryObservation is the worker's simultaneous physical RAM reading.
type MemoryObservation struct {
	TotalGB   float64 `json:"total_gb"`
	UsedGB    float64 `json:"used_gb"`
	ReserveGB float64 `json:"reserve_gb,omitempty"`
}

// MemorySample is the worker's sampled memory pools and their attempts, sent
// with the memory-stop headers on check-in.
type MemorySample struct {
	Pools           []MemoryPool  `json:"pools"`
	ReactionSeconds float64       `json:"reaction_seconds"`
	Age             time.Duration `json:"-"` // Sample age when sent.
}

type MemoryPool struct {
	Name            string          `json:"pool"`
	CapacityGB      float64         `json:"capacity_gb"`
	KeepGB          float64         `json:"keep_gb"`
	FreeGB          *float64        `json:"free_gb,omitempty"`
	FootprintGB     float64         `json:"footprint_gb"`
	HeldGB          float64         `json:"held_gb"`
	CommitmentGB    float64         `json:"commitment_gb"`
	SlackGB         *float64        `json:"slack_gb,omitempty"`
	ForecastFreeGB  *float64        `json:"forecast_free_gb,omitempty"`
	OwnersGB        float64         `json:"owners_gb"`
	OwnersForecast  float64         `json:"owners_forecast_gb,omitempty"`
	PressureWarning bool            `json:"pressure_warning,omitempty"`
	Attempts        []MemoryAttempt `json:"attempts,omitempty"`
}

type MemoryAttempt struct {
	ID           string   `json:"id"`
	Attempt      int      `json:"attempt"`
	ExpectedGB   float64  `json:"expected_gb"`
	FootprintGB  *float64 `json:"footprint_gb,omitempty"`
	HighWaterGB  float64  `json:"high_water_gb"`
	HoldGB       *float64 `json:"hold_gb,omitempty"`
	CommitmentGB *float64 `json:"commitment_gb,omitempty"`
}

type DiskVolume struct {
	ID                string    `json:"id"`
	Roots             []string  `json:"roots,omitempty"`
	TotalBytes        uint64    `json:"total_bytes"`
	FreeBytes         uint64    `json:"free_bytes"`
	PayloadFloorBytes uint64    `json:"payload_floor_bytes,omitempty"`
	SampledAt         time.Time `json:"sampled_at"`
}
type EnvironmentReport struct {
	Key         string `json:"key"`
	Attempt     string `json:"attempt"`
	State       string `json:"state"`
	FailureKind string `json:"failure_kind"`
}
type Device struct {
	ID            string  `json:"id"`
	Platform      string  `json:"platform"`
	Identity      string  `json:"identity"`
	Fingerprint   string  `json:"fingerprint"`
	Selector      string  `json:"selector"`
	MemoryMode    string  `json:"memory_mode"`
	TotalMemoryGB float64 `json:"total_memory_gb"`
	BudgetGB      float64 `json:"budget_gb"`
	FreeMemoryGB  float64 `json:"free_memory_gb"`
	ReserveGB     float64 `json:"reserve_memory_gb,omitempty"`
	Unified       bool    `json:"unified_memory,omitempty"`
	Measured      bool    `json:"memory_measured,omitempty"`
	Reason        string  `json:"reason,omitempty"` // A worker-quarantined device names its fault.
}
type RunningRelease struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
}
type CapabilityProfile struct {
	Version           int                  `json:"version"`
	OS                string               `json:"os"`
	Arch              string               `json:"arch"`
	MemoryLayout      string               `json:"memory_layout"`
	LogicalCPUs       int                  `json:"logical_cpus"`
	SystemMemoryBytes uint64               `json:"system_memory_bytes"`
	Accelerators      []AcceleratorProfile `json:"accelerators"`
}
type AcceleratorProfile struct {
	Type        string `json:"type"`
	MemoryBytes uint64 `json:"memory_bytes"`
}
type Checkin struct {
	Machine         Machine         `json:"machine"`
	Fresh           bool            `json:"fresh,omitempty"`
	PreviousSession string          `json:"previous_session,omitempty"`
	AttemptProtocol string          `json:"attempt_protocol"`
	Attempts        []AttemptReport `json:"attempts,omitempty"`
}
type Execution struct {
	ID      string `json:"id"`
	Attempt int    `json:"attempt"`
}
type AttemptReport struct {
	Execution
	Session string             `json:"session"`
	Started bool               `json:"started"`
	Memory  *CurrentHostMemory `json:"current_host_memory,omitempty"`
}

// CurrentHostMemory is one attempt's sampled footprint.
type CurrentHostMemory struct {
	SampleID         int64    `json:"sample_id,omitempty"`
	FootprintGB      *float64 `json:"footprint_gb,omitempty"`
	NonreclaimableGB float64  `json:"nonreclaimable_gb"`
	DeviceGB         *float64 `json:"device_gb,omitempty"`
}
type Reply struct {
	Attempts        []AttemptDirective `json:"attempts"`
	EnvironmentPlan []struct {
		Key    string     `json:"key"`
		Launch HostLaunch `json:"launch"`
	} `json:"environment_plan"`
}
type AttemptDirective struct {
	Execution
	Job          *Job             `json:"job"`
	Stop         bool             `json:"stop"`
	Kill         bool             `json:"kill"`
	UserCancel   bool             `json:"user_cancel"`
	GraceSeconds float64          `json:"grace_seconds"`
	SaveAndExit  bool             `json:"save_and_exit"`
	MoveReason   string           `json:"move_reason"`
	PriorityStop *json.RawMessage `json:"priority_stop"`
}

// MemoryStop is the documented memory evidence a memory-pool stop carries.
type MemoryStop struct {
	Cause        string `json:"cause"`
	Demand       string `json:"demand"`
	Victim       string `json:"victim"`
	MemorySample *struct {
		ExpectedGB float64 `json:"expected_gb"`
		PeakGB     float64 `json:"peak_gb"`
	} `json:"memory_sample"`
	MemoryPool *struct {
		AvailableGB  float64 `json:"available_gb"`
		ReserveGB    float64 `json:"reserve_gb"`
		GraceSeconds float64 `json:"grace_seconds"`
		Trigger      string  `json:"trigger"`
	} `json:"memory_pool"`
	DevicePool *struct {
		FreeGB    float64 `json:"free_gb"`
		OverageGB float64 `json:"overage_gb"`
		Trigger   string  `json:"trigger"`
	} `json:"device_pool"`
}
type HostLaunch struct {
	Kind    string `json:"kind"`
	Key     string `json:"key"`
	Attempt string `json:"attempt"`
	Machine string `json:"machine"`
	Session string `json:"session"`
	Demand  string `json:"demand,omitempty"`
}
type Result struct {
	Execution
	ResolvedModelSnapshots    map[string]string `json:"resolved_model_snapshots,omitempty"`
	Machine                   string            `json:"machine"`
	Session                   string            `json:"session"`
	Success                   bool              `json:"success"`
	Error                     string            `json:"error,omitempty"`
	ExecutionCause            *RuntimeCause     `json:"execution_cause,omitempty"`
	OutputRefs                FileManifest      `json:"output_refs,omitempty"`
	ReleaseOnly               bool              `json:"release_only,omitempty"`
	PoliteStop                bool              `json:"polite_stop,omitempty"`
	Interrupted               bool              `json:"interrupted,omitempty"`
	FinalCheckpointGeneration *int64            `json:"final_checkpoint_generation,omitempty"`
	MemoryPeak                *MemoryPeak       `json:"memory_peak,omitempty"`
}
type RuntimeCause struct {
	Operation string `json:"operation"`
	Class     string `json:"class"`
}
type MemoryPeak struct {
	HostGB   float64       `json:"host_gb"`
	DeviceGB float64       `json:"device_gb,omitempty"` // A previous-release worker's card peak.
	Learned  *LearnedPeaks `json:"pool_peaks,omitempty"`
}

// LearnedPeaks is a complete run's peak per pool, which later runs size from.
type LearnedPeaks struct {
	RAM  LearnedPeak `json:"ram"`
	Card LearnedPeak `json:"card"`
}

type LearnedPeak struct {
	PeakGB   float64 `json:"peak_gb"`
	Complete bool    `json:"complete"`
}

type FileRef struct {
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}
type FileManifest map[string]FileRef
type FileCheckpoint struct {
	Generation int64        `json:"generation"`
	Files      FileManifest `json:"files"`
}
type timedFileGeneration struct {
	Protocol   string `json:"protocol"`
	Checkpoint struct {
		FileCheckpoint
		SaveSeconds float64 `json:"save_seconds"`
	} `json:"myce_checkpoint"`
}
type checkpointPublication struct {
	Result
	Checkpoint FileCheckpoint `json:"checkpoint"`
}
type workerSleepNotice struct {
	Machine string           `json:"machine"`
	Session string           `json:"session"`
	Epoch   workerPowerEpoch `json:"epoch"`
}
type workerPowerEpoch struct {
	Incarnation uint64 `json:"incarnation"`
	Transition  uint64 `json:"transition"`
}
type PauseJobRequest struct {
	Reason string     `json:"reason"`
	Until  *time.Time `json:"until,omitempty"`
}
type ResumeJobRequest struct {
	IfRevision uint64 `json:"if_revision"`
}
type WaitRequest struct {
	IDs     []string          `json:"ids"`
	After   map[string]uint64 `json:"after,omitempty"`
	Seconds int               `json:"seconds,omitempty"`
}
type WaitState struct {
	ID       string `json:"id"`
	State    string `json:"state"`
	Revision uint64 `json:"revision"`
}
type WaitReply struct {
	Jobs []WaitState `json:"jobs"`
}
