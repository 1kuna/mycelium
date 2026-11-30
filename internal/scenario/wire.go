package scenario

import (
	"encoding/json"
	"time"
)

// The fixture uses just the documented wire fields it sends or observes.
type Spec struct {
	Name            string            `json:"name"`
	Project         string            `json:"project"`
	SubmissionKey   string            `json:"submission_key,omitempty"`
	Class           string            `json:"class,omitempty"`
	AuthoringOrigin string            `json:"authoring_origin,omitempty"`
	ProfileMemory   string            `json:"profile_memory,omitempty"`
	RequireTarget   bool              `json:"require_target,omitempty"`
	GiveUpAt        *time.Time        `json:"give_up_at,omitempty"`
	Targets         []ExecutionTarget `json:"targets,omitempty"`
	Files           FileManifest      `json:"files,omitempty"`
	Outputs         map[string]string `json:"outputs,omitempty"`
	Advanced        *Advanced         `json:"advanced,omitempty"`
	FanOut          *FanOut           `json:"fan_out,omitempty"`
	After           *PieceDependency  `json:"after,omitempty"`
	Run             struct {
		Command []string          `json:"command"`
		Env     map[string]string `json:"env,omitempty"`
	} `json:"run"`
	Needs struct {
		MemoryGB          float64 `json:"memory_gb,omitempty"`
		MinHostMemoryGB   float64 `json:"min_host_memory_gb,omitempty"`
		MinDeviceMemoryGB float64 `json:"min_device_memory_gb,omitempty"`
		Platform          struct {
			Any bool `json:"any,omitempty"`
		} `json:"platform"`
	} `json:"needs"`
}

type ExecutionTarget struct {
	OS       string `json:"os,omitempty"`
	Arch     string `json:"arch,omitempty"`
	Platform string `json:"platform,omitempty"`
}
type Advanced struct {
	Resumable        bool   `json:"resumable,omitempty"`
	CheckpointPolicy string `json:"checkpoint,omitempty"`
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
	ID            string           `json:"id"`
	State         string           `json:"state"`
	Machine       string           `json:"machine"`
	Session       string           `json:"session"`
	Attempt       int              `json:"attempt"`
	Pause         *json.RawMessage `json:"pause"`
	PauseRevision uint64           `json:"pause_revision"`
	StartedAt     *time.Time       `json:"started_at"`
	HostAvoidance map[string][]struct {
		Cause string    `json:"cause"`
		Until time.Time `json:"until"`
	} `json:"host_avoidance"`
	Copies []struct {
		Attempt          int    `json:"attempt"`
		Machine          string `json:"machine"`
		ReleaseConfirmed bool   `json:"release_confirmed"`
	} `json:"copies"`
	ResumeFiles  *FileCheckpoint `json:"resume_files"`
	OutputRefs   FileManifest    `json:"output_refs"`
	FilesExpired bool            `json:"files_expired"`
	Dependency   *struct {
		Execution Execution    `json:"execution"`
		Files     FileManifest `json:"files"`
	} `json:"dependency"`
	Batch *struct {
		Parent string        `json:"parent"`
		Pieces []FanOutPiece `json:"pieces"`
	} `json:"batch"`
	Hold *struct {
		Owner string `json:"owner"`
		Next  string `json:"next"`
	} `json:"hold"`
}

type Machine struct {
	ID                    string             `json:"id"`
	HostID                string             `json:"host_id"`
	Session               string             `json:"session"`
	GPU                   string             `json:"gpu"`
	MaxJobs               int                `json:"max_jobs,omitempty"`
	CPUIsolation          string             `json:"cpu_isolation,omitempty"`
	Capabilities          []string           `json:"capabilities,omitempty"`
	FreeMemoryGB          float64            `json:"free_memory_gb"`
	TotalMemoryGB         float64            `json:"total_memory_gb"`
	MemoryMeasured        bool               `json:"memory_measured,omitempty"`
	UnifiedMemory         bool               `json:"unified_memory,omitempty"`
	HostMemoryMeasured    bool               `json:"host_memory_measured"`
	MemoryEnforcement     string             `json:"memory_enforcement,omitempty"`
	HostAvailableMemoryGB float64            `json:"host_available_memory_gb"`
	FreeHostMemoryGB      float64            `json:"free_host_memory_gb"`
	CapabilityProfile     *CapabilityProfile `json:"capability_profile"`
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
	AttemptProtocol string          `json:"attempt_protocol"`
	Attempts        []AttemptReport `json:"attempts,omitempty"`
}
type Execution struct {
	ID      string `json:"id"`
	Attempt int    `json:"attempt"`
}
type AttemptReport struct {
	Execution
	Session string `json:"session"`
	Started bool   `json:"started"`
}
type Reply struct {
	Attempts []AttemptDirective `json:"attempts"`
}
type AttemptDirective struct {
	Execution
	Job          *Job             `json:"job"`
	Stop         bool             `json:"stop"`
	Kill         bool             `json:"kill"`
	UserCancel   bool             `json:"user_cancel"`
	SaveAndExit  bool             `json:"save_and_exit"`
	PriorityStop *json.RawMessage `json:"priority_stop"`
}
type HostLaunch struct {
	Kind    string `json:"kind"`
	Key     string `json:"key"`
	Attempt string `json:"attempt"`
	Machine string `json:"machine"`
	Session string `json:"session"`
}
type Result struct {
	Execution
	Machine                   string        `json:"machine"`
	Session                   string        `json:"session"`
	Success                   bool          `json:"success"`
	Error                     string        `json:"error,omitempty"`
	ExecutionCause            *RuntimeCause `json:"execution_cause,omitempty"`
	OutputRefs                FileManifest  `json:"output_refs,omitempty"`
	PoliteStop                bool          `json:"polite_stop,omitempty"`
	Interrupted               bool          `json:"interrupted,omitempty"`
	FinalCheckpointGeneration *int64        `json:"final_checkpoint_generation,omitempty"`
	MemoryPeak                *MemoryPeak   `json:"memory_peak,omitempty"`
}
type RuntimeCause struct {
	Operation string `json:"operation"`
	Class     string `json:"class"`
}
type MemoryPeak struct {
	HostGB float64 `json:"host_gb"`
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
