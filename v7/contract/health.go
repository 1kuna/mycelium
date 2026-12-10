package contract

import "time"

const CapacityWindow = 24 * time.Hour

const (
	CapacityDisk    = "storage_floor"
	CapacityMemory  = "memory"
	CapacityOwner   = "owner_busy"
	CapacityVariant = "missing_variant"
	CapacityPin     = "restrictive_pin"
)

// CapacityAction is a route that could start in isolation after this change.
// Bytes is the additional headroom that route needs.
type CapacityAction struct {
	Machine, Job, Cause, Action string
	Bytes                       uint64
}

type CapacityMiss struct {
	At      time.Time `json:"at"`
	Machine string    `json:"machine"`
	Job     string    `json:"job,omitempty"`
	Cause   string    `json:"cause"`
	Refusal string    `json:"refusal,omitempty"`
	Remedy  string    `json:"remedy,omitempty"`
	Bytes   uint64    `json:"bytes,omitempty"`
}

type HealthReport struct {
	Pipelines []PipelineStageStatus `json:"pipelines,omitempty"`
	From      time.Time             `json:"from"`
	Now       time.Time             `json:"now"`
	Machines  []MachineHealth       `json:"machines"`
	Webhooks  *WebhookFailures      `json:"webhooks,omitempty"`
}

// WebhookFailures counts obligations still owed after a failed attempt.
type WebhookFailures struct {
	SubmissionRetrying int `json:"submission_retrying"`
	CompletionRetrying int `json:"completion_retrying"`
}

type MachineHealth struct {
	ID        string          `json:"id"`
	Idle      IdleHours       `json:"idle_slot_hours"`
	Missed    map[string]int  `json:"missed_jobs"`
	Refusals  map[string]int  `json:"storage_refusals"`
	Actions   []HealthAction  `json:"actions"`
	Processes []ProcessMemory `json:"local_processes,omitempty"`

	Environments map[string]int `json:"waiting_job_environments,omitempty"`
}

type IdleHours struct {
	Defect      float64 `json:"defect"`
	Opportunity float64 `json:"opportunity"`
	Legitimate  float64 `json:"legitimate"`
}

type HealthAction struct {
	Cause    string `json:"cause"`
	Action   string `json:"action"`
	Bytes    uint64 `json:"additional_bytes,omitempty"`
	Jobs     int    `json:"jobs_eligible"`
	Requests int    `json:"historical_requests_eligible,omitempty"`
}

type ProcessMemory struct {
	Name  string `json:"name"`
	Bytes uint64 `json:"bytes"`
}

// LocalProcessSample is read on the machine that collected it. Check-ins and
// fleet status never carry the processes.
type LocalProcessSample struct {
	At        time.Time       `json:"at"`
	Processes []ProcessMemory `json:"processes"`
}

const LocalProcessSampleFile = "owner-processes.json"
