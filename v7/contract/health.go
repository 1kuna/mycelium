package contract

import (
	"fmt"
	"time"
)

const CapacityWindow = 24 * time.Hour

const (
	CapacityDisk          = "storage_floor"
	CapacityMemory        = "memory"
	CapacityOwner         = "owner_busy"
	CapacityVariant       = "missing_variant"
	CapacityPin           = "restrictive_pin"
	CapacityDarwinCleanup = ReasonDarwinJobCleanup
)

const DarwinDeletionFault = "macOS job account deletion failed during rotation"

func (m *MachineView) DarwinCleanupNext() string {
	next := "Ask the operator to check the worker log for account repair errors"
	if m.Inventory.DarwinJobRetirement.Fault == DarwinDeletionFault {
		next += " and review macOS privacy permissions for account deletion"
	}
	return next
}

// A cleanup marker withholds a slot even when the helper has no storage
// fault to report. Ordinary running leases are accounted for separately.
func (m *MachineView) DarwinCleanupDetail() string {
	n := len(m.Sample.DarwinJobsUnavailable)
	fault := m.Inventory.DarwinJobRetirement.Fault
	if n == 0 {
		return fault
	}
	detail := fmt.Sprintf("plain macOS job accounts withheld for cleanup or repair (%d of %d)", n, m.Inventory.DarwinJobSlots)
	if fault != "" {
		detail += ": " + fault
	}
	return detail
}

func (m *MachineView) DarwinCleanupAction() string {
	return m.DarwinCleanupDetail() + ". " + m.DarwinCleanupNext()
}

// CapacityAction is a route that could start in isolation after this change.
// Bytes is the additional headroom that route needs.
type CapacityAction struct {
	Machine, Job, Cause, Action string
	Project                     string
	Bytes                       uint64
	Slots                       []string // available CPU pool or devices for a variant or pin change
}

// CapacityMiss records a block observation, a refusal, or a closed project
// idle spell (when Slot is set). A spell ends at At and begins at Since.
type CapacityMiss struct {
	At      time.Time `json:"at"`
	Machine string    `json:"machine"`
	Job     string    `json:"job,omitempty"`
	Project string    `json:"project,omitempty"`
	Cause   string    `json:"cause"`
	Refusal string    `json:"refusal,omitempty"`
	Remedy  string    `json:"remedy,omitempty"`
	Bytes   uint64    `json:"bytes,omitempty"`
	Slot    string    `json:"slot,omitempty"`
	Since   time.Time `json:"since,omitzero"`
}

type HealthReport struct {
	From     time.Time        `json:"from"`
	Now      time.Time        `json:"now"`
	Project  string           `json:"project,omitempty"`
	Machines []MachineHealth  `json:"machines"`
	Webhooks *WebhookFailures `json:"webhooks,omitempty"`
}

// WebhookFailures counts obligations still owed after a failed attempt.
type WebhookFailures struct {
	SubmissionRetrying int `json:"submission_retrying"`
	CompletionRetrying int `json:"completion_retrying"`
}

type MachineHealth struct {
	ID          string              `json:"id"`
	Idle        IdleHours           `json:"idle_slot_hours"`
	Missed      map[string]int      `json:"missed_jobs"`
	Refusals    map[string]int      `json:"storage_refusals"`
	Actions     []HealthAction      `json:"actions"`
	Processes   []ProcessMemory     `json:"local_processes,omitempty"`
	BlockedJobs map[string][]string `json:"blocked_jobs,omitempty"` // for project health, by cause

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
