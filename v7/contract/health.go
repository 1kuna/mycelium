package contract

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	DeviceBackend    = "untested_backend"
	DeviceShortage   = "measured_shortage"
	DeviceDependency = "dependency"
	DeviceProtected  = "protected_start"
	DeviceDefect     = "scheduling_mistake"
	DeviceConstraint = "constraint"
)

// DeviceFit describes unused capacity after the plan's starts have been
// charged. Obstacles are in rank order, with one job per kind of obstacle.
type DeviceFit struct {
	Machine   string           `json:"machine"`
	Slot      string           `json:"slot"`
	Job       string           `json:"feasible_job,omitempty"`
	Obstacles []DeviceObstacle `json:"obstacles,omitempty"`
	Change    *CapacityAction  `json:"single_change,omitempty"`
}

type DeviceObstacle struct {
	Kind   string `json:"kind"`
	Job    string `json:"job"`
	Code   string `json:"code,omitempty"`
	Detail string `json:"detail,omitempty"`
}

const CapacityWindow = 24 * time.Hour

const (
	CapacityDarwinCleanup = ReasonDarwinJobCleanup
	CapacityDisk          = "storage_floor"
	CapacityMemory        = "memory"
	CapacityOwner         = "owner_busy"
	CapacityVariant       = "missing_variant"
	CapacityPin           = "restrictive_pin"
)

// Keep helper output, paths and account names out of all shared views.
func (m *MachineView) DarwinCleanupDetail() string {
	n := len(m.Sample.DarwinJobsUnavailable)
	if n == 0 {
		return ""
	}
	detail := fmt.Sprintf("plain macOS job accounts withheld for cleanup (%d of %d)", n, m.Inventory.DarwinJobSlots)
	switch m.Sample.DarwinRepair.Operation {
	case "delete":
		return detail + ": account deletion failed"
	case "repair":
		return detail + ": account repair failed"
	}
	return detail
}

func (m *MachineView) DarwinCleanupNext() string {
	if !m.Sample.DarwinRepair.Repeated {
		return ""
	}
	switch m.Sample.DarwinRepair.Operation {
	case "delete":
		return "check the worker log and review macOS privacy permissions for account deletion"
	case "repair":
		return "check the worker log for recurring account repair errors"
	}
	return ""
}

// CapacityAction is a route that could start in isolation after this change.
// Bytes is the additional headroom that route needs.
type CapacityAction struct {
	Machine, Job, Cause, Action string
	Project                     string
	Bytes                       uint64
	Slots                       []string // CPU pool or devices that can take the job after the action
}

func (a CapacityAction) Description() string {
	switch a.Cause {
	case CapacityDisk:
		return fmt.Sprintf("Recover up to %s of headroom on the worker volumes with the least space", CapacityGiB(a.Bytes))
	case CapacityMemory:
		action := a.Action
		if a.Bytes > 0 {
			free := fmt.Sprintf("Free at least %s of RAM while keeping the reserve", CapacityGiB(a.Bytes))
			if action == "" {
				return free
			}
			return free + " and " + action
		}
		return "Clear OS memory pressure"
	default:
		return a.Action
	}
}

func CapacityGiB(bytes uint64) string {
	return fmt.Sprintf("%.2f GiB", math.Ceil(float64(bytes)*100/(1<<30))/100)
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

// OpportunityHours unions observed project opportunities on each physical
// slot. An empty project counts a shared slot once across the whole fleet.
// A gap between observations contributes no time.
func (v *View) OpportunityHours(project string, from time.Time) map[string]float64 {
	type slot struct{ machine, id string }
	type span struct{ start, end time.Time }
	spans := map[slot][]span{}
	for _, evidence := range [][]CapacityMiss{v.CapacityHistory, v.CapacitySpells} {
		for _, e := range evidence {
			if (project != "" && e.Project != project) || e.Slot == "" || e.Since.IsZero() {
				continue
			}
			start, end := e.Since, e.At
			if start.Before(from) {
				start = from
			}
			if end.After(v.At) {
				end = v.At
			}
			if end.After(start) {
				key := slot{e.Machine, e.Slot}
				spans[key] = append(spans[key], span{start, end})
			}
		}
	}
	hours := map[string]float64{}
	for key, intervals := range spans {
		slices.SortFunc(intervals, func(a, b span) int { return a.start.Compare(b.start) })
		var through time.Time
		for _, interval := range intervals {
			start := interval.start
			if through.After(start) {
				start = through
			}
			if interval.end.After(start) {
				hours[key.machine] += interval.end.Sub(start).Hours()
				through = interval.end
			}
		}
	}
	return hours
}

type HealthReport struct {
	Pipelines       []PipelineStageStatus  `json:"pipelines,omitempty"`
	OldestReady     *ReadyWait             `json:"oldest_ready,omitempty"`
	Openings        []OpeningProgress      `json:"openings,omitempty"`
	Waiting         []WaitState            `json:"waiting,omitempty"`
	From            time.Time              `json:"from"`
	Now             time.Time              `json:"now"`
	Project         string                 `json:"project,omitempty"`
	Machines        []MachineHealth        `json:"machines"`
	IdleHoursScope  string                 `json:"idle_slot_hours_scope,omitempty"`
	Webhooks        *WebhookFailures       `json:"webhooks,omitempty"`
	RecordRetention *RecordRetentionHealth `json:"record_retention,omitempty"`
	QueueBackup     *QueueBackupHealth     `json:"queue_backup,omitempty"`
	FileCopies      *FileCopiesHealth      `json:"file_copies,omitempty"`
}

// RecordRetentionHealth describes the current or most recent retention pass.
type RecordRetentionHealth struct {
	State                string    `json:"state"`
	Cutoff               time.Time `json:"cutoff,omitzero"`
	LastPass             time.Time `json:"last_pass,omitzero"`
	JobsExamined         int       `json:"jobs_examined"`
	UnscannedJobs        int       `json:"unscanned_jobs"`
	JobsDetached         int       `json:"jobs_detached"`
	FamiliesDetached     int       `json:"families_detached"`
	FamiliesDeferred     int       `json:"families_deferred"`
	ConversionUnverified bool      `json:"conversion_unverified,omitempty"`
}

// FileCopiesHealth says how far the queue's files are from two durable
// copies, on its own disk and the NAS. Counts is absent until the first
// comparison of both finishes.
type FileCopiesHealth struct {
	State      string          `json:"state"` // starting, copying, indexing, checking, ready, waiting or paused
	Reason     string          `json:"reason,omitempty"`
	LastCopied time.Time       `json:"last_copied,omitzero"`
	Counts     *FileCopyCounts `json:"counts,omitempty"`
}

type FileCopyCounts struct {
	Files              int   `json:"files"`
	OneCopy            int   `json:"one_copy"`
	QueueDiskOnly      int   `json:"queue_disk_only"`
	QueueDiskOnlyBytes int64 `json:"queue_disk_only_bytes"`
	NASOnly            int   `json:"nas_only"` // the queue's disk needed the room
	WorkerOnly         int   `json:"worker_only,omitempty"`
	Unchecked          int   `json:"unchecked,omitempty"`  // found on the NAS and not read back yet
	NoCopy             int   `json:"no_copy,omitempty"`    // indexed, and found nowhere
	Unreadable         int   `json:"unreadable,omitempty"` // the queue's disk could not read its copy
	Unindexed          int   `json:"unindexed,omitempty"`  // on the NAS without an index row, to be given one
}

type QueueBackupHealth struct {
	State        string    `json:"state"`
	SnapshotAt   time.Time `json:"snapshot_at,omitzero"`
	Sequence     uint64    `json:"sequence,omitempty"`
	BytesWritten int64     `json:"bytes_written,omitempty"`
	Reason       string    `json:"reason,omitempty"`
}

type ReadyWait struct {
	ID    string    `json:"id"`
	Since time.Time `json:"since"`
}

// A finished command can still hold resources through cleanup.
type OpeningProgress struct {
	ID           string     `json:"id"`
	Since        time.Time  `json:"since"`
	Generation   uint64     `json:"generation"`
	Holders      int        `json:"holders"`
	StillCharged int        `json:"still_charged"`
	LastFinish   *time.Time `json:"last_finish,omitempty"`
}

// The indexes are persisted event phases. HTTP failures use the status itself.
var deliveryFailures = [...]string{
	1: "receiver_not_registered",
	2: "receiver_unreachable",
	3: "webhook_payload_invalid",
	4: "receiver_destination_denied",
}

func DeliveryFailure(phase uint64) string {
	if phase < uint64(len(deliveryFailures)) {
		return deliveryFailures[phase]
	}
	if phase >= 100 && phase <= 999 {
		return "receiver_http_" + strconv.FormatUint(phase, 10)
	}
	return ""
}

func DeliveryPhase(code string) uint64 {
	for phase, name := range deliveryFailures {
		if name == code {
			return uint64(phase)
		}
	}
	status, err := strconv.ParseUint(strings.TrimPrefix(code, "receiver_http_"), 10, 64)
	if err != nil || status < 100 || status > 999 {
		return 0
	}
	return status
}

// WebhookRetries groups outstanding deliveries by their last public failure code.
// Older receipts can contain arbitrary text. Never forward it to health clients.
type WebhookRetries map[string]int

func (r *WebhookRetries) Add(code string, count int) {
	if code == "" || DeliveryFailure(DeliveryPhase(code)) != code {
		code = "unknown"
	}
	if *r == nil {
		*r = make(WebhookRetries)
	}
	(*r)[code] += count
}

func (r WebhookRetries) Total() int {
	total := 0
	for _, count := range r {
		total += count
	}
	return total
}

// WebhookFailures counts obligations still owed after a failed attempt.
type WebhookFailures struct {
	SubmissionRetrying int            `json:"submission_retrying"`
	CompletionRetrying int            `json:"completion_retrying"`
	SubmissionCauses   WebhookRetries `json:"submission_causes,omitempty"`
	CompletionCauses   WebhookRetries `json:"completion_causes,omitempty"`
}

type MachineHealth struct {
	ID             string              `json:"id"`
	Idle           IdleHours           `json:"idle_slot_hours"`
	IdleObserved   []IdleObservation   `json:"idle_opportunities_observed,omitempty"`
	Missed         map[string]int      `json:"missed_jobs"`
	Refusals       map[string]int      `json:"storage_refusals"`
	LaunchRefusals map[string]int      `json:"launch_refusals,omitempty"`
	Actions        []HealthAction      `json:"actions"`
	Devices        []DeviceFit         `json:"idle_devices,omitempty"`
	Processes      []ProcessMemory     `json:"local_processes,omitempty"`
	BlockedJobs    map[string][]string `json:"blocked_jobs,omitempty"` // for project health, by cause

	Environments map[string]int `json:"waiting_job_environments,omitempty"`
}

const IdleHoursCurrentPlan = "current_plan"

type IdleHours struct {
	Defect      float64 `json:"defect"`
	Opportunity float64 `json:"opportunity"`
	Legitimate  float64 `json:"legitimate"`
}

// IdleObservation identifies a slot on which the planner recorded room for
// a job with a variant or placement gap. The two observations can be the
// same instant. Coverage between observations is unknown.
type IdleObservation struct {
	Slot  string    `json:"slot"`
	First time.Time `json:"first_observed"`
	Last  time.Time `json:"last_observed"`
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
