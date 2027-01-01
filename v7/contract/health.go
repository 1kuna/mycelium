package contract

import (
	"cmp"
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
	Reason    string           `json:"reason,omitempty"` // the reason nearest to being solved among ready jobs
}

// Why an idle slot took none of the ready jobs. A slot can wait for several
// reasons at once. It is charged to the first in this order that applies to
// any job, from the ones Mycelium can solve to the ones the job must.
const (
	IdleSeemedToFit = "seemed_to_fit"
	IdleCores       = "cores"
	IdleDevice      = "device_memory_or_exclusive_use"
	IdleRequirement = "job_requirement"
	IdleOtherGPU    = "needs_another_gpu_type"
)

var idleOrder = []string{IdleSeemedToFit, ReasonReleasing, ReasonRetrying, ReasonFasterElsewhere, ReasonBehindHigher, ReasonPreparing,
	CapacityDarwinCleanup, ReasonMemoryReading, "", CapacityDisk, CapacityMemory, IdleCores, IdleDevice, ReasonProjectLimit,
	IdleRequirement, CapacityPin, CapacityVariant, IdleOtherGPU}

// NearerIdleReason keeps the reason nearest to being solved. A block with no
// place in the order ranks as the empty reason does.
func NearerIdleReason(a, b string) string {
	rank := func(r string) int {
		if i := slices.Index(idleOrder, r); i >= 0 {
			return i
		}
		return slices.Index(idleOrder, "")
	}
	if a == "" || b != "" && rank(b) < rank(a) {
		return b
	}
	return a
}

type DeviceObstacle struct {
	Kind   string `json:"kind"`
	Job    string `json:"job"`
	Code   string `json:"code,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// Capacity records are kept for CapacityWindow. Health covers the last
// HealthWindow of them unless asked for another period.
const (
	CapacityWindow = 7 * 24 * time.Hour
	HealthWindow   = 24 * time.Hour
)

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

// CapacityMiss records a block observation, a refusal, or a closed idle
// spell (when Slot is set). A spell ends at At and begins at Since. It is
// either one project's opportunity or, with no project, the whole slot's
// idle time for one cause.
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

// OpportunityHours unions a project's observed opportunities on each
// physical slot. A gap between observations contributes no time.
func (v *View) OpportunityHours(project string, from, through time.Time) map[string]float64 {
	hours := map[string]float64{}
	for k, h := range v.spellHours(from, through, func(e CapacityMiss) bool { return e.Project == project }) {
		hours[k.machine] += h
	}
	return hours
}

// IdleBy adds up each machine's idle slot hours beside ready work by reason,
// longest first.
func (v *View) IdleBy(from, through time.Time) map[string][]IdleReason {
	out := map[string][]IdleReason{}
	for k, h := range v.spellHours(from, through, func(e CapacityMiss) bool { return e.Project == "" && e.Cause != "" }) {
		out[k.machine] = append(out[k.machine], IdleReason{Slot: k.slot, Reason: k.cause, Hours: h})
	}
	for _, rows := range out {
		slices.SortFunc(rows, func(a, b IdleReason) int {
			return cmp.Or(cmp.Compare(a.Slot, b.Slot), cmp.Compare(b.Hours, a.Hours), cmp.Compare(a.Reason, b.Reason))
		})
	}
	return out
}

type spellKey struct{ machine, slot, cause string }

func (v *View) spellHours(from, through time.Time, counts func(CapacityMiss) bool) map[spellKey]float64 {
	type span struct{ start, end time.Time }
	spans := map[spellKey][]span{}
	for _, evidence := range [][]CapacityMiss{v.CapacityHistory, v.CapacitySpells} {
		for _, e := range evidence {
			if e.Slot == "" || e.Since.IsZero() || !counts(e) {
				continue
			}
			start, end := e.Since, e.At
			if start.Before(from) {
				start = from
			}
			if end.After(through) {
				end = through
			}
			if end.After(start) {
				key := spellKey{e.Machine, e.Slot, e.Cause}
				spans[key] = append(spans[key], span{start, end})
			}
		}
	}
	hours := map[spellKey]float64{}
	for key, intervals := range spans {
		slices.SortFunc(intervals, func(a, b span) int { return a.start.Compare(b.start) })
		var covered time.Time
		for _, interval := range intervals {
			start := interval.start
			if covered.After(start) {
				start = covered
			}
			if interval.end.After(start) {
				hours[key] += interval.end.Sub(start).Hours()
				covered = interval.end
			}
		}
	}
	return hours
}

// Reliability counts the jobs Mycelium itself delayed or broke, out of the
// jobs that had an attempt end in the period.
type Reliability struct {
	Ran         int            `json:"jobs_ran"`
	Affected    int            `json:"jobs_affected"`
	Interrupted int            `json:"jobs_interrupted"` // affected jobs whose command was already running
	Faults      []AttemptTally `json:"faults,omitempty"`
	// Yields are stops that gave a scarce machine to a job that needs it.
	// They follow policy, so they are not faults.
	Yields *AttemptTally `json:"scarce_yields,omitempty"`
}

// AttemptTally adds up attempts that ended for one cause. Hours run from
// grant to end.
type AttemptTally struct {
	Cause    string  `json:"cause"`
	Jobs     int     `json:"jobs"`
	Attempts int     `json:"attempts"`
	Hours    float64 `json:"hours"`
}

// HealthHistory compares consecutive 24-hour windows ending at HealthReport.Through.
// A missing day is outside record retention.
type HealthHistory struct {
	Latest   *HealthDay `json:"latest"`
	Previous *HealthDay `json:"previous"`
}

// ShortJobSeconds is the maximum total recorded command time for the wait sample.
const ShortJobSeconds = 60

type HealthDay struct {
	Finished      int      `json:"finished"`
	FirstTry      int      `json:"succeeded_first_try"`
	Interrupted   int      `json:"interrupted_or_delayed_by_mycelium"`
	CommandFailed int      `json:"command_failed"`
	Unknown       int      `json:"unknown"`
	CPUHours      float64  `json:"metered_cpu_hours"`
	OneOSHours    float64  `json:"cpu_hours_one_os"`
	OneHostHours  float64  `json:"cpu_hours_one_computer"`
	ShortJobs     int      `json:"short_jobs"`
	MissingTiming int      `json:"started_jobs_missing_timing"`
	MedianSeconds *float64 `json:"median_wait_seconds"`
	P90Seconds    *float64 `json:"p90_wait_seconds"`
}

type HealthReport struct {
	LastTwoDays     *HealthHistory         `json:"last_two_days,omitempty"`
	AlertFailure    *AlertFailure          `json:"machine_alert_failure,omitempty"`
	HookRetrying    bool                   `json:"health_hook_retrying,omitempty"`
	Pipelines       []PipelineStageStatus  `json:"pipelines,omitempty"`
	OldestReady     *ReadyWait             `json:"oldest_ready,omitempty"`
	Openings        []OpeningProgress      `json:"openings,omitempty"`
	Waiting         []WaitState            `json:"waiting,omitempty"`
	From            time.Time              `json:"from"` // From and Through bound the recorded evidence
	Through         time.Time              `json:"through"`
	Now             time.Time              `json:"now"`
	Project         string                 `json:"project,omitempty"`
	Machines        []MachineHealth        `json:"machines"`
	Webhooks        *WebhookFailures       `json:"webhooks,omitempty"`
	RecordRetention *RecordRetentionHealth `json:"record_retention,omitempty"`
	QueueBackup     *QueueBackupHealth     `json:"queue_backup,omitempty"`
	FileCopies      *FileCopiesHealth      `json:"file_copies,omitempty"`
	Holders         []QueueHolder          `json:"queue_holders,omitempty"` // the machines that hold the queue
	Reliability     *Reliability           `json:"reliability,omitempty"`   // absent from project health
}

// RecordRetentionHealth describes the current or most recent retention pass.
type RecordRetentionHealth struct {
	State            string    `json:"state"`
	Cutoff           time.Time `json:"cutoff,omitzero"`
	LastPass         time.Time `json:"last_pass,omitzero"`
	JobsExamined     int       `json:"jobs_examined"`
	JobsDetached     int       `json:"jobs_detached"`
	FamiliesDetached int       `json:"families_detached"`
	FamiliesDeferred int       `json:"families_deferred"`
}

// FileCopiesHealth says how far the queue's files are from two durable
// copies, on its own disk and the NAS. Counts is absent until the first
// comparison of both finishes.
type FileCopiesHealth struct {
	State      string          `json:"state"` // starting, copying, indexing, checking, ready, waiting or paused
	Reason     string          `json:"reason,omitempty"`
	LastCopied time.Time       `json:"last_copied,omitzero"`
	Counts     *FileCopyCounts `json:"counts,omitempty"`
	// Submissions and results that went ahead with one copy of a file since
	// the queue started, because no other place took it in time.
	OneCopyDecisions    int       `json:"one_copy_decisions,omitempty"`
	LastOneCopyDecision time.Time `json:"last_one_copy_decision,omitzero"`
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
	MachineCare    string              `json:"machine_care,omitempty"`
	ID             string              `json:"id"`
	Opportunity    float64             `json:"project_opportunity_hours,omitempty"` // project health only
	IdleBy         []IdleReason        `json:"idle_hours_by_reason,omitempty"`
	Missed         map[string]int      `json:"missed_jobs"`
	Refusals       map[string]int      `json:"storage_refusals"`
	LaunchRefusals map[string]int      `json:"launch_refusals,omitempty"`
	Actions        []HealthAction      `json:"actions"`
	Devices        []DeviceFit         `json:"idle_devices,omitempty"`
	Processes      []ProcessMemory     `json:"local_processes,omitempty"`
	BlockedJobs    map[string][]string `json:"blocked_jobs,omitempty"` // for project health, by cause

	Environments map[string]int `json:"waiting_job_environments,omitempty"`

	Down     bool              `json:"down,omitempty"` // it should be working and has stopped checking in
	LastSeen time.Time         `json:"last_seen,omitzero"`
	Leftover *BuildCleanupHold `json:"leftover,omitempty"` // a stopped setup it is still clearing
	OOMD     string            `json:"oomd,omitempty"`     // see Inventory

	DiskCleanup         []DiskCleanupHold    `json:"disk_cleanup,omitempty"`
	UnconfirmedReleases []UnconfirmedRelease `json:"unconfirmed_releases,omitempty"`
}

// UnconfirmedRelease is an inactive attempt that still holds its devices.
type UnconfirmedRelease struct {
	Ref     AttemptRef `json:"ref"`
	Devices []string   `json:"devices"`
	Since   time.Time  `json:"since"`
}

// IdleReason is how long a CPU pool with a whole core free, or an unused
// device, sat beside ready work for one reason.
type IdleReason struct {
	Slot   string  `json:"slot"`
	Reason string  `json:"reason"`
	Hours  float64 `json:"hours"`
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
