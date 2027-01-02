package contract

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// FileRef identifies immutable bytes. Names live in a FileManifest.
type FileRef struct {
	SHA256    string `json:"sha256" yaml:"sha256"`
	SizeBytes int64  `json:"size_bytes" yaml:"size_bytes"`
	// Executable is how to place the file. It is no part of its bytes.
	Executable bool `json:"executable,omitempty" yaml:"executable,omitempty"`
}

// SameBytes reports whether both name the same content.
func (ref FileRef) SameBytes(other FileRef) bool {
	return ref.SHA256 == other.SHA256 && ref.SizeBytes == other.SizeBytes
}

// FileManifest maps a clean relative name to its bytes.
type FileManifest map[string]FileRef

// WrittenFiles is the internal archive returned by a plain project command.
const WrittenFiles = ".mycelium-files.tar"

// FileCheckpoint is one accepted checkpoint generation.
type FileCheckpoint struct {
	Generation int64        `json:"generation"`
	Files      FileManifest `json:"files"`
	Needs      []string     `json:"needs,omitempty"` // of a whole program: ExecutionLane.CantWake
	Shown      int64        `json:"shown,omitempty"` // bytes of output the queue has from the attempt that saved it, and any since
}

// JobState values are the r6.77 states. Terminal: succeeded, failed, cancelled.
type JobState string

const (
	StateQueued    JobState = "queued"
	StateRunning   JobState = "running"
	StateStopping  JobState = "stopping"
	StatePaused    JobState = "paused"
	StateSucceeded JobState = "succeeded"
	StateFailed    JobState = "failed"
	StateCancelled JobState = "cancelled"
)

func (s JobState) Terminal() bool {
	return s == StateSucceeded || s == StateFailed || s == StateCancelled
}

// CPUUse is the processor time a command received, and how much of its run it
// stood ready to go on while other work had the processors.
type CPUUse struct {
	Seconds       float64 `json:"seconds"`
	WaitedSeconds float64 `json:"waited_seconds,omitempty"`
}

// WorkerSetup splits the worker's local interval from grant receipt to
// recording process custody. It excludes queue delivery and sidecar readiness.
type WorkerSetup struct {
	StagingSeconds     float64     `json:"staging_seconds"`
	PreparationSeconds float64     `json:"preparation_seconds"`
	StagedBytes        uint64      `json:"staged_bytes"`
	Phases             SetupPhases `json:"phases,omitzero"`
}

// SetupPhases describes work inside Staging and PreparationSeconds.
// The stage totals also include work outside these measurements.
type SetupPhases struct {
	Environment  EnvironmentSetup `json:"environment,omitzero"`
	SlowestInput InputSetup       `json:"slowest_input,omitzero"`
}

type EnvironmentSetup struct {
	Wait     time.Duration `json:"wait_ns,omitempty"`
	Install  time.Duration `json:"install_ns,omitempty"`
	Activate time.Duration `json:"activation_ns,omitempty"`
	Publish  time.Duration `json:"publish_ns,omitempty"`
}

// InputSetup contains timings for one cache operation. A tree's fetch can
// include assembling and verifying its files. Size is omitted when unknown.
type InputSetup struct {
	Bytes uint64        `json:"bytes,omitempty"`
	Wait  time.Duration `json:"wait_ns,omitempty"`
	Fetch time.Duration `json:"fetch_verify_ns,omitempty"`
	Total time.Duration `json:"total_ns"`
	Tree  bool          `json:"tree,omitempty"`
}

// ResultTiming splits command execution from result handling. Queue finishing
// ends at the timestamp of the decision accepting the result, before its
// commit and HTTP reply.
type ResultTiming struct {
	CommandSeconds      *float64 `json:"command_seconds,omitempty"`
	UploadSeconds       float64  `json:"upload_seconds"`
	WorkerFinishSeconds float64  `json:"worker_finish_seconds"`
	QueueFinishSeconds  float64  `json:"queue_finish_seconds"`
}

// Job is the reply of GET /api/jobs/{id} and of a submit. Its wire schema
// lives in docs/schemas/job-v2.schema.json. The queue computes the reply from
// stored facts and the latest plan when asked.
//
// The queue reads it with the stored spec whole (completion delivery reads
// supersedes); every reply carries Public's projection instead.
type Job struct {
	Pipeline      *PipelineJob                 `json:"pipeline,omitempty"`
	PipelineTasks map[string]map[string]string `json:"pipeline_tasks,omitempty"`
	ID            string                       `json:"id"`
	State         JobState                     `json:"state"`
	Spec          Spec                         `json:"spec"`
	Revision      uint64                       `json:"revision"`

	Reason         string          `json:"reason,omitempty"`
	VariantAdvice  []string        `json:"variant_advice,omitempty"`
	Portability    *JobPortability `json:"portability,omitempty"`
	DiagnosticCode string          `json:"diagnostic_code,omitempty"`
	Next           string          `json:"next,omitempty"` // terminal recovery, distinct from the historical hold's action
	Hold           *Hold           `json:"hold,omitempty"`
	PieceHolds     []PieceHold     `json:"piece_holds,omitempty"`

	Queued       time.Time `json:"queued"`
	WaitingSince time.Time `json:"waiting_since"`
	Front        int       `json:"front"`

	Attempt               int        `json:"attempt"`
	Starts                int        `json:"starts"`
	Losses                int        `json:"losses"`
	InfrastructureRetries int        `json:"infrastructure_retries"`
	PreemptionCount       int        `json:"preemption_count"`
	Timing                *JobTiming `json:"job_timing,omitempty"`

	Machine          string           `json:"machine,omitempty"`
	Session          string           `json:"session,omitempty"`
	AllocatedDevices []string         `json:"allocated_devices,omitempty"`
	ExecutionTarget  *ExecutionTarget `json:"execution_target,omitempty"` // concrete lane of this attempt, including guest OS
	// DeviceExclusive is v7's own field (r6.77's job reply had none): true
	// when the current attempt was granted allocated_devices whole, so no
	// other attempt shared them while it held them (contract.SharesDevice);
	// false when it could share them. Absent when no attempt record is known.
	DeviceExclusive *bool      `json:"device_exclusive,omitempty"`
	LastWaitReason  string     `json:"last_wait_reason,omitempty"` // placement reason before the current command start
	AssignedAt      *time.Time `json:"assigned_at,omitempty"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	WorkerStartedAt *time.Time `json:"worker_started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	CancelledAt     *time.Time `json:"cancelled_at,omitempty"`

	StartLatencySeconds float64              `json:"start_latency_seconds"`
	Progress            int64                `json:"progress"` // newest accepted checkpoint generation (r6.77's meaning); 0 before one
	ApplicationProgress *ApplicationProgress `json:"application_progress,omitempty"`
	CheckpointWarning   string               `json:"checkpoint_warning,omitempty"`
	ReleaseConfirmed    bool                 `json:"release_confirmed,omitempty"`
	Extension           *ExtensionSelection  `json:"extension,omitempty"` // the registered extension the job's attempts run, once one was granted

	ExitCode        *int             `json:"exit_code,omitempty"`
	ExecutionCause  *Cause           `json:"execution_cause,omitempty"`
	WorkerSetup     *WorkerSetup     `json:"worker_setup,omitempty"`
	ResultTiming    *ResultTiming    `json:"result_timing,omitempty"`
	CPU             *CPUUse          `json:"cpu,omitempty"` // the latest attempt's, once its command has ended
	Disk            *DiskUse         `json:"disk,omitempty"`
	Beside          *Load            `json:"beside,omitempty"`
	EnvironmentView *EnvironmentView `json:"environment_view,omitempty"`
	OutputRefs      FileManifest     `json:"output_refs,omitempty"`
	RebuiltBy       []RebuiltBy      `json:"rebuilt_by,omitempty"` // the rebuilt forms its result came through; none for one made only by programs run as written
	FilesExpired    bool             `json:"files_expired,omitempty"`
	ResumeFiles     *FileCheckpoint  `json:"resume_files,omitempty"`
	Checkpoint      string           `json:"checkpoint"` // always "": r6.77 required it and its projection emptied it

	CheckpointNotices []string `json:"checkpoint_notices,omitempty"`

	Pause         *JobPause `json:"pause,omitempty"`
	PauseRevision uint64    `json:"pause_revision"`

	Copies              []AttemptCopy           `json:"copies,omitempty"`
	Dependency          *DependencyState        `json:"dependency,omitempty"`
	FanOut              *FanOutState            `json:"fan_out,omitempty"`
	Batch               *BatchState             `json:"batch,omitempty"`
	Cancellation        *Cancellation           `json:"cancellation,omitempty"`
	CancellationScope   *CancellationScope      `json:"cancellation_scope,omitempty"`
	MemoryAttempts      []AttemptMemory         `json:"memory_attempts,omitempty"`
	WorkerDataDeletions map[int]DeletionReceipt `json:"worker_data_deletions,omitempty"`
	WorkerDataPending   map[int]string          `json:"worker_data_pending,omitempty"` // ended ephemeral attempt -> host that still owes its deletion receipt
	ReleasedAttempts    map[int]string          `json:"released_attempts,omitempty"`   // settled and released attempt -> custodial machine
	KeptFiles           map[int]FileManifest    `json:"kept_files,omitempty"`          // failed attempt -> its keep_on_failure files (myce result --attempt N)

	SpecProjection   *SpecProjection `json:"spec_projection,omitempty"`    // set by Public
	ReplicaHostLimit int             `json:"replica_host_limit,omitempty"` // includes this replica, without revealing its timings

	CompletionTarget string `json:"-"` // --notify receiver name; read by completion delivery, never in a reply

	EnvironmentPreparation *EnvironmentPreparation `json:"environment_preparation,omitempty"`

	Stall *Stall `json:"stall,omitempty"`
	// QuietSeconds is how long the running command has shown no sign of
	// work. Alone it proves nothing: Stall is the judgment.
	QuietSeconds float64 `json:"quiet_seconds,omitempty"`
	// WaitedSeconds is how much of its run the command was ready to go on
	// while other work had the processors. Its wall_time leaves this out.
	WaitedSeconds float64 `json:"waited_seconds,omitempty"`
	// StaysWhy is why the running job can't move to another machine. Only a
	// machine that moves jobs says so.
	StaysWhy string `json:"stays_why,omitempty"`
}

// Stall is evidence that a running job has stopped working: it has been
// silent for far longer than finished runs of the same job took in full, or
// other work has kept it from the processors for that long. The job keeps
// running, and the evidence clears if it works again.
type Stall struct {
	QuietSeconds      float64 `json:"quiet_seconds"`
	WaitedSeconds     float64 `json:"waited_seconds,omitempty"` // set when it is not silent, but kept waiting for a processor
	LongestRunSeconds float64 `json:"longest_run_seconds"`
	Runs              int     `json:"runs"` // finished runs compared
	Machine           string  `json:"machine"`
	Pieces            int     `json:"pieces,omitempty"`   // a fan-out's stalled pieces
	Piece             string  `json:"piece,omitempty"`    // the first of them
	Upstream          string  `json:"upstream,omitempty"` // this job waits for the stalled one
}

func (s Stall) String() string {
	span := func(seconds float64) string { return time.Duration(seconds * float64(time.Second)).String() }
	what := "no CPU, disk, GPU or output for " + span(s.QuietSeconds)
	if s.WaitedSeconds > 0 {
		what = "other work had the processors for " + span(s.WaitedSeconds) + " of its run"
	}
	text := fmt.Sprintf("%s on %s; %d finished runs took at most %s", what, s.Machine, s.Runs, span(s.LongestRunSeconds))
	switch {
	case s.Upstream != "":
		return "waits for stalled job " + s.Upstream + ": " + text
	case s.Pieces > 0:
		return fmt.Sprintf("all %d unfinished pieces stalled, first %s: %s", s.Pieces, s.Piece, text)
	}
	return "stalled: " + text
}

// Action is the owner's choice for stalled job id: only they can tell
// whether its work is worth keeping.
func (s Stall) Action(id string) string {
	id = cmp.Or(s.Upstream, s.Piece, id)
	if s.WaitedSeconds > 0 {
		return fmt.Sprintf("myce wait --verbose %s to keep waiting: it goes on as others finish", id)
	}
	return fmt.Sprintf("inspect with myce logs %s or keep waiting with myce wait --verbose %s", id, id)
}

// ApplicationProgress is the current attempt's own progress file
// (MYCE_PROGRESS_FILE), r6.77's application_progress: completed of total
// units, never a forecast. AgeSeconds is how long ago the job last changed
// the file; Stale is true when that is longer than the slowest interval the
// job has kept between updates so far (CadenceSeconds, 0 until a second one).
type ApplicationProgress struct {
	CadenceSeconds float64   `json:"cadence_seconds,omitempty"`
	Completed      float64   `json:"completed"`
	Total          float64   `json:"total"`
	Unit           string    `json:"unit"`
	Attempt        int       `json:"attempt"`
	Machine        string    `json:"machine"`
	Session        string    `json:"session"`
	ReceivedAt     time.Time `json:"received_at"`
	UpdatedAt      time.Time `json:"updated_at,omitzero"`
	AgeSeconds     float64   `json:"age_seconds"`
	Stale          bool      `json:"stale"`
	StageIndex     *int      `json:"stage_index,omitempty"`
	StageCount     *int      `json:"stage_count,omitempty"`
	TotalWorkKnown bool      `json:"total_work_known"`
}

// ExtensionSelection is r6.10's and r6.77's extension: the exact
// registered extension (name, version and digest) a job runs.
type ExtensionSelection struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Digest  string `json:"digest"`
}

// SpecProjection marks a reply's spec as r6.77's privacy projection:
// Omitted lists the spec paths a reply never carries, whatever was
// submitted (an absent spec.files doesn't mean no files were submitted).
type SpecProjection struct {
	Projected bool     `json:"projected"`
	Omitted   []string `json:"omitted"`
}

// Public is the job as every reply carries it (GET, submit, pause, resume):
// the spec projected as r6.77's status projection did, so a reply never
// carries the command, arguments, environment values, sidecars, files or
// inputs that were submitted.
func (j Job) Public() Job {
	j.ReplicaHostLimit = j.Spec.PlacementCost.HostLimit()
	j.Spec = j.Spec.public()
	j.SpecProjection = &SpecProjection{Projected: true, Omitted: slices.Clone(SpecOmitted)}
	return j
}

// PieceHold counts children with an identical wait.
type PieceHold struct {
	Count int  `json:"count"`
	Hold  Hold `json:"hold"`
}

// Hold is the wire form of a waiting job's Reason (see reason.go).
type Hold struct {
	Code     string     `json:"code"`
	Deadline *time.Time `json:"deadline"`
	// Existing clients also read code and deadline as kind and by.
	Kind      string     `json:"kind"`
	Owner     Owner      `json:"owner"`
	Reason    string     `json:"reason"`
	Clears    string     `json:"clears"`
	By        *time.Time `json:"by,omitempty"`
	Next      string     `json:"next"`
	ResumeJob string     `json:"resume_job,omitempty"`
	Detail    string     `json:"detail"`
	Scope     string     `json:"scope,omitempty"` // machine the reason is scoped to; "" = every machine
}

// Cause is a typed, public cause for an attempt end. Never a private error text.
type Cause struct {
	Operation    string   `json:"operation"`
	Class        string   `json:"class"`
	Code         string   `json:"code,omitempty"`
	DetailCode   string   `json:"detail_code,omitempty"`    // classified detail, independent of the retry policy in Code
	ExitCode     *int     `json:"exit_code,omitempty"`      // the command's own code, with class command_exit (r6.77's shape)
	Reason       string   `json:"reason,omitempty"`         // what happened, for people (r6.77's shape): a memory stop names its pool and bytes
	RAMAtReserve bool     `json:"ram_at_reserve,omitempty"` // a worker memory stop used a measured RAM shortage
	BuildSeconds *float64 `json:"build_seconds,omitempty"`  // worker elapsed time on a failed prewarm receipt
	BuildRepair  bool     `json:"build_repair,omitempty"`   // worker requests repair instead of a timed build retry
	GuestVersion int      `json:"guest_version,omitempty"`  // with CauseGuestUnsuited: the GuestVersion of the program that said so
}

// WithoutBuildOutput removes diagnostic text that may have come from a job.
func (c *Cause) WithoutBuildOutput() *Cause {
	if c == nil || c.Code != CauseEnvironmentBuildFailed {
		return c
	}
	out := *c
	out.Reason = BuildDiagnosticReason(out.DetailCode)
	return &out
}

// BuildTiming qualifies a failed preparation only when its worker reported a duration.
func (c *Cause) BuildTiming() string {
	if c.BuildSeconds == nil {
		return ""
	}
	elapsed := time.Duration(*c.BuildSeconds * float64(time.Second))
	if elapsed >= time.Millisecond {
		elapsed = elapsed.Round(time.Millisecond)
	}
	return " after " + elapsed.String()
}

// LaunchFaultCode identifies a refusal that another route cannot repair.
// Worker-local inventory, storage availability and generic build errors
// may succeed on a different route.
func (c *Cause) LaunchFaultCode() string {
	switch {
	case c == nil:
		return ""
	case c.Class == "job" || c.Code == "checkpoint_floor_missing":
		return cmp.Or(c.Code, c.Operation)
	case c.Operation == "input_staging":
		switch c.Class {
		case "not_found", "invalid", "permission_denied", "integrity":
			return cmp.Or(c.Code, "input_"+c.Class)
		}
	}
	return ""
}

// CauseMemoryOverExpected is a memory stop of an attempt over its expected
// peak (memory v2 R4). The job moves and retries at the raised E (R5).
const CauseMemoryOverExpected = "memory_over_expected"

const CauseRAMProbeUnavailable = "ram_probe_unavailable"

type JobPause struct {
	Reason string     `json:"reason"`
	Until  *time.Time `json:"until,omitempty"`
	Parent string     `json:"parent,omitempty"`
}

// AttemptCopy is an attempt that may still hold a machine (a split, a stop
// in progress). ReleaseConfirmed is exact release, never elapsed time.
// Progress is the accepted checkpoint generation this attempt saved, 0 if
// none; Recoverable is always false, since v7 never takes a superseded
// attempt back as the job's current one.
type AttemptCopy struct {
	Attempt          int    `json:"attempt"`
	Machine          string `json:"machine"`
	Session          string `json:"session"`
	Progress         int64  `json:"progress"`
	Recoverable      bool   `json:"recoverable"`
	ReleaseConfirmed bool   `json:"release_confirmed"`
}

// DependencyState is an `after:` job's binding to its producer. The queue
// stores State, ReadyAt, Execution and Files; a reply adds Job and Piece, the
// producer the spec names (r6.77's PieceBinding), since spec.after itself
// is never in a reply.
type DependencyState struct {
	Job       string       `json:"job"`
	Piece     string       `json:"piece"`
	State     string       `json:"state"`              // blocked | ready
	ReadyAt   *time.Time   `json:"ready_at,omitempty"` // queue binding time, absent on older records
	Execution AttemptRef   `json:"execution"`
	Files     FileManifest `json:"files,omitempty"`
	RebuiltBy []RebuiltBy  `json:"rebuilt_by,omitempty"` // the rebuilt forms these files came through, directly or further up
}

// FanOutState is a fan-out parent's pieces. Next counts the pieces
// materialized as jobs: v7 makes every piece at submit, so it is all of them.
// Results is r6.77's accepted pieces: one entry per succeeded piece, keyed
// by piece name, naming the child job and attempt whose result the parent
// took. Consumers gather each piece's outputs through it.
type FanOutState struct {
	Replicas bool                   `json:"replicas,omitempty"`
	Next     int                    `json:"next"`
	Children []string               `json:"children"`
	Results  map[string]PieceResult `json:"results,omitempty"`
}

// PieceResult is one accepted piece (r6.77's PieceResult). Execution.Job is
// the child job's ID. OutputRefs are the child's outputs under their own
// names; the parent's output_refs carry them again under "<piece>/<name>".
// r6.77's output_files named NAS-published paths, which v7 never makes, so
// it is always empty and omitted, as r6.77 omitted it for digest outputs.
type PieceResult struct {
	Execution  AttemptRef   `json:"execution"`
	OutputRefs FileManifest `json:"output_refs,omitempty"`
}

// BatchState is a piece's place in its fan-out. Each piece runs alone, so
// Concurrency is 1 (r6.77's value for every piece).
type BatchState struct {
	Parent      string        `json:"parent"`
	Pieces      []FanOutPiece `json:"pieces"`
	Concurrency int           `json:"concurrency"`
}

// CancellationScope is r6.77's read-only fan-out declaration on a parent's
// reply: every declared piece, and every piece and registered dependent job
// with its release, so a consumer can tell what a cancel covers.
type CancellationScope struct {
	Pieces  []CancellationPiece  `json:"pieces"`
	Members []CancellationMember `json:"members"`
}

// CancellationPiece is one declared piece. WaveID is the job that ran it;
// Release folds in its registered dependents' releases.
type CancellationPiece struct {
	Key          string   `json:"key"`
	Materialized bool     `json:"materialized"`
	Accepted     bool     `json:"accepted"`
	WaveID       string   `json:"wave_id,omitempty"`
	WillNotRun   bool     `json:"will_not_run"`
	Release      string   `json:"release"`
	Dependents   []string `json:"dependents"`
}

// CancellationMember is one piece or dependent job: not_applicable if it
// never ran, pending while an attempt may hold a machine, else confirmed.
type CancellationMember struct {
	JobID      string `json:"job_id"`
	State      string `json:"state"`
	WillNotRun bool   `json:"will_not_run"`
	Release    string `json:"release"`
}

type AttemptMemory struct {
	Attempt        int             `json:"attempt"`
	Machine        string          `json:"machine"`
	Session        string          `json:"session"`
	MemoryPeak     *MemoryPeak     `json:"memory_peak,omitempty"`
	MemoryEnvelope *MemoryEnvelope `json:"memory_envelope,omitempty"`
	Stop           *AttemptStop    `json:"stop,omitempty"`
}

// MemoryEnvelope records the pool commitments at grant, in GiB.
type MemoryEnvelope struct {
	Machine     string                      `json:"machine"`
	Source      MemorySource                `json:"source"`
	HostGB      float64                     `json:"host_gb"`
	DeviceGB    float64                     `json:"device_gb"`
	Enforcement string                      `json:"enforcement"`
	Pools       map[string]MemoryPoolCharge `json:"pools"`
}

type MemoryPoolCharge struct {
	GiB    float64      `json:"gib"`
	Source MemorySource `json:"source,omitempty"`
}

type AttemptStop struct {
	Kind     StopCause          `json:"kind,omitempty"`
	Outcome  Outcome            `json:"outcome,omitempty"`
	Cause    *Cause             `json:"cause,omitempty"`
	Readings *MemoryStopReading `json:"readings,omitempty"`
}

// Cancellation is the reply of both cancel routes (cancel-ack-v1 schema).
// Release is "pending" until every known attempt is proven released, then
// "confirmed"; "not_applicable" means it never ran.
type Cancellation struct {
	JobID          *string    `json:"job_id"`
	Project        string     `json:"project"`
	SubmissionKey  *string    `json:"submission_key"`
	State          string     `json:"state"`
	WillNotRun     bool       `json:"will_not_run"`
	Release        *string    `json:"release"`
	AcknowledgedAt *time.Time `json:"acknowledged_at"`
}

type PauseJobRequest struct {
	Reason         string     `json:"reason"`
	Until          *time.Time `json:"until,omitempty"`
	Project        string     `json:"project,omitempty"`
	Yield          bool       `json:"yield,omitempty"`
	ConfirmRestart bool       `json:"confirm_restart,omitempty"`
	IfAttempt      *int       `json:"if_attempt,omitempty"`
	IfRevision     *uint64    `json:"if_revision,omitempty"`
}

type PriorityRequest struct {
	Project  string `json:"project"`
	Priority string `json:"priority"`
}

type ResumeJobRequest struct {
	IfRevision uint64 `json:"if_revision"`
}

var receiverName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func ValidReceiverName(name string) bool { return receiverName.MatchString(name) }

type AttachNotifyRequest struct {
	Project string `json:"project"`
	Target  string `json:"target"`
}

// SubmitRequest is a decoded POST /api/jobs (or /api/jobs/notify, whose
// X-Myce-Completion-Target header becomes NotifyTarget).
type SubmitRequest struct {
	Spec          Spec
	NotifyTarget  string
	Replicas      bool // require all initial grants in the submission transaction
	QueueReplicas bool // commit the replica set for normal ranked placement
}

// WaitBatchSize is the batch-v1 wire width. Waiters rotate through batches.
const WaitBatchSize = 256

// WaitResultDetailsLimit bounds both the jobs and the names listed in a wait.
const WaitResultDetailsLimit = 5

// WaitRequest is one POST /api/wait batch, long-polled up to Seconds.
// After maps an ID to the revision the caller already saw.
type WaitRequest struct {
	IDs     []string          `json:"ids"`
	After   map[string]uint64 `json:"after,omitempty"`
	Seconds int               `json:"seconds,omitempty"`
}

type WaitReply struct {
	Jobs      []WaitState `json:"jobs"`
	QueueTime time.Time   `json:"queue_time,omitzero"` // queue clock when these job states were read
}

type WaitState struct {
	Attempt         int         `json:"attempt,omitempty"`
	ExitCode        *int        `json:"exit_code,omitempty"`
	Logs            string      `json:"logs,omitempty"`
	NoStartRecorded bool        `json:"no_start_recorded,omitempty"`
	Priority        string      `json:"priority,omitempty"`
	Next            string      `json:"next,omitempty"`
	Hold            *Hold       `json:"hold,omitempty"`
	PieceHolds      []PieceHold `json:"piece_holds,omitempty"`
	ID              string      `json:"id"`
	State           JobState    `json:"state"`
	Reason          string      `json:"reason,omitempty"`
	VariantAdvice   []string    `json:"variant_advice,omitempty"`
	Revision        uint64      `json:"revision"`
	Spec            *WaitSpec   `json:"spec,omitempty"`
	StartedAt       *time.Time  `json:"started_at,omitempty"`
	Timing          *JobTiming  `json:"job_timing,omitempty"`
	Stall           *Stall      `json:"stall,omitempty"`

	CheckpointWarning string           `json:"checkpoint_warning,omitempty"`
	ResultFiles       *WaitResultFiles `json:"result_files,omitempty"`
}

// JobTiming is measured at the queue. Elapsed time starts at submission.
type JobTiming struct {
	ElapsedSeconds     float64  `json:"elapsed_seconds"`
	CommandStarts      int      `json:"command_starts"`
	LastRunSeconds     *float64 `json:"last_run_seconds,omitempty"`
	InterruptedSeconds *float64 `json:"interrupted_seconds,omitempty"` // after the last accepted save in each interrupted run
	Preemptions        int      `json:"preemptions"`                   // started commands stopped to make room for higher rank
}

// WaitResultFiles summarizes accepted outputs without transferring any files.
// For a large batch, only the presence of outputs and their expiry are reported.
type WaitResultFiles struct {
	Names   []string `json:"names,omitempty"`
	More    int      `json:"more,omitempty"`
	Bytes   uint64   `json:"bytes,omitempty"`
	Expired bool     `json:"expired,omitempty"`
}

type WaitSpec struct {
	Deadline        *time.Time `json:"deadline,omitempty"`
	StartBy         *time.Time `json:"start_by,omitempty"`
	ExpectedMinutes float64    `json:"expected_minutes,omitempty"`
}

// Log is one chunk of GET /api/jobs/{id}/logs?after=SEQ.
type Log struct {
	Seq     int64  `json:"seq"`
	Attempt int    `json:"attempt"`
	Text    string `json:"text"`
}

// LogPage is the opt-in, byte-bounded log response. Next is zero when
// there is nothing more to read now. A following reader can still poll
// from the last displayed sequence.
type LogPage struct {
	Chunks []Log `json:"chunks"`
	Next   int64 `json:"next,omitempty"`
}

const (
	LogPageBytes = 2 << 20
	LogPageRows  = 256 // the previous clients continue at this length
)

// QueueProgress is GET /api/ping's queue_progress, the r6.77 shape the
// Python client's stall rule reads: Releases rises with every finished
// queue call, Waiting counts calls in flight, P99MS is their recent p99.
type QueueProgress struct {
	Releases uint64  `json:"releases"`
	Waiting  int64   `json:"waiting"`
	P99MS    float64 `json:"p99_ms"`
}

// DefaultPolicy is the effective policy when the stored YAML is empty.
const DefaultPolicy = `version: 1
projects: {}
`

// PolicyDocument is GET /api/policy and the reply of PUT /api/policy.
type PolicyDocument struct {
	Revision uint64 `json:"revision"`
	YAML     string `json:"yaml"`
	Warning  string `json:"warning,omitempty"` // only in the reply of PUT
}

// PolicyUpdate is PUT /api/policy. ExpectedRevision is required.
type PolicyUpdate struct {
	ExpectedRevision *uint64 `json:"expected_revision"`
	YAML             string  `json:"yaml"`
}

// LedgerPage is GET /api/jobs/{id}/ledger?after=&high_water=&limit=, in
// r6.77's job-ledger-v1 shape. Complete is false when the ledger can't
// cover the job's whole history (a job imported at cutover: its r6.77
// entries stayed behind). Next is the last sequence returned (after, when
// none), and HasMore is Next < HighWater.
type LedgerPage struct {
	JobID     string        `json:"job_id"`
	Complete  bool          `json:"complete"`
	Entries   []LedgerEntry `json:"entries"`
	HighWater int           `json:"high_water"`
	Next      int           `json:"next"`
	HasMore   bool          `json:"has_more"`
}

// LedgerEntry is one ledger row. The queue stores sequence through state;
// a reply adds ExecutionID (JOB/ATTEMPT) and Release: "confirmed" once the
// entry's attempt proved its exact release, else "pending" (r6.77's values).
type LedgerEntry struct {
	Sequence    int       `json:"sequence"`
	At          time.Time `json:"at"`
	Attempt     int       `json:"attempt"`
	ExecutionID string    `json:"execution_id"`
	Machine     string    `json:"machine"`
	Session     string    `json:"session"`
	Kind        string    `json:"kind"`
	Reason      string    `json:"reason"`
	State       string    `json:"state,omitempty"`
	Release     string    `json:"release"`
}

// CompactStatus is the default GET /api/status body and `myce status --json`.
// The menu-bar app reads jobs[].{id,name,project,state,machine,since} and
// local.{queue,host}; keep those names.
type CompactStatus struct {
	Pipelines []PipelineStageStatus `json:"pipelines,omitempty"`
	Replicas  []ReplicaDevice       `json:"replicas,omitempty"`
	Now       time.Time             `json:"now"`
	Release   string                `json:"queue_release"`
	Counts    map[string]int        `json:"counts"`
	Numbers   FleetNumbers          `json:"numbers"`
	Alerts    []Alert               `json:"alert_groups,omitempty"`
	Machines  []CompactMachine      `json:"hyphas"`
	Jobs      []CompactJob          `json:"jobs,omitempty"`
	Paused    []CompactJob          `json:"paused,omitempty"`
	Detail    string                `json:"detail"`
	Local     *CompactLocal         `json:"local,omitempty"`
	Hosts     map[string]string     `json:"host_states,omitempty"`
}

// ReplicaDevice counts process grants. The service checks connection readiness.
type ReplicaDevice struct {
	Parent   string `json:"parent"`
	Name     string `json:"name"`
	Machine  string `json:"machine"`
	Device   string `json:"device"`
	Starting int    `json:"starting"`
	Running  int    `json:"running"`
	Draining int    `json:"draining"`
	Reason   string `json:"reason,omitempty"`
}

// FleetNumbers are the three fleet metrics, live.
type FleetNumbers struct {
	IdleWhileWaitingDefectSlotHours      float64 `json:"idle_while_waiting_defect_slot_hours"`
	IdleWhileWaitingLegitimateSlotHours  float64 `json:"idle_while_waiting_legitimate_slot_hours"`
	IdleWhileWaitingOpportunitySlotHours float64 `json:"idle_while_waiting_opportunity_slot_hours"`
	GPUBusyShare                         float64 `json:"gpu_busy_share"`
}

type CompactJob struct {
	Priority      string      `json:"priority,omitempty"`
	Hold          *Hold       `json:"hold,omitempty"`
	PieceHolds    []PieceHold `json:"piece_holds,omitempty"`
	ID            string      `json:"id"`
	Parent        string      `json:"parent,omitempty"` // the fan-out this job is a piece of
	Name          string      `json:"name"`
	Project       string      `json:"project"`
	SubmissionKey string      `json:"submission_key,omitempty"`
	Class         string      `json:"class,omitempty"`
	State         JobState    `json:"state"`
	Attempt       int         `json:"attempt,omitempty"`
	Machine       string      `json:"machine,omitempty"`
	Since         *time.Time  `json:"since,omitempty"`
	Reason        string      `json:"reason,omitempty"`
	Next          string      `json:"next,omitempty"`
	VariantAdvice []string    `json:"variant_advice,omitempty"`
	Stall         *Stall      `json:"stall,omitempty"`
	RebuiltBy     []RebuiltBy `json:"rebuilt_by,omitempty"`
}

type CompactMachine struct {
	ID                    string `json:"id"`
	Personal              bool   `json:"personal,omitempty"`
	Kind                  string `json:"kind"`
	State                 string `json:"state"`
	Version               string `json:"version,omitempty"`
	Connected             bool   `json:"connected,omitempty"`
	WorkerService         string `json:"worker_service,omitempty"`
	Running               int    `json:"running"`
	ReleasePending        int    `json:"release_pending,omitempty"`
	Detail                string `json:"detail,omitempty"`
	DarwinPlainJobFailure string `json:"darwin_plain_job_failure,omitempty"`
	WheelImageViewFailure string `json:"wheel_image_view_failure,omitempty"`
	IsolatedPythonBuilds  string `json:"isolated_python_builds,omitempty"`
	NPMCacheProtection    string `json:"npm_cache_protection,omitempty"`
	CgroupWarning         string `json:"cgroup_warning,omitempty"`
}

type CompactLocal struct {
	Queue string `json:"queue,omitempty"`
	Host  string `json:"host,omitempty"`
}

const (
	AlertQueueMovePending = "queue_move_pending"
	AlertPlannerFailed    = "planner_failed"
	AlertMemoryUnreadable = "memory_unreadable"
)

type Alert struct {
	Code    string    `json:"code"`
	Owner   Owner     `json:"owner"`
	Machine string    `json:"machine,omitempty"`
	Since   time.Time `json:"since"`
	Text    string    `json:"text"`
}

// APIError is every error body: {"error": text, "code": code, "field"?}.
// Codes are lowercase snake_case, at most 64 characters. Text is public;
// private causes never reach it.
type APIError struct {
	LogOffset  *int64        `json:"log_offset,omitempty"`
	Status     int           `json:"-"`
	Code       string        `json:"code"`
	Message    string        `json:"error"`
	Field      string        `json:"field,omitempty"`
	RetryAfter time.Duration `json:"-"`
}

func (e *APIError) Error() string { return e.Code + ": " + e.Message }

// ValidationErrors keeps a single refusal's existing wire contract. With
// several findings the response carries their codes and messages together.
func ValidationErrors(findings ...error) error {
	var messages []string
	var single error
	for _, err := range findings {
		if err == nil {
			continue
		}
		var e *APIError
		if !errors.As(err, &e) {
			return err
		}
		var items []string
		if e.Code == "job_spec_invalid" && e.Field == "" {
			items = strings.Split(e.Message, "\n")
		} else {
			items = []string{e.Error()}
		}
		for _, item := range items {
			if !slices.Contains(messages, item) {
				if len(messages) == 0 {
					single = err
				}
				messages = append(messages, item)
			}
		}
	}
	switch len(messages) {
	case 0, 1:
		return single
	default:
		return &APIError{Status: 400, Code: "job_spec_invalid", Message: strings.Join(messages, "\n")}
	}
}

// CauseError is a failure with a public, typed cause (what a worker reports
// in AttemptReport.Cause) and a private error kept for local logs only.
type CauseError struct {
	Cause Cause
	Err   error
}

func (e *CauseError) Error() string {
	text := e.Cause.Operation + ": " + e.Cause.Class
	if e.Cause.Code != "" {
		text += " (" + e.Cause.Code + ")"
	}
	return text
}

func (e *CauseError) Unwrap() error { return e.Err }

// ErrStale: a request names an attempt, revision or session that is no
// longer current. HTTP 409, code request_stale.
var ErrStale = errors.New("request_stale")

// ErrCheckpointInvalid: the newest local checkpoint generation breaks the
// checkpoint contract (its marker, a file it names missing, changed or not
// a regular file), so it can never be published.
var ErrCheckpointInvalid = errors.New("checkpoint generation is invalid")

// Error codes the consumer contract fixes (skill, Python client, and
// docs/schemas/examples/error-*.json, which hold the exact bodies).
const (
	CodeRequestInvalid     = "request_invalid"
	CodeRequestStale       = "request_stale"
	CodeCustodyPending     = "custody_pending"         // HTTP 503: reconcile the expired grant before retrying
	CodeSubmissionConflict = "submission_key_conflict" // same key, different spec: HTTP 409
	CodeSubmissionExpired  = "submission_key_expired"
	CodeSubmissionInvalid  = "submission_key_invalid"
	CodeJobUnknown         = "job_unknown"
	CodeJobAmbiguous       = "job_id_ambiguous"
	CodeMachineRemoved     = "machine_removed" // the owner took this computer's access away
	CodeMachineUnknown     = "machine_unknown" // a check-in without inventory from a machine the queue doesn't know: send it
	CodeNoQualifiedTarget  = "no_qualified_target"
	CodePolicyRevision     = "policy_revision_conflict"
	CodeResultExpired      = "result_expired" // HTTP 410
	CodeResultRebuilt      = "result_rebuilt" // HTTP 409: production asked for a result made in a rebuilt form
	CodeArtifactUnknown    = "artifact_unknown"
	CodeFileStoreCapacity  = "file_store_capacity" // HTTP 507
	CodeQueueStandsBy      = "queue_stands_by"     // HTTP 503: asked at a computer that holds a copy of the queue while none runs it
	CodeFileCopyPending    = "file_copy_pending"   // HTTP 503: named files are still being copied to a second machine; nothing was decided, send it again
	CodeFileStoreBusy      = "file_store_busy"     // HTTP 503: a named file was removed, is being removed or is damaged; upload it again
	CodeFileStaysHome      = "file_stays_home"     // HTTP 507: the file's owner lets only the queue's home and its NAS keep it, and neither can be reached
	CodeFileDamaged        = "file_damaged"        // HTTP 422: the only copy of a file is damaged; asking again doesn't help
	CodeAuthRequired       = "authentication_required"
	CodeQueueStalled       = "queue_stalled" // client-side: /api/ping progress stopped
	CodeCheckpointPolicy   = "checkpoint_policy_unsupported"
)

// CodeCompletionTargetUnregistered refuses a new job whose notify target has no completion registration.
const CodeCompletionTargetUnregistered = "completion_target_unregistered"

// CodeFileStoreUnavailable is a retryable HTTP 503 while the backing volume is unavailable.
const CodeFileStoreUnavailable = "file_store_unavailable"
