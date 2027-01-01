package contract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"slices"
	"time"
)

// RequestBodyLimit bounds a JSON control request, including a recovered
// resident settlement. File contents travel separately through the store.
const RequestBodyLimit = 64 << 20

// A command can also carry identity fields and framing. A worker that
// materializes launch metadata for an eval receipt uses the same ceiling.
const (
	CommandFieldsLimit = 2 << 20
	CommandRecordLimit = RequestBodyLimit + CommandFieldsLimit + 3200
)

// ---- Queue: implemented by package core, called by package api ---------

// Queue is the queue authority. Every method is one short transaction or
// one read; none does network or bulk I/O under the queue lock. Methods
// that verify bytes (Complete, PublishCheckpoint, Submit with files) call
// Blobs.Stat before taking the lock and recheck the attempt inside it.
type Queue interface {
	WorkerAPI
	PrefetchSource

	// Consumer.
	Submit(ctx context.Context, r SubmitRequest) (Job, error) // idempotent by (project, submission_key)
	Job(ctx context.Context, id string) (Job, error)          // id or unique prefix
	SubmissionJob(ctx context.Context, lookup SubmissionLookup) (Job, error)
	Wait(ctx context.Context, r WaitRequest) (WaitReply, error)
	Cancel(ctx context.Context, id string) (Cancellation, error)
	CancelInProject(ctx context.Context, id, project string) (Cancellation, error)
	WithdrawReplica(ctx context.Context, id string) (Cancellation, error)
	CancelKey(ctx context.Context, project, key string) (Cancellation, error)
	AttachNotify(ctx context.Context, id string, r AttachNotifyRequest) (string, error)
	Reprioritize(ctx context.Context, id string, r PriorityRequest) (Job, error)
	Pause(ctx context.Context, id string, r PauseJobRequest) (Job, error)
	Resume(ctx context.Context, id string, r ResumeJobRequest) (Job, error)
	LogPage(ctx context.Context, id string, after int64, rows int) (LogPage, error)
	Ledger(ctx context.Context, id string, after, highWater, limit int) (LedgerPage, error)

	// Reads for status, resolve and portability (package api projects them).
	View(ctx context.Context) (View, error)
	PreviewReplicas(context.Context, ReplicaPreviewRequest) (ReplicaPreview, error)
	IdleRelease(context.Context, []IdleEngine) IdleRelease
	CapacityHistory(from, through time.Time) ([]CapacityMiss, error)
	ReadHealthHistory(ctx context.Context, from, through, now time.Time) (Reliability, HealthHistory, error)

	// Extensions and receivers.
	AddExtension(ctx context.Context, e Extension) (ExtensionRegistration, error)
	Extension(ctx context.Context, digest string) (Extension, error)
	Extensions(ctx context.Context) ([]Extension, error)
	SetReceiver(ctx context.Context, project, name string, r Receiver) error
	Receiver(ctx context.Context, project, name string) (Receiver, error)
	CompletionHeads(ctx context.Context, now time.Time) (heads []CompletionDelivery, nextRetry time.Time, err error)
	FailedCompletions(ctx context.Context, now time.Time) (WebhookRetries, error)
	RecordCompletionDelivery(ctx context.Context, id string, result WebhookOutcome) error
	SubmissionHeads(ctx context.Context, now time.Time) (heads []SubmissionDelivery, oldest *SubmissionDelivery, nextRetry time.Time, err error)
	FailedSubmissions(ctx context.Context) (WebhookRetries, error)
	RecordSubmissionDelivery(ctx context.Context, id string, result WebhookOutcome) error

	// Machines.
	Leave(ctx context.Context, machine string, now bool) (waitingForNonResumable bool, err error)
	SetHostOff(ctx context.Context, r HostOff) (HostState, error)
	HostState(ctx context.Context, machine string) (HostState, error)
	HostHistory(ctx context.Context, machine string) ([]HostAttempt, error)

	// Owner policy and production parity.
	Policy(ctx context.Context) (Policy, []byte, error) // parsed and its YAML document
	SetPolicy(ctx context.Context, yaml []byte, ifRevision uint64) (Policy, error)
	Parity(ctx context.Context) ([]ParityApproval, error)
	SetParity(ctx context.Context, p ParityApproval, remove bool) error

	// Settings is small durable operator state other pieces own (release
	// target, invite tickets, notify allow-list). Values are opaque JSON.
	Setting(ctx context.Context, key string) ([]byte, error)
	SetSetting(ctx context.Context, key string, value []byte) error

	// FileStored indexes bytes the store just placed, so an upload no job
	// ever names is condemned too. It does not end a condemnation: the
	// pending removal would unlink the fresh bytes. Package files calls it
	// outside every lock.
	FileStored(ctx context.Context, ref FileRef) error

	// Events delivers committed changes in order, catching up from retained
	// history. Standalone starts after the cursor. A term-bound subscription
	// replays the cursor commit inclusively on reconnect: use (Seq, Index)
	// to deduplicate a partially delivered commit. The channel closes on
	// cancellation, queue shutdown or the end of the serving term. Read
	// the terminal error after the event channel closes.
	EventSequence() uint64
	Events(ctx context.Context, after uint64) (EventStream, error)

	// Tick runs the clocked decisions (loss, give_up_at, start windows,
	// retention marking) and a plan pass. The driver calls it; tests call it
	// with a FakeClock.
	Tick(ctx context.Context) error
}

// View is a consistent read of current facts and the latest plan.
type View struct {
	// Approval for the execution kind at this snapshot.
	ApprovedKinds func(project, work string) []string `json:"-"`
	// Qualification waits for these workers' next inventory. A nonempty
	// list also asks the worker to check specific executables.
	ToolChecks map[string][]string `json:"-"`

	// Current worker reports of files still on disk after process exit.
	DiskCleanup map[string][]DiskCleanupHold `json:"-"`
	// Active route and staging commitments by machine for local resolution.
	Commitments func() map[string][]JobView `json:"-"`
	// Immutable estimates as of the last plan, for read-only resolution.
	Estimator       Estimator `json:"-"`
	OpenedAt        time.Time `json:"-"`
	At              time.Time
	Seq             uint64
	Jobs            []Job // non-terminal jobs, plus terminal jobs finished within retention
	ResultRetention time.Duration
	Machines        []MachineView
	Plan            Plan
	Policy          Policy
	Extensions      []Extension
	Alerts          []Alert
	Retained        int
	CapacityHistory []CapacityMiss
	CapacitySpells  []CapacityMiss // current project idle spells through the latest plan
}

type Event struct {
	Seq      uint64    `json:"seq"`
	At       time.Time `json:"at"`
	Kind     string    `json:"kind"` // job | machine | alert | policy | receiver | submission
	Job      string    `json:"job,omitempty"`
	State    JobState  `json:"state,omitempty"`
	Revision uint64    `json:"revision,omitempty"`
	Machine  string    `json:"machine,omitempty"`
}

type EventStream struct {
	Events <-chan Event
	Errors <-chan error // closed before Events, optionally with one terminal error
}

// Err reports why the stream ended. Call once after Events closes.
func (s EventStream) Err() error {
	if s.Errors == nil {
		return nil
	}
	return <-s.Errors
}

type Receiver struct {
	URL   string `json:"url"`
	Event string `json:"event,omitempty"` // completed (default) | submitted
	Class string `json:"class,omitempty"` // submitted only; empty matches every class
	// A fresh registration bypasses the previous registration's backoff.
	Registration string `json:"registration,omitempty"`
}

const (
	EventSubmitted = "submitted"
	EventCompleted = "completed"
	// WebhookRetention uses the 72-hour retention window.
	WebhookRetention = 72 * time.Hour
)

// Digest identifies this registration without storing its URL in outcomes.
func (r Receiver) Digest() string {
	if r.URL == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(r.URL + "\x00" + r.Registration))
	return hex.EncodeToString(sum[:8])
}

func (r Receiver) ValidSubscription() bool {
	switch r.Event {
	case "", EventCompleted:
		return r.Class == ""
	case EventSubmitted:
		return r.Class == "" || slices.Contains(JobClasses(), r.Class)
	default:
		return false
	}
}

func (r Receiver) MatchesSubmission(class string) bool {
	return r.Event == EventSubmitted && (r.Class == "" || r.Class == class)
}

// ControlDiskWeight is the Linux share for the queue and the worker's
// control leaf. It exceeds every attempt and environment-build share.
const ControlDiskWeight = 1000

// Share is what a job gets of a processor or disk that several jobs want at
// once, by JobTier. Work nobody else wants to do gets all it can use whatever
// its share. So a job keeps its share for as long as it has its priority, and
// what outranks it takes first only while both are running.
func Share(class, priority string) int {
	shares := [...]int{120, 110, 100, 60, 40, 20, 3, 2, 1}
	return shares[JobTier(class, priority)]
}

// JobClasses returns the classes accepted on a job spec or subscription.
func JobClasses() []string {
	return []string{"production", "interactive", "deadline", "experiment", "ci", "test", "batch", "rollout", "eval"}
}

// SubmissionWebhook is the entire public payload for a committed submission.
type SubmissionWebhook struct {
	ID          string    `json:"delivery_id"`
	Event       string    `json:"event"`
	JobID       string    `json:"job_id"`
	Project     string    `json:"project"`
	Class       string    `json:"class"`
	SubmittedAt time.Time `json:"submitted_at"`
}

func (p SubmissionWebhook) Expires() time.Time {
	return p.SubmittedAt.Add(WebhookRetention)
}

// SubmissionDelivery is a durable obligation to a named receiver.
type SubmissionDelivery struct {
	Payload      SubmissionWebhook `json:"payload"`
	ReceiverName string            `json:"receiver"`
	Outcome      WebhookOutcome    `json:"outcome"`
}

// CompletionWebhook is the completion payload.
type CompletionWebhook struct {
	Hold            *Hold        `json:"hold,omitempty"`
	PieceHolds      []PieceHold  `json:"piece_holds,omitempty"`
	ID              string       `json:"delivery_id"`
	Event           string       `json:"event"`
	JobID           string       `json:"job_id"`
	State           string       `json:"status"`
	FinishedAt      *time.Time   `json:"finished_at,omitempty"`
	ResultReference FileManifest `json:"result_reference"`
	DiagnosticCode  string       `json:"diagnostic_code,omitempty"`
	Reason          string       `json:"reason,omitempty"`
	Next            string       `json:"next,omitempty"`

	CheckpointNotices []string `json:"checkpoint_notices,omitempty"`
}

// CompletionDelivery names the local receiver and the entire wire payload.
type CompletionDelivery struct {
	Project      string
	ReceiverName string
	Payload      CompletionWebhook
	Outcome      WebhookOutcome
	Expires      time.Time
}

func CompletionID(id string) string { return "job-completion/" + id }

func (j Job) Completion(outcome WebhookOutcome, expires time.Time) CompletionDelivery {
	event := CompletionWebhook{ID: CompletionID(j.ID), Event: EventCompleted, JobID: j.ID, State: string(j.State), FinishedAt: j.FinishedAt, ResultReference: j.OutputRefs, CheckpointNotices: j.CheckpointNotices}
	if j.State == StateFailed {
		event.Hold, event.PieceHolds = j.Hold, j.PieceHolds
		event.DiagnosticCode, event.Reason, event.Next = j.DiagnosticCode, j.Reason, j.FailureAction()
	}
	return CompletionDelivery{Project: j.Spec.Project, ReceiverName: j.CompletionTarget, Payload: event, Outcome: outcome, Expires: expires}
}

type WebhookOutcome struct {
	Delivered bool       `json:"delivered,omitempty"`
	Expired   bool       `json:"expired,omitempty"`
	Failures  int        `json:"failures,omitempty"`
	Error     string     `json:"error,omitempty"`
	Receiver  string     `json:"receiver,omitempty"` // digest of the registration the failures were against
	RetryAt   *time.Time `json:"retry_at,omitempty"`
}

func (o WebhookOutcome) Settled() bool { return o.Delivered || o.Expired }

// AfterPost advances the retry schedule against the registration that
// received the POST. A replacement starts with its own failure count.
func (o WebhookOutcome) AfterPost(now time.Time, digest, failure string, submissionExpiry time.Time) WebhookOutcome {
	if !submissionExpiry.IsZero() && !now.Before(submissionExpiry) {
		return WebhookOutcome{Expired: true}
	}
	if failure == "" {
		return WebhookOutcome{Delivered: true}
	}
	n := 1
	if digest == o.Receiver {
		n = max(0, o.Failures) + 1
	}
	at := now.Add(min(5*time.Second<<min(n-1, 10), time.Hour))
	return WebhookOutcome{Failures: n, Error: failure, Receiver: digest, RetryAt: &at}
}

type HostOff struct {
	Hold                 *HostHold `json:"hold,omitempty"`
	Lift                 string    `json:"lift,omitempty"`
	Yes                  bool      `json:"yes,omitempty"`
	Action               string    `json:"action,omitempty"` // hold, lift, profile, clear_profile, agents or clear_agents, empty for off/on
	InteractiveReserveGB uint64    `json:"interactive_reserve_gb,omitempty"`

	Machine        string     `json:"machine"`
	Device         string     `json:"device,omitempty"` // one device; "" = whole host
	Owner          string     `json:"owner,omitempty"`  // operator identity for plain maintenance
	Off            bool       `json:"off"`
	Reason         string     `json:"reason,omitempty"`
	ExpectedReturn *time.Time `json:"expected_return,omitempty"`
	Stop           bool       `json:"stop,omitempty"` // stop current work through the move path
}

// MaintenanceHold blocks all new work on a host or device until lifted.
type MaintenanceHold struct {
	ID             string     `json:"id"`
	Owner          string     `json:"owner,omitempty"` // empty for an older client
	Device         string     `json:"device,omitempty"`
	Reason         string     `json:"reason"`
	Since          time.Time  `json:"since,omitzero"`
	ExpectedReturn *time.Time `json:"expected_return,omitempty"`
}

type HostState struct {
	AgentHost            bool              `json:"agent_host,omitempty"`
	Holds                HostHolds         `json:"holds,omitempty"`
	Maintenance          []MaintenanceHold `json:"maintenance,omitempty"`
	MaintenanceReleased  bool              `json:"-"`
	LiftedMaintenance    *MaintenanceHold  `json:"lifted_maintenance,omitempty"`
	BuildCleanup         *BuildCleanupHold `json:"build_cleanup,omitempty"`
	InteractiveReserveGB uint64            `json:"interactive_reserve_gb,omitempty"` // queue override, separate from the installed role

	Machine    string            `json:"machine"`
	Role       string            `json:"role,omitempty"`        // node | services | interactive, as last reported (or imported from r6.77)
	SliceGB    float64           `json:"slice_gb,omitempty"`    // interactive: the RAM it lends at most, likewise
	SliceCores float64           `json:"slice_cores,omitempty"` // interactive: the CPU cores it lends at most, likewise
	Off        string            `json:"off,omitempty"`
	DevicesOff map[string]string `json:"devices_off,omitempty"`
	Quiescent  bool              `json:"quiescent"` // fresh report shows no work or unresolved process custody
	Running    []AttemptRef      `json:"running,omitempty"`

	WaitingFor  []string          `json:"waiting_for,omitempty"`
	DiskCleanup []DiskCleanupHold `json:"disk_cleanup,omitempty"`
}

// DiskCleanupHold describes files still on the worker after process exit.
type DiskCleanupHold struct {
	Ref    AttemptRef `json:"ref"`
	Since  time.Time  `json:"since"`
	Reason string     `json:"reason"`
	Next   string     `json:"next"`
}

// HostAttempt is a finished attempt still retained by the queue.
type HostAttempt struct {
	Ref     AttemptRef `json:"ref"`
	EndedAt time.Time  `json:"ended_at"`
	Outcome Outcome    `json:"outcome"`
	Cause   *Cause     `json:"cause,omitempty"`
}

// BuildCleanupHold belongs to the host even after the requesting job leaves.
type BuildCleanupHold struct {
	Cause         Cause      `json:"cause"`
	ReservedBytes uint64     `json:"reserved_bytes"`
	Owner         Owner      `json:"owner"`
	By            *time.Time `json:"by,omitempty"`
	Next          string     `json:"next,omitempty"`
}

type ParityApproval struct {
	Project  string `json:"project"`
	Work     string `json:"work"` // extension:<name>
	Kind     string `json:"kind"` // e.g. cuda, mac, linux/amd64/cuda
	Evidence string `json:"evidence"`
}

// ---- Files: package files ----------------------------------------------

// Blobs is the queue-side content-addressed store. Stat and Open may do
// disk I/O and are never called under the queue lock.
type Blobs interface {
	Stat(ctx context.Context, ref FileRef) (bool, error)
	// Expired: retention removed these bytes and nothing stored them again.
	Expired(ctx context.Context, ref FileRef) (bool, error)
	Open(ctx context.Context, ref FileRef) (io.ReadCloser, error)
	Put(ctx context.Context, r io.Reader, ref FileRef) error // verifies size and SHA-256
	Remove(ctx context.Context, ref FileRef) error           // retention sweep only
	Handler() http.Handler                                   // every /api/files/ route: tus uploads, blobs, preflight, input claims, checkpoint resume
}

// Transfer is the worker- and client-side transfer of verified bytes,
// resumable from the accepted offset, with no fixed time limit. Put reads
// only the open file it is given, from offset 0, never a path: the worker
// opens what a job wrote through package confine first.
type Transfer interface {
	Put(ctx context.Context, f *os.File) (FileRef, error)
	Get(ctx context.Context, ref FileRef, dest string) error
}

// Stager copies an attempt's inputs to local disk first, from the
// machine's verified cache when present.
type Stager interface {
	Stage(ctx context.Context, l Launch, dir string) (Staged, error)
	PruneStaging() error // remove abandoned cache staging when no staging is active
	Cached() []string    // input cache keys present (Checkin.Cached)
}

// Staged is what staging gave one attempt.
type Staged struct {
	Bytes uint64            // fetched to this machine for it (cache misses)
	Env   map[string]string // MYCE_INPUT_NAME and MYCE_MODEL_NAME -> local read-only paths
	Eval  *EvalInputs       // source and resolved files for a frozen eval sidecar
	// Models an ephemeral attempt read from the machine's cache, as REPO@REVISION.
	SharedModels []string
	SlowestInput InputSetup
}

// Sweeper evicts entries nobody is using until demand fits in the
// worker's storage reservation (#3372).
type Sweeper interface {
	Register(e Evictable)
	Need(ctx context.Context, path string, bytes uint64) (DiskReservation, error) // volume-wide hold
	Reserve(ctx context.Context, writes ...DiskWrite) (DiskReservation, error)
	Trim(ctx context.Context, path string, all bool) error // restore cache headroom, or reclaim all idle entries
	SetNeeded(needed map[string]string)                    // CheckinReply.Needed: protected cache keys
}

// DiskReservation holds the pending writes against the storage reservation until release.
type DiskReservation interface {
	// Allocate converts part of a private target's hold into physical space.
	// The callback runs with admissions paused and returns true only if
	// those bytes are physically allocated. Keep any remainder until cleanup.
	Allocate(path string, bytes uint64, allocate func() (bool, error)) (bool, error)
	// Finish marks all writes complete. Keep custody until Release after cleanup.
	Finish()
	Release()
}

// DiskWrite reserves space for a new private file or directory tree.
// Targets in one reservation share a volume.
type DiskWrite struct {
	Path    string
	Bytes   uint64
	NoEvict bool // startup admission may only use currently free space
}

type Evictable interface {
	Entries() []CacheEntry
	Remove(ctx context.Context, key string) error
}

type CacheEntry struct {
	Key           string
	ProtectionKey string // optional registered recipe key shared by project-scoped images
	Volume        string // any path on the entry's volume
	Bytes         uint64
	InUse         bool // a live attempt holds it: never removed
	LastUsed      time.Time
	Recreate      time.Duration // measured time to produce it again (a build), when the owner knows
	Failure       bool          // retained failure files
	Environment   bool          // a finished install of a project's lock, all that a shared machine keeps
}

// RegisteredImageProtection identifies an extension recipe independently of
// which project uses it. Workers match it to their published image metadata.
func RegisteredImageProtection(recipe string) string { return "registered-image:" + recipe }

// ---- Runtime: package runtime ------------------------------------------

// Runner launches and controls exact process trees.
type Runner interface {
	Start(ctx context.Context, s ProcessSpec) (Process, error)
	// Adopt reattaches to a tree a previous worker process started.
	// logs already holds the first from bytes of the tree's output; Adopt
	// writes the rest, including what the tree printed while no worker ran.
	Adopt(ctx context.Context, c Custody, logs io.Writer, from int64) (Process, error)
}

type EvalInputs struct {
	LaunchSHA256  string       `json:"launch_sha256,omitempty"` // verified launch pin on a replicated queue
	Machine       string       `json:"machine"`
	SessionSHA256 string       `json:"session_sha256"`
	Inventory     string       `json:"inventory"`
	Source        FileRef      `json:"source"`
	Files         FileManifest `json:"files"`
}

type ProcessSpec struct {
	// ManageSidecarStop gives the caller responsibility for stopping a command
	// after a sidecar fails, using the caller's normal checkpoint allowance.
	ManageSidecarStop bool

	Target          ExecutionTarget
	Ref             AttemptRef
	Dirs            AttemptDirs
	Command         []string
	Workdir         string
	Env             map[string]string // final job env; Runner removes MYCE_TOKEN again as a last guard
	Sidecars        []Sidecar
	Devices         []Device
	GPUServer       bool // give it the GPU server its host keeps ready, if that host keeps one
	Cores           float64
	Threads         int // the most it was told to run, for a host that caps cores rather than weighing them
	OOMScoreAdj     int
	RAMProbe        bool
	MemoryLimit     uint64
	Isolation       string // "" | sandboxed | ci | unsandboxed
	IsolatedBuild   bool   // internal build policy, with a private writable tree and allow-listed read roots
	Network         bool
	EnvironmentLoan string // the donor loan acquired for this launch
	ReadRoots       []string
	ExecRoots       []string
	EnvOverlay      *EnvironmentOverlay
	SidecarOverlays []EnvironmentOverlay
	OverlayStage    OverlayStage
	NPMModules      string // published node_modules path eligible for a private Linux view
	// PreserveScratch keeps worker protocols and post-exit reports on disk.
	PreserveScratch bool
	Check           bool     `json:"-"` // an extension's check, before the command
	ImageCopies     []string // grant only these launch copies from the otherwise masked cache
	OverlayRoot     string   // extra trusted upper-directory root for extension preparation
	ReadOnly        []string // forbid writing these paths even without a full sandbox
	Background      bool     // shared host: background priority
	Production      bool     // internal: give this production tree a core-scheduling cookie
	Share           int      // of the processors and disk, see Share; zero is the least
	DiscardOutput   bool     `json:"discard_output,omitempty"` // drain payload output without recording or relaying it
	StreamLogsOnly  bool     // private installer output goes to Logs without a recovery spool
	Logs            io.Writer

	PrivateData  bool        // do not share command or access history with a lender
	PlainPayload bool        // native payload, eligible for a dedicated job user on macOS
	Collects     []string    // what the worker will want from the work folder afterwards
	InputPaths   []string    // verified local shared inputs and snapshots
	Save         string      // folder where the whole job may be saved, and may be waiting; "" if that isn't allowed
	LogAt        int64       // what Logs held already
	Eval         *EvalInputs // private launch evidence for a directly executed eval sidecar
	// Record, when set, makes the tree's custody durable. Start calls it once
	// the tree's supervisor exists and before any job process runs; the job
	// runs only after it returns nil, and an error ends the tree and Start.
	Record func(Custody) error `json:"-"`
	// AuthorizeStart, when set, guards recording and releasing the suspended
	// supervisor as one handoff. Preparation and teardown run outside it.
	AuthorizeStart func(func() error) error `json:"-"`
	// StartBefore, when set, is read as the supervisor is released. It gives
	// the reading of SinceBoot from which the command may no longer begin, and
	// the launcher checks it right before the first process of the job.
	// Any reading is a limit, including 0 and below. Only nil sets none.
	StartBefore func() *time.Duration `json:"-"`
	// Observe makes a suspended local supervisor available to the memory
	// sampler before Record. It conveys no authority to run the command.
	Observe func(Process) `json:"-"`
	// EnvironmentStatus reports the runner's disposable launch views and
	// explains when a writable npm view was unavailable.
	EnvironmentStatus func(EnvironmentView) `json:"-"`
}

// ReleaseSupervisor makes custody durable before giving the supervisor
// permission to run a job. Pass nil when the transport sends authorization
// separately after the custody write. A refused handoff leaves it to the
// caller to stop the supervisor.
func (s ProcessSpec) ReleaseSupervisor(c Custody, release func() error) error {
	handoff := func() error {
		if s.Record != nil {
			if err := s.Record(c); err != nil {
				return err
			}
		}
		if release != nil {
			return release()
		}
		return nil
	}
	if s.AuthorizeStart != nil {
		return s.AuthorizeStart(handoff)
	}
	return handoff()
}

// StartDeadline is StartBefore's reading, or nil without a limit.
func (s ProcessSpec) StartDeadline() *time.Duration {
	if s.StartBefore == nil {
		return nil
	}
	return s.StartBefore()
}

// OverlayStage selects a one-use attachment of the attempt's environment view.
type OverlayStage uint8

const (
	OverlayMain OverlayStage = iota
	OverlaySetup
	OverlayQualification
	OverlayStageCount
)

// ImageCopiesDir is inside the project wheel cache, which sibling jobs cannot see.
const ImageCopiesDir = "launch-copies"

// EnvironmentOverlay mounts a verified image at its published path inside
// the attempt namespace. Root owns the disposable upper and work directories.
// The Linux runtime keeps one mount alive through detached attachments and
// leases the attempt directory until preparation hands off custody. Outputs,
// checkpoints and kept files have separate attempt paths.
type EnvironmentOverlay struct {
	Image       string
	Root        string
	MemoryUpper bool                        `json:"memory_upper,omitempty"`
	Mounts      [OverlayStageCount]*os.File `json:"-"`
	Lease       *os.File                    `json:"-"`
}

func (v EnvironmentOverlay) Close() {
	for _, mount := range v.Mounts {
		if mount != nil {
			_ = mount.Close()
		}
	}
	if v.Lease != nil {
		_ = v.Lease.Close()
	}
}

type AttemptDirs struct {
	Root       string
	Work       string
	Tmp        string
	Checkpoint string
	Scratch    string
}

type Process interface {
	Ref() AttemptRef
	Custody() Custody // durable record for Adopt
	Done() <-chan Exit
	Terminate() error // SIGTERM the group (save point)
	Kill() error      // SIGKILL the whole tree, exact
	// Background changes the priority alone. Processes that
	// keep up to this many cores busy stay as they are, where they can be told
	// apart.
	Background(on bool, keep float64) error
	Reading() (AttemptReading, error) // memory v2 counting rule, this platform
	Started() (time.Time, bool)       // when the main command itself began (after any sidecars were ready); false until it has
}

type Custody struct {
	Ref    AttemptRef  `json:"ref"`
	Leader int         `json:"leader"`
	Birth  string      `json:"birth"` // process start identity; guards PID reuse
	Group  string      `json:"group"` // cgroup path or process-group id
	Dirs   AttemptDirs `json:"dirs"`
	Eval   bool        `json:"eval,omitempty"` // supervisor owns a protected eval receipt path
}

type Exit struct {
	Code           int
	Signaled       bool
	OOM            bool      // killed by the kernel or sampled memory enforcement
	MemoryLimitHit bool      // the attempt's own cap caused the kill
	DiskFull       bool      // supervisor setup could not allocate disk space
	RAMPeak        uint64    // the kernel's high-water of the tree's RAM charge at exit, page cache included (cgroup memory.peak), or the reading that crossed a cap Mycelium enforces; 0 where neither exists
	PutAway        bool      // the command didn't end: its worker asked for it to be saved whole, and it is
	Cause          *Cause    // set when Mycelium, not the command, ended the tree (launcher or sidecar failure), or lost its exit
	At             time.Time // the supervisor reported the tree's exit
	MainAt         time.Time `json:",omitzero"` // main was observed exited before draining sidecars
}

// CauseExitUnknown is the host-class cause of an exit no record holds: the
// tree is gone and Mycelium lost how it ended. The job is requeued without
// blame and its attempt files are kept (spec §4.4 step 6).
const CauseExitUnknown = "exit_unknown"

// CauseOutputUnreadable is the host-class cause of an attempt whose outputs
// the machine could not read.
const CauseOutputUnreadable = "output_unreadable"

// CauseGPUServerLost is the host-class cause of an attempt whose GPU server
// ended first. Its GPU work fails or never returns.
const CauseGPUServerLost = "gpu_server_lost"

// MemoryPeriod is memory v2's detection period on a pool the kernel doesn't
// contain: how often the worker reads memory for the immediate stop (R4)
// while an attempt runs, and the period in keep's stop term. The check-in
// period (1 to 5 s) is too slow for it: at 12 GiB/s of model-load growth,
// 5 s is 60 GiB the stop term would have to keep free.
const MemoryPeriod = 200 * time.Millisecond

// Prober reads the machine (package probe). Fake inventory for myce dev.
type Prober interface {
	Inventory(ctx context.Context) (Inventory, error)
	// Sample reads memory first and hands it to memory at once, exactly as
	// Memory would return it. The slower host readings follow and can block
	// while the caller reads memory again. A failed memory reading returns
	// its error without the call.
	Sample(ctx context.Context, attempts []Process, memory func(Sample)) (Sample, error)
	// Memory is the memory part of a sample: each attempt's reading and the
	// pools with keep. The worker takes it alone every MemoryPeriod while an
	// attempt runs beside a pool the kernel doesn't contain. Reading memory
	// consumes the host's pressure event, so callers take one at a time.
	Memory(ctx context.Context, attempts []Process) (Sample, error)
	Signals() <-chan HostSignal
	// AllowSleep lets an announced sleep proceed once the worker has sent
	// its notice (macOS holds sleep up to 30 s for it).
	AllowSleep()
	// DropCache drops the clean file cache that a sample's ReleasableBytes
	// counts. It is part of the port so that a wrapper can't lose it.
	DropCache(ctx context.Context) error
}

// ExitCPUProber takes a CPU-only interval separately from the full sample.
type ExitCPUProber interface {
	CPUAfterExit(context.Context) (CPUInterval, error)
}

type HostSignal string

const (
	SignalOwnerReturned HostSignal = "owner_returned"
	SignalOwnerAway     HostSignal = "owner_away"
	SignalSleepSoon     HostSignal = "sleep_soon"
	SignalWoke          HostSignal = "woke"
	SignalInventory     HostSignal = "inventory_changed"
)

// ---- Environments and extensions: package env --------------------------

// Environments builds and verifies locked environments per machine and
// runs derived qualification. Shared GPU recipes build before a grant.
type Environments interface {
	Prepare(ctx context.Context, r EnvRequest) (Activation, error) // caller releases Activation.HeldKeys, including on error
	Release(keys ...string)
	RecoverBuilds(ctx context.Context)         // clear unfinished image builds in the background
	HoldRecovered(publicKeys ...string) func() // protect paths a recovered attempt may still open
	PruneRetired(ctx context.Context) error
	Ready(inv Inventory) []string           // keys present and current check verdicts
	AttemptFailures(inv Inventory) []string // in-memory negative verdicts only, no disk access
	Evictable
}

type EnvRequest struct {
	Lent                    bool                   // read in place by a guest elsewhere, which keeps its own writes
	SharedHost              bool                   // also lower the priority of staging and view helpers
	Share                   int                    // that of the work this build serves
	ExtensionCache          string                 // private runtime setup cache when using attempt-owned views
	SidecarRecipes          []EnvironmentRecipe    // keys selected by placement for the named sidecar environments
	Isolation               string                 // confinement used for the optional environment view
	ViewRoot                string                 // try a copy-on-write activation here for an ephemeral attempt
	ViewLeaseRoot           string                 // attempt directory held against crash cleanup while a view is open
	ViewFailed              func(reason string)    // report a host failure preparing a view or fallback copy
	ImageCopyRoot           string                 // attempt's directory within the masked project wheel cache
	ResetImageCopies        func() error           // clear previous copies once before the first replacement
	ForceImageCopy          bool                   // retry a launch whose prepared overlay could not attach
	RecordPublicEnvironment func(key string) error // journal retention before writing shared artifacts
	RecordReusedImageView   func(key string) error // journal a view of an existing image during preparation
	CacheOnly               bool                   // refuse a missing recipe rather than building it
	BuildPhase              func(string)           // fixed phase names only, never installer arguments
	BuildRunning            func(bool)             // marks actual installer execution for background start-window accounting
	BuildReceipt            func() string          // eligible background receipt to publish with the completed marker
	BuildRegistryWait       func(bool)             // reports a confirmed upstream server outage while replaying an installer step
	BackgroundRAM           uint64                 // run a recipe only, in background priority, with this RAM limit
	AttemptOnly             bool                   // all package, image and extension paths belong to PrivateRoot
	PrivateRoot             string                 // attempt-owned environments, downloads, extension setup and checks
	Recipe                  EnvironmentRecipe
	Target                  ExecutionTarget
	Form                    *Form // Extension's variant for Form.From, rebuilt for Target
	Extension               *Extension
	Check                   bool                      // run the variant's check (qualification) after building
	Recheck                 bool                      // run the check even when a passed one is recorded (an extension check job)
	CheckTimeout            time.Duration             // bounds the check command itself; 0 = none
	NoGPUServer             bool                      // run the check without a GPU server, as its job would
	QualificationRoot       string                    // attempt-owned work and custody for a supervised check
	PrepareStep             func(*ProcessSpec) func() // install release checks and return cleanup for this step
	OOMScoreAdj             int
	Devices                 []Device // only these cards (#2832)
	HostFingerprint         string   // a CPU variant's check requalifies when it changes
	Args                    []string // an extension's job arguments
	PrivateOutput           bool     // installer diagnostics stay in memory; discard setup and qualification output
	Logs                    io.Writer
	// JobEnv is the launching attempt's environment around an activation,
	// as its command gets it (procenv.Attempt). Only a check job keeps its
	// MYCE_INPUT_* data. The check runs in it with the MYCE_CHECK_*
	// variables on top, as r6.77 ran it (#2909).
	JobEnv func(Activation) map[string]string
}

// Spare says whether r prepares an environment that no production job waits
// for, ahead of its job or at its launch.
func (r EnvRequest) Spare() bool {
	return r.Share < Share("production", "low")
}

type Activation struct {
	Overlay         *EnvironmentOverlay
	SidecarOverlays []EnvironmentOverlay
	ImageCopies     []string // writable launch copies in the masked project wheel cache
	SidecarRoots    []string
	ExtensionRoot   string           // materialized extension bundle
	View            *EnvironmentView // copy-on-write view of a verified wheel image
	ViewReason      string           // why ordinary preparation was used
	ViewStartFailed bool             // a prep process could not attach its view; release the held keys even on error
	Key             string
	Env             map[string]string // PATH and variables the environment adds
	Dir             string
	Lent            bool          // Dir is on the machine the lane borrows from
	Loan            string        // donor loan for the launched process
	Build           time.Duration // measured; feeds the setup estimate
	HeldKeys        []string      // shared cache or donor holds acquired by this Prepare, one key per hold
	// Extension work only: the variant's main command and sidecars with
	// every placeholder resolved and the job's arguments appended.
	Command  []string
	Sidecars []Sidecar
}

// CloseViews releases unused attachments once launch has taken its own.
func (a Activation) CloseViews() {
	if a.Overlay != nil {
		a.Overlay.Close()
	}
	for _, view := range a.SidecarOverlays {
		view.Close()
	}
}

// AdviceFunc answers POST /api/resolve and POST /api/portability from the
// request body and a View. Package env implements both with the r6.77 JSON
// shapes; package api only decodes nothing and passes the body through.
type AdviceFunc func(ctx context.Context, body []byte, v View) (any, error)

// VariantCompiler turns a submitted spec (and its extension) into variants.
// Package env implements it; core calls it when it builds a snapshot and
// when it validates a submission.
type VariantCompiler func(s Spec, e *Extension) ([]Variant, error)

// ---- Authoring: package author, called by package cli ------------------

// Submission is a lowered, ready-to-send job plus the local files it needs.
type Submission struct {
	Spec        Spec
	Extension   *Extension        // a variant entry's frozen extension, registered before submit
	LocalInputs map[string]string // destination -> local path, uploaded before submit
	Source      string            // path of a frozen source bundle to upload, or ""
	Receipt     string            // .mycelium/receipts path to record the job ID and key

	LeftUntracked  bool   `json:"-"` // the current snapshot left new files behind
	CredentialNote string `json:"-"` // local advice about omitted credentials
}

type Overrides struct {
	Platform    *string
	OS          string
	OSReason    string
	Project     *string
	Name        *string
	Outputs     []string
	JobPriority string
	Preemptible bool
	Class       *string
	Deadline    *string
	Supersedes  *string
	Key         string
	Args        []string
	Inputs      map[string]string

	RequireOSReason bool
	NoToolHints     bool
}

// FileSweep is the two-stage retention interface for a single writer.
type FileSweep interface {
	// CondemnFiles fences expired files held by no live or retained job,
	// checkpoint or extension. While fenced, references to them must retry.
	CondemnFiles(ctx context.Context, before time.Time) ([]FileRef, error)
	// FinishFileSweep drops index rows for successful unlinks and ends the
	// condemnation. Rows for failed unlinks survive for the next sweep.
	FinishFileSweep(ctx context.Context, removed []FileRef) error
}

// Confirm waits until what q decided so far can no longer be lost. Call it
// before anything outside the queue that can't be taken back.
func Confirm(q any) error {
	if c, ok := q.(interface{ Confirm() error }); ok {
		return c.Confirm()
	}
	return nil
}
