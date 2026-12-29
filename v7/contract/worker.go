package contract

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// The v7 worker protocol. Every request carries the header
// WorkerProtocolHeader: WorkerProtocol; anything else gets HTTP 426. There
// is no launch-authorization round trip: a start directive is committed
// before the reply, re-sent until a check-in reports the attempt, and the
// worker de-duplicates by AttemptRef.

const (
	CodeMachineSessionConflict = "machine_session_conflict"
	CodeMachineCustodyMissing  = "machine_custody_missing"
)

const (
	WorkerProtocolHeader  = "X-Myce-Worker-Protocol"
	CheckinDeliveryHeader = "X-Myce-Checkin-Delivery"
	WorkerProtocol        = "v7"
	ControlBytes          = 64 << 10
	// Reserve space in both directions for the transport and binding.
	ControlFraming = 4 << 10
	// Auxiliary structured reports have their own decoder budget. Launch
	// files use the streaming manifest format and do not count toward it.
	WorkerEvidenceLimit = 2 << 20
)

// Checkin is POST /api/workers/checkin, sent every Period and on any change.
type Checkin struct {
	TerminalGeneration string            `json:"-"`
	DeliverySession    string            `json:"-"` // worker process sending this HTTP exchange
	DeliveryNumber     uint64            `json:"-"` // increasing within the sending process
	Demand             *DemandProof      `json:"demand,omitempty"`
	BuildTimes         []BuildTime       `json:"build_times,omitempty"`
	Progress           []AttemptProgress `json:"progress,omitempty"`
	Evidence           *WorkerVersion    `json:"evidence,omitempty"`
	Incomplete         bool              `json:"incomplete,omitempty"`
	ControlBytes       int               `json:"control_bytes,omitempty"`
	Staged             []LaunchVersion   `json:"staged,omitempty"`
	// Frozen holds the original round across a worker upgrade. Transport adds
	// the retry flag without interpreting any of the inventory fields again.
	Frozen          json.RawMessage `json:"-"`
	Round           uint64          `json:"round,omitempty"`            // replicated queue, increasing within this session
	Retry           bool            `json:"retry,omitempty"`            // retransmission of the same round, capacity is stale
	Machine         string          `json:"machine"`                    // stable host ID
	Session         string          `json:"session"`                    // new on every worker process start
	PreviousSession string          `json:"previous_session,omitempty"` // set after a restart that adopted attempts
	Ledger          string          `json:"ledger,omitempty"`           // identity of the complete on-disk custody inventory
	LedgerComplete  bool            `json:"ledger_complete,omitempty"`  // inventory can prove omission in this check-in
	Version         string          `json:"version"`
	Inventory       *Inventory      `json:"inventory,omitempty"`      // sent when changed and on the first check-in
	Sample          Sample          `json:"sample"`                   // taken before Attempts are read: the queue holds a report of no start true as of Sample.At
	Ready           []string        `json:"ready,omitempty"`          // prepared environment keys, qualified and failed variant keys
	Cached          []string        `json:"cached,omitempty"`         // input cache keys
	Attempts        []AttemptReport `json:"attempts"`                 // every attempt this worker holds, including released ones not yet acknowledged
	NeededVersion   string          `json:"needed_version,omitempty"` // the CheckinReply.Needed this worker protects

	SetupPermits       int                               `json:"setup_permits,omitempty"`
	Prewarm            bool                              `json:"prewarm,omitempty"` // understands GPU environment preparation
	ParallelBuilds     bool                              `json:"parallel_builds,omitempty"`
	BuildCleanup       bool                              `json:"build_cleanup,omitempty"` // waiting for an isolated installer to exit
	SupportsSharedHost bool                              `json:"supports_shared_host,omitempty"`
	BuildRAM           uint64                            `json:"build_ram,omitempty"`           // held by canceled installers that have not exited
	PrewarmReceipts    bool                              `json:"prewarm_receipts,omitempty"`    // reports the build request and typed failure
	PublicEnvironments bool                              `json:"public_environments,omitempty"` // can retain read-only public environments for ephemeral jobs
	Environments       map[string]EnvironmentPreparation `json:"environments,omitempty"`        // active and failed builds by recipe key
	PreparationLog     *PreparationLog                   `json:"preparation_log,omitempty"`     // one failed build's output, private to its receipt's job logs, never a planner input
	BuildStaging       map[string]uint64                 `json:"build_staging"`                 // measured build sizes by recipe key; absent on older workers
}

// CheckinWire preserves the frozen JSON object, including fields which
// changed between the worker that sent it and the one resolving its receipt.
func (c Checkin) CheckinWire() ([]byte, error) {
	if len(c.Frozen) == 0 {
		return json.Marshal(c)
	}
	body := c.Frozen
	if !c.Retry {
		return body, nil
	}
	if len(body) < 3 || body[0] != '{' || body[len(body)-1] != '}' {
		return nil, errors.New("worker: malformed frozen inventory")
	}
	result := make([]byte, 0, len(body)+len(`,"retry":true`))
	result = append(result, body[:len(body)-1]...)
	return append(result, `,"retry":true}`...), nil
}

// WorkerVersion binds a separately transferred object by content.
type WorkerVersion struct {
	Digest string `json:"digest"`
	Bytes  int64  `json:"bytes"`
}

func VersionOf(data []byte) WorkerVersion {
	digest := sha256.Sum256(data)
	return WorkerVersion{Digest: hex.EncodeToString(digest[:]), Bytes: int64(len(data))}
}

// WorkerEvidence deliberately has neither a round nor a sample. The queue
// can use it only through a check-in from the same machine and ledger.
type WorkerEvidence struct {
	StagingRoot    *WorkerVersion                    `json:"staging_root,omitempty"`
	Machine        string                            `json:"machine"`
	Session        string                            `json:"session"`
	Ledger         string                            `json:"ledger"`
	Inventory      *Inventory                        `json:"inventory,omitempty"`
	Ready          []string                          `json:"ready,omitempty"`
	Cached         []string                          `json:"cached,omitempty"`
	Attempts       []AttemptReport                   `json:"attempts"`
	Environments   map[string]EnvironmentPreparation `json:"environments,omitempty"`
	PreparationLog *PreparationLog                   `json:"preparation_log,omitempty"`
	BuildStaging   map[string]uint64                 `json:"build_staging"`
}

// BuildTime indexes the lexically ordered environment keys of the
// referenced upload. AttemptProgress indexes its ordered attempt list.
// Heartbeat measurements must neither invalidate that upload nor be
// reused by a different round.
type BuildTime struct {
	Index   int            `json:"index"`
	Build   *time.Duration `json:"build,omitempty"`
	Cleanup time.Duration  `json:"cleanup,omitempty"`
}

type AttemptProgress struct {
	Index  int            `json:"index"`
	Report ProgressReport `json:"report"`
}

// DetachEvidence leaves all current resource readings on the heartbeat.
func (c *Checkin) DetachEvidence() WorkerEvidence {
	bulk := WorkerEvidence{Machine: c.Machine, Session: c.Session, Ledger: c.Ledger,
		Inventory: c.Inventory, Ready: c.Ready, Cached: c.Cached, Attempts: slices.Clone(c.Attempts),
		Environments:   maps.Clone(c.Environments),
		PreparationLog: c.PreparationLog, BuildStaging: c.BuildStaging}
	for i, key := range slices.Sorted(maps.Keys(bulk.Environments)) {
		env := bulk.Environments[key]
		// A completed build's time is immutable. It belongs with the
		// receipt, outside the bounded live readings on each heartbeat.
		if env.State != EnvironmentReady && env.BuildElapsed != nil || env.CleanupElapsed != 0 {
			c.BuildTimes = append(c.BuildTimes, BuildTime{i, env.BuildElapsed, env.CleanupElapsed})
			env.BuildElapsed, env.CleanupElapsed = nil, 0
			bulk.Environments[key] = env
		}
	}
	for i, r := range bulk.Attempts {
		if r.ApplicationProgress != nil {
			c.Progress = append(c.Progress, AttemptProgress{i, *r.ApplicationProgress})
			bulk.Attempts[i].ApplicationProgress = nil
		}
	}
	c.Inventory, c.Ready, c.Cached, c.Attempts = nil, nil, nil, nil
	c.Environments, c.PreparationLog, c.BuildStaging = nil, nil, nil
	return bulk
}

// CarryEvidence gives a round whose evidence is still in flight the bound
// evidence of its session's last complete round. It serves placement only:
// the round still cannot prove an omission, so custody ignores it.
func (c *Checkin) CarryEvidence(prev Checkin) {
	c.Evidence, c.LedgerComplete, c.Staged = prev.Evidence, prev.LedgerComplete, prev.Staged
	c.BuildTimes, c.Progress = prev.BuildTimes, prev.Progress
	c.Inventory, c.Ready, c.Cached, c.Attempts = prev.Inventory, prev.Ready, prev.Cached, prev.Attempts
	c.Environments, c.BuildStaging = prev.Environments, prev.BuildStaging
}

func (c *Checkin) AttachEvidence(b WorkerEvidence) error {
	if c.Machine != b.Machine || c.Session != b.Session || c.Ledger != b.Ledger || c.Inventory != nil || c.Ready != nil ||
		c.Cached != nil || c.Attempts != nil || c.Environments != nil || c.PreparationLog != nil || c.BuildStaging != nil {
		return errors.New("worker: conflicting evidence")
	}
	if len(c.BuildTimes) != 0 {
		b.Environments = maps.Clone(b.Environments)
		keys := slices.Sorted(maps.Keys(b.Environments))
		last := -1
		for _, entry := range c.BuildTimes {
			if entry.Index <= last || entry.Index >= len(keys) {
				return errors.New("worker: invalid build time index")
			}
			last = entry.Index
			key := keys[last]
			env := b.Environments[key]
			if env.BuildElapsed != nil || env.CleanupElapsed != 0 {
				return errors.New("worker: conflicting build times")
			}
			env.BuildElapsed, env.CleanupElapsed = entry.Build, entry.Cleanup
			b.Environments[key] = env
		}
	}
	if len(c.Progress) != 0 {
		b.Attempts = slices.Clone(b.Attempts)
		last := -1
		for _, entry := range c.Progress {
			if entry.Index <= last || entry.Index >= len(b.Attempts) || b.Attempts[entry.Index].ApplicationProgress != nil {
				return errors.New("worker: invalid progress index")
			}
			last = entry.Index
			b.Attempts[last].ApplicationProgress = &entry.Report
		}
	}
	c.BuildTimes, c.Progress = nil, nil
	c.Inventory, c.Ready, c.Cached, c.Attempts = b.Inventory, b.Ready, b.Cached, b.Attempts
	c.Environments, c.PreparationLog, c.BuildStaging = b.Environments, b.PreparationLog, b.BuildStaging
	return nil
}

// AttemptPhase is where a held attempt is.
type AttemptPhase string

const (
	PhaseStaging    AttemptPhase = "staging"
	PhasePreparing  AttemptPhase = "preparing"  // environment build or qualification check
	PhaseRecovering AttemptPhase = "recovering" // durable custody survives, but the tree could not be adopted or proven gone
	PhaseRunning    AttemptPhase = "running"
	PhaseFrozen     AttemptPhase = "frozen"   // owner returned
	PhaseSaving     AttemptPhase = "saving"   // asked to save and exit
	PhaseExited     AttemptPhase = "exited"   // process tree gone; result not yet acknowledged
	PhaseReleased   AttemptPhase = "released" // devices, memory and processes released exactly
	PhaseRefused    AttemptPhase = "refused"  // never launched; Cause says why
)

// SetupLimit supplies the historical limit when no window is reported.
func SetupLimit(configured int) int {
	if configured == 0 {
		return 2
	}
	return configured
}

const CauseSetupBusy = "setup_busy"

// CauseGuestUnsuited says that a job needs what only a real machine of its kind
// has. The queue keeps it out of guests from then on, and counts no failure.
const CauseGuestUnsuited = "guest_unsuited"

// GuestVersion goes up whenever guests can do more, so that programs they
// could not run before are tried again.
const GuestVersion = 6

// GuestUnsuited is the cause with CauseGuestUnsuited. It names this program's
// version, as the queue's may be another, and so may the worker's: a guest
// stays on the release it was started with.
func GuestUnsuited(operation, reason string) Cause {
	return Cause{Operation: operation, Class: "host", Code: CauseGuestUnsuited, Reason: reason, GuestVersion: GuestVersion}
}

// CauseContactLost hands back a start whose custody write outlasted the
// worker's contact with the queue. The command never began.
const CauseContactLost = "contact_lost"
const CauseImplementationChanged = "implementation_changed"

type AttemptReport struct {
	// This digest travels in bulk evidence, outside the heartbeat budget.
	LaunchProofSHA256 string `json:"launch_proof_sha256,omitempty"`

	RefusedSequence uint64             `json:"refused_sequence,omitempty"` // reading that invalidated the reservation
	Refused         *Refusal           `json:"refused,omitempty"`          // the room it read when disk or RAM ran short
	Ref             AttemptRef         `json:"ref"`
	LiveTree        bool               `json:"live_tree,omitempty"` // the runtime checked its exact process identity
	Phase           AttemptPhase       `json:"phase"`
	SaveProgress    SaveProgress       `json:"save_progress,omitzero"` // advancing checkpoint observations on this stop
	StopKind        StopCause          `json:"stop_kind,omitempty"`
	MemoryAtStop    *MemoryStopReading `json:"memory_at_stop,omitempty"`
	Stopping        bool               `json:"stopping,omitempty"`          // the worker already initiated a stop
	CanMove         string             `json:"can_move,omitempty"`          // MoveProgram, MoveSaves, or "" when stopping it loses its work
	StaysWhy        string             `json:"stays_why,omitempty"`         // why CanMove is ""
	Priority        string             `json:"priority,omitempty"`          // what the running tree is ranked by; "" when that can't change
	RunBeforeReport time.Duration      `json:"run_before_report,omitempty"` // elapsed on the worker clock at check-in
	Started         bool               `json:"started"`                     // the command itself began; the queue reads StartedAt
	StartedAt       *time.Time         `json:"started_at,omitempty"`        // when it began, by the worker's clock: the queue's only evidence of a start, and how it judges a start window
	Cause           *Cause             `json:"cause,omitempty"`
	RefusalLog      []byte             `json:"refusal_log,omitempty"`  // job output committed with a pre-start refusal
	Checkpoint      *FileCheckpoint    `json:"checkpoint,omitempty"`   // newest local generation not yet accepted
	PrivateData     bool               `json:"private_data,omitempty"` // this worker staged all data under the attempt root
	Deletion        *DeletionReceipt   `json:"deletion,omitempty"`
	FilesStay       bool               `json:"files_stay,omitempty"` // its files can't be deleted, though the worker keeps trying
	Held            string             `json:"held,omitempty"`       // the error that keeps an attempt whose processes are gone from finishing here
	EnvironmentView *EnvironmentView   `json:"environment_view,omitempty"`
	// ApplicationProgress is the job's own progress file, as last read.
	ApplicationProgress *ProgressReport `json:"application_progress,omitempty"`
}

// FirstSaveGrace is the existing allowance for a save with no measured duration.
const FirstSaveGrace = 15 * time.Minute

// SidecarStopGrace lets a non-saving command exit after a sidecar fails.
const SidecarStopGrace = 5 * time.Second

// FreezeTime is how long a program that holds so much RAM stands still to be
// put away and brought back: freezing and thawing it, and packing its memory.
// Both were measured between a Mac and a Linux machine and hardly depend on
// either. A frozen program gets FirstSaveGrace before it is ended, so that a
// slow disk costs no work, but after FreezeTime it is late.
func FreezeTime(ram uint64) time.Duration {
	return 4*time.Second + time.Duration(float64(ram)/(1<<30)*3*float64(time.Second))
}

// SaveProgress pairs the last published generation with work on its successor.
type SaveProgress struct {
	Generation int64  `json:"generation"`
	Written    uint64 `json:"written"`
	Hashed     uint64 `json:"hashed"`
}

func (p SaveProgress) Advanced(prior SaveProgress) bool {
	return p.Generation > prior.Generation || p.Generation == prior.Generation &&
		(p.Written > prior.Written || p.Hashed > prior.Hashed)
}

func (p SaveProgress) Merge(next SaveProgress) SaveProgress {
	switch {
	case next.Generation > p.Generation:
		return next
	case next.Generation == p.Generation:
		p.Written = max(p.Written, next.Written)
		p.Hashed = max(p.Hashed, next.Hashed)
	}
	return p
}

// ProgressReport is a valid MYCE_PROGRESS_FILE as the worker read it
// (r6.77's shape). UpdatedAt is the file's modification time and AgeSeconds
// its age by the worker's clock when the report was sent: the application's
// own timestamps are never trusted, and worker and queue clocks need not agree.
type ProgressReport struct {
	Completed      float64   `json:"completed"`
	Total          float64   `json:"total"`
	Unit           string    `json:"unit"`
	StageIndex     *int      `json:"stage_index,omitempty"`
	StageCount     *int      `json:"stage_count,omitempty"`
	TotalWorkKnown bool      `json:"total_work_known"`
	UpdatedAt      time.Time `json:"updated_at"`
	AgeSeconds     float64   `json:"age_seconds"`
}

var (
	// ErrPublicViewUnavailable lets the worker use its ordinary preparation
	// path when an attempt cannot clone or has no verified image ready.
	ErrPublicViewUnavailable  = errors.New("copy-on-write environment view unavailable")
	ErrImageCopyUnavailable   = errors.New("protected environment copy unavailable at launch")
	ErrPublicEnvironment      = errors.New("environment is ineligible for verified wheel preparation")
	ErrPublicEnvironmentBuild = errors.New("verified wheel preparation failed")
)

const (
	RetainedPublicEnvironment  = "public_package_environment"
	RetainedPublicDownloads    = "public_package_downloads"
	RetainedProjectEnvironment = "project_package_environment"
	RetainedSharedModels       = "shared_model_snapshots"
)

// EnvironmentView describes a copy-on-write activation or why it was skipped.
type EnvironmentView struct {
	Method          string        `json:"method,omitempty"`
	Duration        time.Duration `json:"duration,omitempty"`
	Reason          string        `json:"reason,omitempty"`
	TemporaryMethod string        `json:"temporary_method,omitempty"`
	TemporaryReason string        `json:"temporary_reason,omitempty"`
	NPMReason       string        `json:"npm_reason,omitempty"`
	NodePreparation string        `json:"node_preparation,omitempty"`
}

// DeletionReceipt confirms removal of an attempt's local files and data-bearing
// custody record, or that the queue's grant and ledger records show nothing held.
// For the latter, At is the recorded end of the grant.
type DeletionReceipt struct {
	Machine              string           `json:"machine"`
	At                   time.Time        `json:"at"`
	NothingHeld          bool             `json:"nothing_held,omitempty"`
	Removed              []string         `json:"removed"`
	Retained             []string         `json:"retained,omitempty"`              // verified package caches outside the attempt's custody
	RetainedArtifacts    []string         `json:"retained_artifacts,omitempty"`    // cache identities, without worker paths
	IsolatedEnvironments []string         `json:"isolated_environments,omitempty"` // retained image digests built without access to attempts
	EnvironmentView      *EnvironmentView `json:"environment_view,omitempty"`
	Verified             bool             `json:"verified"`
}

// TerminalGeneration binds a fenced cluster to the verified standalone
// export. A sealed generation retains the final term and round fences.
type TerminalGeneration struct {
	Cluster    string   `json:"cluster"`
	Term       uint64   `json:"term"`
	Index      uint64   `json:"index"`
	Sequence   uint64   `json:"sequence"`
	Root       [32]byte `json:"root"`
	Generation string   `json:"generation"`
}

// QueueCluster is learned from the authenticated queue before the first
// numbered round and pinned alongside the worker's custody ledger.
type QueueCluster struct {
	Cluster string            `json:"cluster"`
	SealKey ed25519.PublicKey `json:"seal_key"`
}

func (c QueueCluster) Valid() bool {
	id, err := hex.DecodeString(c.Cluster)
	return err == nil && len(id) == 16 && len(c.SealKey) == ed25519.PublicKeySize
}

const TerminalGenerationHeader = "X-Myce-Generation"
const CodeClusterRequired = "cluster_required"

type TerminalSeal struct {
	TerminalGeneration
	Signature []byte `json:"signature"`
}

func (g TerminalGeneration) SigningBytes() []byte {
	data, _ := json.Marshal(g)
	return append([]byte("mycelium/terminal-generation/v1\x00"), data...)
}

func (s TerminalSeal) Valid(key ed25519.PublicKey, cluster string, highest uint64) bool {
	return len(key) == ed25519.PublicKeySize && s.Cluster == cluster && s.Cluster != "" &&
		s.Index != 0 && s.Term != 0 && s.Term >= highest && s.Generation != "" && s.Root != [32]byte{} &&
		ed25519.Verify(key, s.SigningBytes(), s.Signature)
}

// QueueMove ends a replicated queue. Cluster signs it once, at the last
// term it served; every machine then continues with Queue, which numbers no
// rounds.
type QueueMove struct {
	Cluster   string `json:"cluster"`
	Term      uint64 `json:"term"`
	Queue     string `json:"queue"`
	Signature []byte `json:"signature"`
}

func (m QueueMove) SigningBytes() []byte {
	m.Signature = nil
	data, _ := json.Marshal(m)
	return append([]byte("mycelium/queue-move/v1\x00"), data...)
}

// Valid accepts only the pinned cluster's own word, and never from before a
// term this worker has already followed.
func (m QueueMove) Valid(key ed25519.PublicKey, cluster string, highest uint64) bool {
	return len(key) == ed25519.PublicKeySize && m.Cluster == cluster && m.Cluster != "" &&
		m.Queue != "" && m.Term != 0 && m.Term >= highest && ed25519.Verify(key, m.SigningBytes(), m.Signature)
}

// QueueMoveRecord is the queue.move setting. The queue checks its own copy
// with SealKey; workers check theirs with the key they pinned.
type QueueMoveRecord struct {
	QueueMove
	SealKey ed25519.PublicKey `json:"seal_key"`
}

// QueueID is how a move and QueueHeader write a queue's own number.
func QueueID(id uint64) string { return fmt.Sprintf("%016x", id) }

// QueueHeader names a queue in both directions. A moved worker sends the
// queue it moved to and accepts no answer from another.
const QueueHeader = "X-Myce-Queue"

// SeatsHeader lists, on every reply, the addresses of the machines that hold
// the queue. Any of them may run it next.
const SeatsHeader = "X-Myce-Queue-Seats"

// QueueMoved answers a numbered round after the move. Session is the one the
// queue holds for this machine: the round it never confirmed either
// committed there or did not.
type QueueMoved struct {
	QueueMove
	Session string `json:"session,omitempty"`
}

// CheckinBinding identifies the outstanding inventory a replicated reply
// belongs to. A replay acknowledges reconciliation without issuing actions.
type CheckinBinding struct {
	Generation string `json:"generation,omitempty"`
	Cluster    string `json:"cluster"`
	Term       uint64 `json:"term"`
	Machine    string `json:"machine"`
	Ledger     string `json:"ledger"`
	Session    string `json:"session"`
	Round      uint64 `json:"round"`
	Replayed   bool   `json:"replayed,omitempty"`
}

// WorkerSession addresses an optional early check-in. A hint carries no
// work, does not renew custody and never replaces a scheduled check-in.
type WorkerSession struct {
	Machine string `json:"machine"`
	Session string `json:"session"`
}

// CheckinHintWait is short, because a machine that doesn't come back for the
// next hint is one that is cut off or dead.
const CheckinHintWait = 2 * time.Second

// CheckinHints is transient, outside both the ledger and frozen replies.
type CheckinHints interface {
	WatchCheckin(WorkerSession) (<-chan struct{}, func())
	WakeCheckin(WorkerSession)
}

// PrefetchRequest binds a speculative read to the worker selected by the queue.
type PrefetchRequest struct {
	Machine string `json:"machine"`
	Session string `json:"session"`
	Ledger  string `json:"ledger"`
	Job     string `json:"job"`
}

// PrefetchInputs contains only the cacheable part of a launch.
type PrefetchInputs struct {
	// Older queues omit this permission. Require a public, ungated listing then.
	AllowGatedModels bool                     `json:"allow_gated_models,omitempty"`
	Inputs           FileManifest             `json:"inputs,omitempty"`
	Source           *FileRef                 `json:"source,omitempty"`
	SharedInputs     map[string]SharedInput   `json:"shared_inputs,omitempty"`
	Models           map[string]ModelSnapshot `json:"model_snapshots,omitempty"`
}

type PrefetchSource interface {
	FetchPrefetch(context.Context, PrefetchRequest) (PrefetchInputs, error)
}

// CheckinReply carries directives. Directives are idempotent by Ref.
type CheckinReply struct {
	Demand         *DemandVersion  `json:"demand,omitempty"`
	Details        *WorkerVersion  `json:"details,omitempty"`
	Offers         []LaunchVersion `json:"offers,omitempty"`
	Seal           *TerminalSeal   `json:"seal,omitempty"`
	Moved          *QueueMoved     `json:"moved,omitempty"`            // the only field set when present
	NoRetainedData bool            `json:"no_retained_data,omitempty"` // effective host policy, including a live shared profile

	Binding        *CheckinBinding   `json:"binding,omitempty"`
	ReleaseAcks    []AttemptRef      `json:"release_acks,omitempty"`   // exact releases committed by the queue
	CustodyProofs  bool              `json:"custody_proofs,omitempty"` // supports LiveTree and release receipts
	DeletionAcks   []AttemptRef      `json:"deletion_acks,omitempty"`
	Directives     []Directive       `json:"directives"`
	Counts         []Sized           `json:"counts,omitempty"`  // running attempts that count for less than their grant, so that its worker counts them alike
	Period         time.Duration     `json:"period"`            // next check-in, measured from queue load
	Off            string            `json:"off,omitempty"`     // host maintenance reason
	Leaving        bool              `json:"leaving,omitempty"` // myce leave: the worker exits once it holds nothing
	Release        *ReleaseTarget    `json:"release,omitempty"`
	Stale          []AttemptRef      `json:"stale,omitempty"`           // reported attempts the queue does not own: stop and clean
	Needed         map[string]string `json:"needed,omitempty"`          // protected cache key -> highest class or extension
	NeededVersion  string            `json:"needed_version,omitempty"`  // names Needed, which is left out when the worker already has it
	Prefetch       string            `json:"prefetch,omitempty"`        // a waiting job expected here, or a running one and the number of its copy: stage its inputs now (#3378)
	DiskNeed       map[string]uint64 `json:"disk_need,omitempty"`       // volume ID -> room wanted in the storage reservation
	ProductionDisk map[string]uint64 `json:"production_disk,omitempty"` // the same, for waiting production: it may take files that production reads
	Tools          []string          `json:"tools,omitempty"`           // every needs.tools name of live jobs; the worker reports checked and found names in inventory

	// QueueRelease is the release the answering queue runs. QueueReplaced: its
	// file has changed since it started, so it has yet to prove the new one. A
	// queue with other members always says so: theirs may have changed.
	QueueRelease  string `json:"queue_release,omitempty"`
	QueueReplaced bool   `json:"queue_replaced,omitempty"`

	// Release the reported builder or retry only for this exact preparation.
	ReleasePreparations map[string]string  `json:"release_preparations,omitempty"`
	PrepareKey          string             `json:"prepare_key,omitempty"`         // the next environment to build beside those under way
	PrepareInstead      string             `json:"prepare_instead,omitempty"`     // the build that gives up its room to PrepareKey
	PrepareID           string             `json:"prepare_id,omitempty"`          // durable request which the worker echoes
	PrepareLogs         bool               `json:"prepare_logs,omitempty"`        // a job on this receipt accepts logs
	PrepareDiskWeight   int                `json:"prepare_disk_weight,omitempty"` // the selected job's Share
	BuildShares         map[string]int     `json:"build_shares,omitempty"`        // builds under way whose lead job now has another Share
	Recipe              *EnvironmentRecipe `json:"recipe,omitempty"`              // omitted when the worker already holds PrepareKey
}

// WorkerDetails can be fetched ahead of the next check-in. A start,
// stop, release or preparation order always comes from a bound reply.
type WorkerDetails struct {
	ParityGeneration    uint64             `json:"parity_generation,omitempty"`
	PolicyRevision      uint64             `json:"policy_revision,omitempty"` // plan that authorized the deferred recipe
	ReleasePreparations map[string]string  `json:"release_preparations,omitempty"`
	Machine             string             `json:"machine"`
	Session             string             `json:"session"`
	Ledger              string             `json:"ledger"`
	DiskNeed            map[string]uint64  `json:"disk_need,omitempty"`
	ProductionDisk      map[string]uint64  `json:"production_disk,omitempty"`
	Tools               []string           `json:"tools,omitempty"`
	Recipe              *EnvironmentRecipe `json:"recipe,omitempty"`
}

func (r CheckinReply) FitsControl() bool {
	raw, err := json.Marshal(r)
	return err == nil && len(raw)+ControlFraming <= ControlBytes
}

// PreparationLog travels separately because EnvironmentPreparation also
// appears in shared status and can outlive the receipt that produced it.
// PreparationLogTailLimit bounds the diagnostic output retained from a setup command.
const PreparationLogTailLimit = 4096

type PreparationLog struct {
	PrepareID string `json:"prepare_id"`
	Tail      string `json:"tail"`
}

type EnvironmentPreparation struct {
	Machine        string         `json:"machine,omitempty"`
	State          string         `json:"state"`
	Detail         string         `json:"detail,omitempty"`
	RetryAt        *time.Time     `json:"retry_at,omitempty"`
	RetryDisk      *BuildDiskWait `json:"retry_disk,omitempty"`
	CleanupRAM     uint64         `json:"cleanup_ram,omitempty"`     // already charged to the attempt grant
	CleanupElapsed time.Duration  `json:"cleanup_elapsed,omitempty"` // time waiting for installer stop and exit on the worker
	BuildElapsed   *time.Duration `json:"build_elapsed,omitempty"`   // worker elapsed time on this build receipt
	RegistryWait   bool           `json:"registry_wait,omitempty"`
	PrepareID      string         `json:"prepare_id,omitempty"` // request that produced the reported build
	Cause          *Cause         `json:"cause,omitempty"`      // absent for resource waits
	RetryRAM       *BuildRAMWait  `json:"retry_ram,omitempty"`
	ShortRAM       uint64         `json:"short_ram,omitempty"` // room this build needs more than. Of one under way, the most it ran short with
	HeldRAM        uint64         `json:"held_ram,omitempty"`  // by a build under way
	Share          int            `json:"share,omitempty"`     // of a build under way
}

// BuildDiskWait records the cache-volume reading at an allocation refusal.
type BuildDiskWait struct {
	At   time.Time `json:"at"`
	Room uint64    `json:"room"`
}

func (s Sample) BuildDiskReading() BuildDiskWait {
	reading := BuildDiskWait{At: cmp.Or(s.DiskAt, s.At)}
	for _, v := range s.Disk {
		if v.CacheRoot {
			reading.Room = v.RoomBytes
			for _, write := range v.Writes {
				reading.Room -= min(reading.Room, write.Remaining)
			}
			break
		}
	}
	return reading
}

func (r *BuildDiskWait) Waiting(sample Sample) bool {
	current := sample.BuildDiskReading()
	return sample.DiskStale || !current.At.After(r.At) || current.Room <= r.Room
}

func (p EnvironmentPreparation) WaitingToRetry(now time.Time, sample Sample) bool {
	if p.RetryRAM != nil {
		// Uncommitted builder RAM cannot exceed the pool's usable room.
		// Admission also subtracts the reservations held on that worker.
		if room := sample.UsableRAM(); room == 0 || p.WaitingForBuildRAM(sample, room) {
			return true
		}
	}
	if p.RetryDisk != nil {
		return p.RetryDisk.Waiting(sample)
	}
	return p.Cause.BuildRepairDetail() != "" || p.RetryAt != nil && now.Before(*p.RetryAt)
}

// PackagesRefused reports an installer's verdict on the job's own packages,
// for this platform or for any. Installing them again here can't help.
func (c *Cause) PackagesRefused() bool {
	return c != nil && c.Code == CauseEnvironmentBuildFailed &&
		(c.DetailCode == BuildDiagnosticPlatform || c.DetailCode == BuildDiagnosticUnsolvable)
}

// BuildRepairDetail describes a background failure requiring repair. Repeating the
// build in the same worker session has no evidence of improvement.
func (c *Cause) BuildRepairDetail() string {
	if c == nil || c.Code != CauseEnvironmentBuildFailed || c.Class != "host" {
		return ""
	}
	// Older reports with the same diagnostic charged a loss and retried.
	// Replay those receipts according to the worker's recorded decision.
	if c.BuildRepair {
		return cmp.Or(c.Reason, BuildDiagnosticReason(c.DetailCode))
	}
	var step string
	switch c.DetailCode {
	case BuildDiagnosticSetup:
		step = "received the build request"
	case BuildDiagnosticInstaller:
		step = "started the installer"
	default:
		return ""
	}
	return cmp.Or(c.Reason, BuildDiagnosticReason(c.DetailCode)) + ". Last completed step: " + step
}

// ActiveBuilds lists the recipes a worker reports it is building now.
func ActiveBuilds(reports map[string]EnvironmentPreparation) []string {
	var active []string
	for key, report := range reports {
		if report.State == EnvironmentBuilding && (report.Cause == nil || report.Cause.Code != CauseBuildCleanup) {
			active = append(active, key)
		}
	}
	slices.Sort(active)
	return active
}

// BuildRAMWait records the room that a build which ran short of RAM must have
// more than, and the sample its try began with.
type BuildRAMWait struct {
	At   time.Time `json:"at"`
	Room uint64    `json:"room"`
	Once uint64    `json:"once,omitempty"` // what it last ran short with alone, which another try has to confirm
	Held uint64    `json:"held,omitempty"` // what it was seen to hold of that
	Most uint64    `json:"most,omitempty"` // the most any try was seen to hold
}

func (p EnvironmentPreparation) WaitingForBuildRAM(sample Sample, room uint64) bool {
	return p.RetryRAM != nil && (sample.MemoryStale || !sample.At.After(p.RetryRAM.At) || room <= p.RetryRAM.Room)
}

// EnvironmentRetryDelay paces failures without a worker-observable recovery condition.
const EnvironmentRetryDelay = time.Minute

// IsolatedStagingBytes sizes the bounded build volume. Leave at least
// 512 MiB for Python, uv and filesystem overhead, and align the backing file
// for both APFS and ext4. A measured build takes precedence over a lock
// estimate. Only the host's room bounds it, through disk admission.
func (r *EnvironmentRecipe) IsolatedStagingBytes(measured uint64) uint64 {
	bytes := measured
	if bytes == 0 {
		bytes = r.StagingEstimate
	}
	if bytes == 0 {
		bytes = 1 << 30
	}
	const mib = 1 << 20
	bytes = max(bytes, 512*mib)
	return AddBytes(bytes, mib-1) / mib * mib
}

func (r *EnvironmentRecipe) PreparationDisk(scratch uint64, staging map[string]uint64) uint64 {
	if r.IsolatedImage() {
		// The verified copy and the build volume coexist at publication.
		staged := r.IsolatedStagingBytes(staging[r.Key])
		return max(scratch, AddBytes(staged, staged))
	}
	return scratch
}

const (
	EnvironmentPending  = "pending"
	EnvironmentBuilding = "building"
	EnvironmentReady    = "ready"
	EnvironmentFailed   = "failed"
)

const CauseBuildCleanup = "build_cleanup_pending"
const BuildCleanupStopFailed = "installer_stop_failed"

const CauseEnvironmentNotReady = "environment_not_ready"
const EnvironmentCacheMiss = "cache_miss"

const CauseQualificationFailed = "qualification_failed"

// CauseFormRefused is a fact about one derived form of a kind of work: it
// can't run there. It is no fault of the job or the machine.
const CauseFormRefused = "form_refused"

const EnvironmentViewWithdrawn = "wheel_image_view_withdrawn"

const (
	CauseDiskHeadroom   = "disk_headroom"
	CauseMemoryHeadroom = "memory_headroom"
	CauseLaunchBusy     = "launch_busy"
	// CauseProcessCapacity is emitted only when creating the supervisor fails
	// before it acquires custody. Retrying the allocation can prove recovery.
	CauseProcessCapacity = "process_capacity"
	// CauseDescriptorCapacity reports a failed descriptor allocation before
	// the supervisor starts. Retrying the allocation can prove recovery.
	CauseDescriptorCapacity = "descriptor_capacity"
	// CauseSupervisorExecutableBusy reports an OS sharing conflict opening
	// the trusted supervisor for execution, before it acquires custody.
	CauseSupervisorExecutableBusy = "supervisor_executable_busy"
)

// CauseEnvironmentBuildFailed is a setup failure without recipe-wide
// evidence. The queue tries another route within its infrastructure budget.
const CauseEnvironmentBuildFailed = "environment_failed"

// CauseIsolatedBuildUnavailable is a worker-local loss of build isolation.
// The worker withdraws the capability and settles the receipt without a job failure.
const CauseIsolatedBuildUnavailable = "isolated_build_unavailable"

// BuildReservationGrew identifies a disk limit failure for which the worker
// recorded a larger reservation. A corrected reservation gets another try.
const BuildReservationGrew = "build_reservation_grew"

const BuildReservationReason = "The installer exceeded its temporary disk budget. Mycelium recorded a larger staging reservation and can retry when it fits"

const (
	BuildDiagnosticHashMismatch = "hash_mismatch"
	BuildDiagnosticNetwork      = "registry_unreachable"
	BuildDiagnosticBackend      = "build_backend_failed"
	BuildDiagnosticMissingTool  = "build_tool_unavailable"
	BuildDiagnosticDiskLimit    = "build_disk_limit"
	BuildDiagnosticGit          = "git_fetch_failed"
	BuildDiagnosticSandbox      = "build_sandbox_unavailable"
	BuildDiagnosticStaging      = "build_staging_unavailable"
	BuildDiagnosticIntegrity    = "build_image_verification_failed"
	BuildDiagnosticLockTimeout  = "build_lock_timeout"
	BuildDiagnosticInstaller    = "installer_exit"
	BuildDiagnosticSetup        = "build_setup_failed"
	BuildDiagnosticLockVersion  = "lock_newer_than_worker_tool"
	BuildDiagnosticTimeout      = "build_timed_out"
	BuildDiagnosticPlatform     = "package_platform_unsupported"
	BuildDiagnosticUnsolvable   = "packages_unsolvable"
)

// BuildDiagnosticReason is the public description of an environment build finding.
func BuildDiagnosticReason(code string) string {
	switch code {
	case BuildDiagnosticHashMismatch:
		return "a dependency hash did not match the lock"
	case BuildDiagnosticNetwork:
		return "the installer could not reach a package registry or download server"
	case BuildDiagnosticBackend:
		return "the package build backend failed while preparing a dependency"
	case BuildDiagnosticMissingTool:
		return "a required build tool is unavailable"
	case BuildDiagnosticDiskLimit:
		return "the environment build ran out of disk space"
	case BuildDiagnosticGit:
		return "the installer could not fetch a locked Git dependency"
	case BuildDiagnosticLockTimeout:
		return "the installer timed out waiting for a cache lock"
	case BuildDiagnosticInstaller:
		return "the environment installer exited unsuccessfully"
	case BuildDiagnosticSandbox:
		return "the worker could not start the isolated build sandbox"
	case BuildDiagnosticStaging:
		return "the worker could not prepare bounded staging for isolated builds"
	case BuildDiagnosticIntegrity:
		return "the built Python image failed verification"
	case BuildDiagnosticLockVersion:
		return "the lock requires a newer package manager than this worker provides"
	case BuildDiagnosticTimeout:
		return "the environment build exceeded its two-hour limit"
	case BuildDiagnosticPlatform:
		return "a required package has no build for this machine's platform"
	case BuildDiagnosticUnsolvable:
		return "the installer found that the job's packages can't be installed as pinned"
	default:
		return "the worker could not complete environment setup"
	}
}

type DirectiveAction string

const (
	ActStart   DirectiveAction = "start"
	ActStop    DirectiveAction = "stop"    // save and exit when Save, else terminate with Grace
	ActKill    DirectiveAction = "kill"    // now, any tier (memory R4 or cancel after grace)
	ActRelease DirectiveAction = "release" // queue accepted the result; clean up and forget
	ActRank    DirectiveAction = "rank"    // its job's priority changed: give it that share of the processors and disk
)

type Directive struct {
	Permit          *LaunchPermit   `json:"permit,omitempty"`
	Ref             AttemptRef      `json:"ref"`
	Action          DirectiveAction `json:"action"`
	Launch          *Launch         `json:"launch,omitempty"`
	ResultAbandoned bool            `json:"result_abandoned,omitempty"` // queue ended the attempt without accepting a result
	ResultAccepted  bool            `json:"result_accepted,omitempty"`  // release confirms a committed result transfer
	Save            bool            `json:"save,omitempty"`
	Grace           time.Duration   `json:"grace,omitempty"`
	Cause           StopCause       `json:"cause,omitempty"`
	Priority        string          `json:"priority,omitempty"` // what to rank it by
}

// PlanSample identifies the worker reading used to grant a reservation.
// A successor can inherit custody, but starts its own sequence at one.
type PlanSample struct {
	Session  string `json:"session"`
	Sequence uint64 `json:"sequence"`
}

// LaunchVersion identifies verified launch metadata. The digest commits
// to its header and the ordered file ranges named in that header.
type LaunchVersion struct {
	Ref    AttemptRef `json:"ref"`
	Digest string     `json:"digest"`
	Bytes  int64      `json:"bytes"`
}

// LaunchPermit is meaningful only inside the bound, fresh round. Its
// ordinal selects a version in that round's frozen staged inventory.
type LaunchPermit struct {
	Ordinal      uint32        `json:"ordinal"`
	Digest       string        `json:"digest"`
	PlannedOn    PlanSample    `json:"planned_on"`
	StartBy      *time.Time    `json:"start_by,omitempty"`
	Interruption time.Duration `json:"interruption"`
}

// Launch is everything a worker needs to run one exact attempt.
// NodePreparationNote prefixes the worker's optional-install diagnostic.
const NodePreparationNote = "mycelium: packages were not prepared for "

type Launch struct {
	OptionalNode          *Environment    `json:"optional_node,omitempty"` // advisory, independent of the planned variant
	Trial                 string          `json:"trial,omitempty"`         // TrialCheck or TrialNoise: the result is compared, never delivered
	ComparisonFingerprint string          `json:"comparison_fingerprint,omitempty"`
	CacheOutputs          bool            `json:"cache_outputs,omitempty"` // another job is waiting for these files
	Pipeline              *PipelineLaunch `json:"pipeline,omitempty"`
	// Local to the worker. Only a verified pin can supply file paths.
	InputFile            string         `json:"-"`
	Pin                  *LaunchVersion `json:"-"`
	NoRetainedData       bool           `json:"no_retained_data,omitempty"`       // persistent through replay, including a profile change
	InteractiveReserveGB uint64         `json:"interactive_reserve_gb,omitempty"` // positive on queue-profiled hosts

	PlannedOn        PlanSample               `json:"planned_on,omitzero"`
	Ref              AttemptRef               `json:"ref"`
	Project          string                   `json:"project"`
	Class            string                   `json:"class"`
	Priority         string                   `json:"job_priority,omitempty"`
	Command          []string                 `json:"command"`
	Args             []string                 `json:"args,omitempty"` // an extension's job arguments, appended to its resolved main command
	Workdir          string                   `json:"workdir,omitempty"`
	Env              map[string]string        `json:"env,omitempty"` // run.env only; the worker adds MYCE_* and filters
	Sidecars         []Sidecar                `json:"sidecars,omitempty"`
	Variant          Variant                  `json:"variant"`
	FormVersion      string                   `json:"form_version,omitempty"` // the GPU translation a rebuilt form was granted under, and must run under
	Devices          []string                 `json:"devices,omitempty"`
	DeviceIdentities map[string]string        `json:"device_identities,omitempty"`
	WholeDevices     bool                     `json:"whole_devices,omitempty"` // no other attempt shares its devices (SharesDevice)
	NoGPUServer      bool                     `json:"no_gpu_server,omitempty"` // start it without a GPU server: it lost too many
	Cores            float64                  `json:"cores"`
	Threads          int                      `json:"threads,omitempty"`    // what its command is told to run; 0: its cores
	Expected         map[string]uint64        `json:"expected"`             // pool -> E; the worker's own stop rule uses it
	DiskBytes        uint64                   `json:"disk_bytes,omitempty"` // held for what its command writes, until that ends
	OOMScoreAdj      int                      `json:"oom_score_adj,omitempty"`
	RAMProbe         bool                     `json:"ram_probe,omitempty"`
	MemoryLimit      uint64                   `json:"memory_limit,omitempty"` // opt-in hard cap
	WallTime         time.Duration            `json:"wall_time,omitempty"`
	CheckpointGrace  time.Duration            `json:"checkpoint_grace,omitempty"` // owner-supplied cap on a cooperative checkpoint stop
	Inputs           FileManifest             `json:"inputs,omitempty"`           // uploaded and dependency files, by destination
	SharedInputs     map[string]SharedInput   `json:"shared_inputs,omitempty"`
	Models           map[string]ModelSnapshot `json:"model_snapshots,omitempty"`
	Source           *FileRef                 `json:"source,omitempty"` // frozen source bundle (prepare_source)
	Outputs          map[string]string        `json:"outputs,omitempty"`
	KeepOnFailure    []KeepFile               `json:"keep_on_failure,omitempty"`
	Resumable        bool                     `json:"resumable"`
	SavesWhole       bool                     `json:"saves_whole,omitempty"`       // the machine runs it in a guest and may save it whole
	StaysWhy         string                   `json:"stays_why,omitempty"`         // why no machine may (Spec.Stays)
	CheckpointPolicy string                   `json:"checkpoint_policy,omitempty"` // local_files sets MYCE_CHECKPOINT_PROTOCOL
	Resume           *FileCheckpoint          `json:"resume,omitempty"`            // newest accepted generation
	SaveTime         time.Duration            `json:"save_time,omitempty"`         // measured; 0 = none yet
	Interruption     time.Duration            `json:"interruption"`                // host's measured mean time between interruptions
	Logs             string                   `json:"logs,omitempty"`
	WorkerData       string                   `json:"worker_data,omitempty"`
	Extension        *Extension               `json:"extension,omitempty"`
	Check            bool                     `json:"check,omitempty"`      // run the variant's qualification check before the command
	CheckOnly        bool                     `json:"check_only,omitempty"` // an extension check job: run the check again and nothing else
	StartBy          *time.Time               `json:"start_by,omitempty"`   // production: the command may not begin after this

	CacheOnly         bool `json:"cache_only,omitempty"`         // this grant cannot build required shared recipes
	RetainEnvironment bool `json:"retain_environment,omitempty"` // the ephemeral job uses a read-only public recipe
	KeepEnvironment   bool `json:"keep_environment,omitempty"`   // the machine keeps only its environment, for later jobs
}

// AttemptResult is POST /api/workers/complete. The queue accepts it only
// for the current attempt on its bound session (else ErrStale), verifies
// every output ref exists in the store outside its lock, then commits.
type AttemptResult struct {
	Form          *FormReport `json:"form,omitempty"`
	OutputsCached bool        `json:"outputs_cached,omitempty"` // all published outputs were also cached locally
	// Time with another running process tree on the same device. Nil when
	// the worker did not observe the full attempt, including after adoption.
	DeviceOverlap *time.Duration `json:"device_overlap,omitempty"`

	Ref             AttemptRef          `json:"ref"`
	Machine         string              `json:"machine"`
	Session         string              `json:"session"`
	Success         bool                `json:"success"`
	StartedAt       *time.Time          `json:"started_at,omitempty"` // when the command itself began, as in AttemptReport
	StopKind        StopCause           `json:"stop_kind,omitempty"`
	MemoryAtStop    *MemoryStopReading  `json:"memory_at_stop,omitempty"`
	Refused         *Refusal            `json:"refused,omitempty"`
	PeakSamples     map[string]uint64   `json:"peak_samples,omitempty"`
	MemoryStopAt    time.Time           `json:"memory_stop_at,omitzero"` // worker time when the memory-stopped tree was observed exited
	ExitCode        *int                `json:"exit_code,omitempty"`
	Cause           *Cause              `json:"cause,omitempty"`
	Outcome         Outcome             `json:"outcome"`
	Outputs         FileManifest        `json:"outputs,omitempty"`
	Kept            FileManifest        `json:"kept,omitempty"` // keep_on_failure files
	Peaks           map[string]PoolPeak `json:"peaks,omitempty"`
	Run             time.Duration       `json:"run"`
	Setup           time.Duration       `json:"setup"`   // worker grant receipt to process custody
	Staging         time.Duration       `json:"staging"` // the staging part of Setup; StagedBytes over it is the machine's staging rate
	StagedBytes     uint64              `json:"staged_bytes"`
	EnvironmentView *EnvironmentView    `json:"environment_view,omitempty"`
	CPUCores        float64             `json:"cpu_cores"`
	CPU             *CPUUse             `json:"cpu,omitempty"`
	Disk            *DiskUse            `json:"disk,omitempty"`
	Beside          *Load               `json:"beside,omitempty"` // everything else on the machine during the run
	Released        bool                `json:"released"`         // processes, devices and memory released exactly
	Quiet           time.Duration       `json:"quiet,omitempty"`  // longest stretch without a sign of work
}

// MemoryPeak is the public per-attempt peak in the job reply.
type MemoryPeak struct {
	HostGB         float64            `json:"host_gb"`
	DeviceGB       float64            `json:"device_gb,omitempty"`
	CombinedHostGB *float64           `json:"combined_host_gb,omitempty"`
	PoolsGB        map[string]float64 `json:"pools_gb,omitempty"`
}

// CheckpointPublication is POST /api/workers/checkpoint, after every file of
// the generation is in the store. Accepted only for the current attempt,
// only for a generation above the accepted one.
type CheckpointPublication struct {
	Ref         AttemptRef     `json:"ref"`
	Machine     string         `json:"machine"`
	Session     string         `json:"session"`
	Checkpoint  FileCheckpoint `json:"checkpoint"`
	SaveSeconds float64        `json:"save_seconds"`
	Marker      FileRef        `json:"marker"` // the generation.json bytes
	// Sending names the files of a whole program's save before the first of them
	// is sent, and nothing else is set but its generation. If it's never accepted,
	// they go when the attempt ends: they hold the job's memory.
	Sending []FileRef `json:"sending,omitempty"`
}

type CheckpointAck struct {
	Accepted   bool  `json:"accepted"`
	Generation int64 `json:"generation"` // newest accepted
}

type LogBatch struct {
	Machine string     `json:"machine"`
	Session string     `json:"session"`
	Chunks  []LogChunk `json:"chunks"`
}

type LogChunk struct {
	Ref  AttemptRef `json:"ref"`
	Text string     `json:"text,omitempty"`
	Span *LogSpan   `json:"span,omitempty"`
}

// LogSpan addresses original worker bytes before conversion to display text.
// The combined stream starts after any private preparation output.
type LogSpan struct {
	Stream string `json:"stream"`
	Offset int64  `json:"offset"`
	Count  int64  `json:"count"`
	Data   []byte `json:"data"`
	// SkipFrom declares a gap from the last confirmed cursor to Offset.
	SkipFrom *int64 `json:"skip_from,omitempty"`
	// Apart is how much of the stream up to the end of this Mycelium wrote, or
	// the job once it had started over: nothing a job that goes on from its
	// save would print. Only told for jobs that are saved whole.
	Apart int64 `json:"apart,omitempty"`
	// Tail: the job printed this after its last copy and then ended. Until its
	// result is in, losing the machine means that it is printed again elsewhere,
	// so nobody is shown it before.
	Tail bool `json:"tail,omitempty"`
}

func (s LogSpan) Valid() bool {
	return s.Stream == "combined" && (s.Count > 0 || s.Count == 0 && s.SkipFrom != nil) && s.Count <= LogSpanLimit && s.Count == int64(len(s.Data)) &&
		s.Offset >= 0 && s.Offset <= 1<<63-1-s.Count &&
		(s.SkipFrom == nil || *s.SkipFrom >= 0 && *s.SkipFrom < s.Offset)
}

const LogCursorConflict = "log_cursor_conflict"

// Allow for worst-case JSON escaping in the retained log row.
const LogSpanLimit = 256 << 10

// RunningLogBytes is the output retained per running attempt and the
// backlog a worker tries to send on reconnect.
const RunningLogBytes = 256 << 20

// SleepNotice is POST /api/workers/sleep: macOS announced sleep. The queue
// treats the machine's attempts as lost now and resumes them elsewhere from
// their last accepted save, without a retry charge.
type SleepNotice struct {
	Machine string `json:"machine"`
	Session string `json:"session"`
	// Delivery follows the check-ins' DeliveryNumber, and Round is the newest
	// numbered round begun. A notice older than an applied check-in is refused:
	// the machine has woken since. Workers before these fields send neither.
	Delivery uint64 `json:"delivery,omitempty"`
	Round    uint64 `json:"round,omitempty"`
	// Gone says the machine's access has ended for good. It can never confirm
	// that its processes stopped, so nothing waits for it to.
	Gone bool `json:"gone,omitempty"`
}

// SettingQueueMove holds the QueueMoveRecord that ended this queue's predecessor.
// The import writes it with the rows it brings over.
const SettingQueueMove = "queue.move"

// SettingRelease is the queue setting holding the approved fleet release.
// Package install writes it; core reads its Targets ("os/arch" -> target)
// to send each machine its check-in directive.
const SettingRelease = "fleet.release"

type FleetRelease struct {
	Targets map[string]ReleaseTarget `json:"targets"`
}

type ReleaseTarget struct {
	Version  string `json:"version"`
	URL      string `json:"url"`
	SHA256   string `json:"sha256"`
	Critical bool   `json:"critical,omitempty"` // may stop work to apply
}

// WorkerAPI is what a worker calls. The HTTP client (package client) and an
// in-process adapter over Queue (tests, myce dev) both implement it.
type WorkerAPI interface {
	Checkin(ctx context.Context, c Checkin) (CheckinReply, error)
	Complete(ctx context.Context, r AttemptResult) error
	PublishCheckpoint(ctx context.Context, p CheckpointPublication) (CheckpointAck, error)
	AppendLogs(ctx context.Context, b LogBatch) error
	Sleep(ctx context.Context, n SleepNotice) error
}
