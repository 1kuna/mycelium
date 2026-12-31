package store

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Job stores facts, including the final wait diagnosis of an expired job.
type Job struct {
	Pipeline      *PipelineMember              `json:"pipeline,omitempty"`
	PipelineTasks map[string]map[string]string `json:"pipeline_tasks,omitempty"`

	Opening *contract.Opening `json:"opening,omitempty"`

	Trial      *Trial `json:"trial,omitempty"`       // this job only checks a form of another
	FormFailed string `json:"form_failed,omitempty"` // variant key of a derived form it failed in
	FormWhy    string `json:"form_why,omitempty"`    // empty when its failure there says nothing about the form
	FormBy     string `json:"form_by,omitempty"`     // version of the translation it failed under

	// RebuiltBy is what rebuilt programs made its result, whole or in part.
	RebuiltBy []contract.RebuiltBy `json:"rebuilt_by,omitempty"`

	ID                   string            `json:"id"`
	Spec                 contract.Spec     `json:"spec"` // folded and validated; no Advanced
	WorkRecipe           contract.WorkKey  `json:"-"`    // cached sibling execution identity (command + env)
	Program              contract.WorkKey  `json:"-"`    // cached kind of work
	CheckoutMemoryRecipe contract.WorkKey  `json:"-"`    // cached admission hint across staged source edits
	MemoryRecipe         contract.WorkKey  `json:"-"`    // cached identity of the immutable spec
	State                contract.JobState `json:"state"`
	Revision             uint64            `json:"revision"`
	Queued               time.Time         `json:"queued"`
	WaitingSince         time.Time         `json:"waiting_since"`
	Priority             string            `json:"priority,omitempty"`
	Front                int               `json:"front,omitempty"`
	Fingerprint          string            `json:"fingerprint,omitempty"`
	Notify               string            `json:"notify,omitempty"` // completion target (--notify)

	Attempt         int       `json:"attempt"`                // current attempt
	LastGranted     int       `json:"last_granted,omitempty"` // previous high-water if custody returned to an earlier attempt
	Starts          int       `json:"starts"`
	Losses          int       `json:"losses"`
	InfraRetries    int       `json:"infrastructure_retries"`
	Preemptions     int       `json:"preemption_count"`
	PlannedStops    int       `json:"planned_stops"`
	LastPlannedStop time.Time `json:"last_planned_stop,omitzero"`
	CarryTo         string    `json:"-"`                  // where its last attempt meant it to carry on, until a grant is delivered
	YieldTo         string    `json:"-"`                  // from the last attempt's scarce-host stop, until the next grant
	NoGuest         string    `json:"no_guest,omitempty"` // why a guest can't run it
	CutOff          bool      `json:"cut_off,omitempty"`  // its machine went silent under it, and it hasn't run since
	// Refusals are why machines could not take this job, each until it starts there.
	Refusals contract.Refusals `json:"refusals,omitempty"`
	// SidecarFailures counts attempts in a row whose sidecar never got ready.
	SidecarFailures int `json:"sidecar_failures,omitempty"`
	// Thrown is what stops for other work cost it since its last save.
	Thrown time.Duration `json:"thrown,omitempty"`
	// GPUServerLosses counts attempts that lost their GPU server.
	GPUServerLosses int    `json:"gpu_server_losses,omitempty"`
	OutputLosses    int    `json:"output_losses,omitempty"` // attempts whose outputs could not be read
	RAMProbeTried   bool   `json:"ram_probe_tried,omitempty"`
	RAMProbeFloor   uint64 `json:"ram_probe_floor,omitempty"`
	MemoryKills     int    `json:"memory_kills,omitempty"` // runs in a row that the kernel killed for memory

	Pause         *contract.JobPause `json:"pause,omitempty"`
	PauseRevision uint64             `json:"pause_revision"`
	NeedsYou      string             `json:"needs_you,omitempty"` // detail of a core-set needs_you wait
	StartBy       *time.Time         `json:"start_by,omitempty"`  // production start deadline, set when the job becomes ready
	PausedAt      *time.Time         `json:"paused_at,omitempty"` // when the current pause began

	// StartWait is when the plan's current wait paused the relative production window.
	StartWait *time.Time `json:"start_wait,omitempty"`

	// ReplacementRelease keeps a reclaim guarded after its attempt leaves the live ledger.
	ReplacementRelease *ReplacementRelease `json:"replacement_release,omitempty"`

	FinishedAt  *time.Time `json:"finished_at,omitempty"`
	CancelledAt *time.Time `json:"cancelled_at,omitempty"`
	// CancelAcked is when a cancel first reached this job after it had
	// already finished: the job stays as it finished, and every cancel-ack
	// echoes this time (r6.77's acknowledged_at). Nothing else reads it.
	CancelAcked *time.Time           `json:"cancel_acked_at,omitempty"`
	ExitCode    *int                 `json:"exit_code,omitempty"`
	Cause       *contract.Cause      `json:"cause,omitempty"`
	Reason      string               `json:"reason,omitempty"` // terminal or cancellation text
	Diagnostic  string               `json:"diagnostic_code,omitempty"`
	LastHold    *contract.Hold       `json:"last_hold,omitempty"`
	PieceHolds  []contract.PieceHold `json:"piece_holds,omitempty"`

	Outputs    contract.FileManifest     `json:"outputs,omitempty"`
	Checkpoint *Checkpoint               `json:"checkpoint,omitempty"` // newest accepted generation of the job as written
	FormSaves  map[string]FormSave       `json:"form_saves,omitempty"` // each rebuilt form's own by variant key, ahead of Checkpoint
	Parent     string                    `json:"parent,omitempty"`     // fan-out parent
	Piece      string                    `json:"piece,omitempty"`      // piece key under Parent
	Children   []string                  `json:"children,omitempty"`   // fan-out pieces, in declared order
	PiecesRan  bool                      `json:"pieces_ran,omitempty"` // a finished fan-out: some piece ever started
	Dependency *contract.DependencyState `json:"dependency,omitempty"`

	// Inputs names the manifest this job shares with its fan-out:
	// Common. OwnInputs holds the files only this job has, which win
	// when both hold a name. Spec.Files is the result, in memory.
	Inputs    string                `json:"inputs,omitempty"`
	Common    *contract.SharedFiles `json:"-"`
	OwnInputs contract.FileManifest `json:"-"`

	// EnvironmentID names Spec.Environment.Files where they are stored, once
	// for every job that has the same. It is empty until something asked.
	EnvironmentID string `json:"-"`
}

// PipelineMember links a stage's ordinary resident jobs and logical item jobs.
type PipelineMember struct {
	contract.PipelineJob
	Index    int                          `json:"index"`
	Units    int                          `json:"units,omitempty"`
	Inputs   []string                     `json:"inputs,omitempty"`
	Launch   *contract.PipelineLaunch     `json:"launch,omitempty"`
	Prepared *contract.PipelineSettlement `json:"prepared,omitempty"` // verified outputs held until the scoped deletion receipt
}

// PieceHold is the pause a piece of fan-out p holds while p is paused: p's
// own pause, naming p as the parent whose resume (or timer) resumes the
// piece. It is nil unless p is paused. Every way a piece reaches the queue
// applies it, so no piece of a paused fan-out is ever granted.
func PieceHold(p *Job) *contract.JobPause {
	if p == nil || p.State != contract.StatePaused || p.Pause == nil {
		return nil
	}
	h := *p.Pause
	h.Parent = p.ID
	return &h
}

// RebuiltIn is what rebuilt programs made of the taken outputs, given what
// they made of j's: a fan-out names each output after its piece. Taking none
// in particular takes them all.
func (j *Job) RebuiltIn(taken map[string]string, made []contract.RebuiltBy) []contract.RebuiltBy {
	var out []contract.RebuiltBy
	for _, r := range made {
		if len(r.Pieces) > 0 && len(taken) > 0 {
			used := false
			for _, source := range taken {
				piece, _, _ := strings.Cut(source, "/")
				used = used || slices.Contains(r.Pieces, piece)
			}
			if !used {
				continue
			}
		}
		out = append(out, r)
	}
	if j.Trial != nil && len(out) == 0 {
		out = append(out, contract.RebuiltBy{Form: j.Trial.Variant, Program: j.Trial.Program})
	}
	if j.Dependency != nil {
		out = contract.AddRebuilt(out, j.Dependency.RebuiltBy...)
	}
	return out
}

// Checkpoint is one accepted checkpoint generation and where it was written.
type Checkpoint struct {
	Generation  int64                    `json:"generation"`
	Files       contract.FileManifest    `json:"files"`
	Marker      contract.FileRef         `json:"marker"`
	Target      contract.ExecutionTarget `json:"target"`
	SaveSeconds float64                  `json:"save_seconds,omitempty"`
	Needs       []string                 `json:"needs,omitempty"`   // contract.FileCheckpoint.Needs
	Program     bool                     `json:"program,omitempty"` // contract.ProgramCheckpoint, kept where Files is not
	Attempt     int                      `json:"attempt"`
	Machine     string                   `json:"machine,omitempty"`
	At          time.Time                `json:"at"`
}

// Whole reports a save that is the whole program rather than what it kept.
func (c *Checkpoint) Whole() bool {
	return c != nil && c.Program
}

// FormSave is the newest save of a run in a rebuilt form. Only that form goes
// on from it: a job run as written never sees it, and neither does a release
// that knows no rebuilt forms.
type FormSave struct {
	Checkpoint
	RebuiltBy []contract.RebuiltBy `json:"rebuilt_by"` // the form under each translation that had a part in it
}

// SaveFor is what a run of the given variant goes on from, nil for the start.
func (j *Job) SaveFor(variant string) *Checkpoint {
	if s, ok := j.FormSaves[variant]; ok {
		return &s.Checkpoint
	}
	return j.Checkpoint
}

// NewestSave is the job's furthest save, whichever form wrote it.
func (j *Job) NewestSave() *Checkpoint {
	if len(j.FormSaves) == 0 {
		return j.Checkpoint
	}
	newest := j.Checkpoint
	for _, form := range slices.Sorted(maps.Keys(j.FormSaves)) {
		if s := j.FormSaves[form]; newest == nil || s.Generation > newest.Generation {
			newest = &s.Checkpoint
		}
	}
	return newest
}

// SavedFiles are all the files the job may still go on from.
func (j *Job) SavedFiles() []contract.FileRef {
	var out []contract.FileRef
	add := func(c *Checkpoint) {
		for _, name := range slices.Sorted(maps.Keys(c.Files)) {
			out = append(out, c.Files[name])
		}
		out = append(out, c.Marker)
	}
	if j.Checkpoint != nil {
		add(j.Checkpoint)
	}
	for _, form := range slices.Sorted(maps.Keys(j.FormSaves)) {
		s := j.FormSaves[form]
		add(&s.Checkpoint)
	}
	return out
}

// AppProgress is an attempt's newest application progress report, kept in
// memory only: when the queue received it, and the slowest interval between
// the job's file updates seen so far.
type AppProgress struct {
	contract.ProgressReport
	ReceivedAt time.Time
	Cadence    float64 // seconds; 0 until a second update
}

// Attempt is one grant of a job to a machine session. It stays live until
// the worker proves exact release.
type Attempt struct {
	HostChoice            string            `json:"host_choice,omitempty"`
	ReadyEnvironment      bool              `json:"ready_environment,omitempty"`
	LaunchProofSHA256     string            `json:"launch_proof_sha256,omitempty"`
	ComparisonFingerprint string            `json:"comparison_fingerprint,omitempty"`
	ComparisonInvalidated bool              `json:"comparison_invalidated,omitempty"`
	CacheOutputs          bool              `json:"cache_outputs,omitempty"`
	DeviceIdentities      map[string]string `json:"device_identities,omitempty"`
	PipelineFingerprints  map[string]string `json:"pipeline_fingerprints,omitempty"`

	PipelineParent     string     `json:"pipeline_parent,omitempty"`
	PipelineReadyAt    *time.Time `json:"pipeline_ready_at,omitempty"`
	PipelineDispatched bool       `json:"pipeline_dispatched,omitempty"`
	PipelineSettledAt  *time.Time `json:"pipeline_settled_at,omitempty"` // when this resident last finished with an item

	DiskRoom      map[string]uint64                `json:"disk_room,omitempty"` // volume -> free room at the grant, after a disk refusal there
	RAMRoom       uint64                           `json:"ram_room,omitempty"`  // free RAM at the grant
	PlannedOn     contract.PlanSample              `json:"planned_on,omitzero"`
	Ref           contract.AttemptRef              `json:"ref"`
	Machine       string                           `json:"machine"`
	Session       string                           `json:"session"`
	Ledger        string                           `json:"ledger,omitempty"` // custody inventory at the first start offer
	Variant       int                              `json:"variant"`
	VariantKey    string                           `json:"variant_key"`
	Target        contract.ExecutionTarget         `json:"target"`
	Devices       []string                         `json:"devices,omitempty"`
	Whole         bool                             `json:"whole_devices,omitempty"` // holds its devices whole (contract.SharesDevice)
	Unsent        bool                             `json:"unsent,omitempty"`        // first start directive has never been sent
	AfterOpenings []string                         `json:"after_openings,omitempty"`
	BuildRoom     int64                            `json:"build_room,omitempty"`
	AfterPrewarm  string                           `json:"after_prewarm,omitempty"`
	GrantOrder    int                              `json:"grant_order,omitempty"` // rank order among grants from one plan
	Backfill      bool                             `json:"backfill,omitempty"`    // admitted as movable backfill behind a fence
	LetInBy       string                           `json:"let_in_by,omitempty"`   // the waiting job it was started beside, to stay
	Cores         float64                          `json:"cores"`
	Threads       int                              `json:"threads,omitempty"` // told to its command; 0 on an older grant means its cores
	Expected      map[string]uint64                `json:"expected,omitempty"`
	MemorySources map[string]contract.MemorySource `json:"memory_sources,omitempty"`
	WholePeaks    map[string]uint64                `json:"whole_peaks,omitempty"`
	Guesses       []contract.Sized                 `json:"guesses,omitempty"` // running guesses whose size was known when this was granted
	UnifiedMemory bool                             `json:"unified_memory,omitempty"`
	Prepare       bool                             `json:"prepare,omitempty"`
	Class         string                           `json:"class"`
	Resumable     bool                             `json:"resumable,omitempty"`

	GrantedAt         time.Time                    `json:"granted_at"`
	ForecastStart     time.Time                    `json:"forecast_start,omitzero"`
	StartedAt         *time.Time                   `json:"started_at,omitempty"`
	WorkerStartedAt   *time.Time                   `json:"worker_started_at,omitempty"`
	RunBeforeReport   time.Duration                `json:"run_before_report,omitempty"`
	ExpiredAt         *time.Time                   `json:"expired_at,omitempty"`   // result authority suspended until recovery or a later offer
	PeerOffered       bool                         `json:"peer_offered,omitempty"` // an expired attempt has a replacement offer on another machine
	EndedAt           *time.Time                   `json:"ended_at,omitempty"`
	Phase             contract.AttemptPhase        `json:"phase,omitempty"`
	ExitedAt          time.Time                    `json:"exited_at,omitzero"` // the queue heard that its processes are gone
	Reported          bool                         `json:"reported,omitempty"` // a check-in has listed it
	App               *AppProgress                 `json:"-"`                  // volatile: the job's newest progress report, never stored
	Stop              *StopOrder                   `json:"stop,omitempty"`
	CanMove           string                       `json:"can_move,omitempty"`
	StaysWhy          string                       `json:"stays_why,omitempty"`
	Carried           bool                         `json:"carried,omitempty"`   // granted where the last stop meant the work to carry on
	CutOff            bool                         `json:"cut_off,omitempty"`   // granted because the machine before went silent
	ReleaseBy         time.Time                    `json:"release_by,omitzero"` // deadline of the first observed or ordered stop
	Outcome           contract.Outcome             `json:"outcome,omitempty"`
	Cause             *contract.Cause              `json:"cause,omitempty"`
	Released          bool                         `json:"released,omitempty"`
	ReleaseSource     string                       `json:"release_source,omitempty"`
	PrivateData       bool                         `json:"private_data,omitempty"`    // established by a private offer or worker report
	DeletionWaived    bool                         `json:"deletion_waived,omitempty"` // the machine was explicitly removed
	Kept              contract.FileManifest        `json:"kept,omitempty"`
	Sending           []contract.FileRef           `json:"sending,omitempty"`            // contract.CheckpointPublication.Sending, until that save is accepted
	ResultTransferred bool                         `json:"result_transferred,omitempty"` // the queue committed Complete, including its output references, or a private attempt's refusal
	Deletion          *contract.DeletionReceipt    `json:"deletion,omitempty"`
	WorkerSetup       *contract.WorkerSetup        `json:"worker_setup,omitempty"`
	Disk              *contract.DiskUse            `json:"disk,omitempty"`
	Beside            *contract.Load               `json:"beside,omitempty"`
	CPU               *contract.CPUUse             `json:"cpu,omitempty"`
	EnvironmentView   *contract.EnvironmentView    `json:"environment_view,omitempty"`
	LastSave          time.Time                    `json:"last_save,omitzero"`
	Peaks             map[string]contract.PoolPeak `json:"peaks,omitempty"`
	PeakSamples       map[string]uint64            `json:"peak_samples,omitempty"`
	MemoryAtStop      *contract.MemoryStopReading  `json:"memory_at_stop,omitempty"`
	WorkerStop        contract.StopCause           `json:"worker_stop,omitempty"`
	WorkerStopAt      time.Time                    `json:"worker_stop_at,omitzero"` // first queue observation of a worker-local stop
	WorkerStopGrace   time.Duration                `json:"worker_stop_grace,omitempty"`

	WorkerSaveProgress contract.SaveProgress `json:"worker_save_progress,omitzero"`

	// RebuiltBy is fixed when a rebuilt form is granted: that form and its
	// translation first, then those behind the save it goes on from. It runs
	// under that translation or not at all.
	RebuiltBy   []contract.RebuiltBy `json:"rebuilt_by,omitempty"`
	FormRefused bool                 `json:"form_refused,omitempty"` // its rebuilt form was shown wrong while it ran
	Replacement *ReplacementStop     `json:"replacement,omitempty"`  // placement hold survives changes to Stop
}

// Live reports whether the attempt may still hold its machine.
func (a *Attempt) Live() bool { return !a.Released }

func (a *Attempt) ExpectsDeletion(jobMode string) bool {
	return a.Machine != "" && a.EndedAt != nil && !a.DeletionWaived &&
		(a.PrivateData || jobMode == contract.WorkerDataEphemeral)
}

func (a *Attempt) OwesDeletion(jobMode string) bool {
	return a.ExpectsDeletion(jobMode) && !a.NothingStaged() && (a.Deletion == nil || !a.Deletion.Verified)
}

func (a *Attempt) NothingStaged() bool {
	// No offer was sent, or the complete original launch ledger settled the
	// offer and the queue has no evidence of staging or execution.
	return a.Released && a.EndedAt != nil &&
		(a.Unsent || a.ReleaseSource == "custody_ledger" && !a.Reported && a.StartedAt == nil && !a.ResultTransferred)
}

// Executable reports whether this grant can still run and publish.
func (a *Attempt) Executable() bool { return a.EndedAt == nil && a.ExpiredAt == nil }

// StopOrder is a committed stop through the one move path.
type StopOrder struct {
	Cause        contract.StopCause `json:"cause"`
	Save         bool               `json:"save,omitempty"`
	Grace        time.Duration      `json:"grace,omitempty"`
	At           time.Time          `json:"at"`
	For          string             `json:"for,omitempty"`
	Kill         bool               `json:"kill,omitempty"`
	To           string             `json:"to,omitempty"`             // the machine it is meant to carry on at
	RAMAtReserve bool               `json:"ram_at_reserve,omitempty"` // a planner memory move used a measured RAM shortage
}

// ReplacementStop ties a waiting job's cutoff to a live attempt.
type ReplacementStop struct {
	For   string    `json:"for"`
	Until time.Time `json:"until"`
}

// ReplacementRelease preserves the cutoff and the sample floor after exact release.
type ReplacementRelease struct {
	Ref         contract.AttemptRef `json:"ref"`
	Machine     string              `json:"machine"`
	SampleAfter time.Time           `json:"sample_after"`
	Until       time.Time           `json:"until"`
}

// Submission binds (project, submission_key) to one job, or reserves the key
// as cancelled before any job was submitted under it.
type Submission struct {
	Project     string     `json:"project"`
	Key         string     `json:"key"`
	Fingerprint string     `json:"fingerprint,omitempty"`
	Job         string     `json:"job,omitempty"`
	CancelledAt *time.Time `json:"cancelled_at,omitempty"`
}

// MadeRebuilt is what rebuilt programs j's result came through, none for one
// made only by programs run as written. Production takes no other.
func (j *Job) MadeRebuilt() []contract.RebuiltBy { return j.RebuiltIn(nil, j.RebuiltBy) }

// SubmissionID is the row ID of a (project, key) pair.
func SubmissionID(project, key string) string { return project + "\x00" + key }

// Preparation is the durable receipt of one build on a worker. It
// describes the build only. The plan joins it to the jobs waiting on it.
type Preparation struct {
	Fingerprint  string              `json:"fingerprint,omitempty"`
	BuildElapsed time.Duration       `json:"build_elapsed,omitempty"`
	DiskBytes    uint64              `json:"disk_bytes,omitempty"`
	ID           string              `json:"id"`
	Key          string              `json:"key"`
	Form         *contract.FormBuild `json:"form,omitempty"`       // it is rebuilt for another GPU
	Recovering   bool                `json:"recovering,omitempty"` // waiting for the successor's first complete cache inventory
	Fault        *BuildFault         `json:"fault,omitempty"`      // the worker's failure report, until the next plan settles it
	Ended        bool                `json:"ended,omitempty"`      // the build is over; the next plan clears it
}

// End marks the build over. The receipt stays until the next plan pass.
func (p Preparation) End() *Preparation {
	p.Ended, p.Recovering = true, false
	return &p
}

// BuildFault is a failed build's cause and, for an installer failure, the
// log text each waiting job keeps.
type BuildFault struct {
	Cause *contract.Cause `json:"cause"`
	Log   string          `json:"log,omitempty"`
}

// RegisteredExtension persists registration order independently of the
// version label and the extension's content digest.
type RegisteredExtension struct {
	contract.Extension
	RegistrationOrder uint64 `json:"registration_order,omitempty"`
}

func (t *Tx) ExtensionsInRegistrationOrder(fn func(contract.Extension)) error {
	// Earlier registry rows were immutable inserts. Use their insertion
	// order, followed by registrations with an explicit order.
	return t.Scan(Extensions, `1 ORDER BY COALESCE(json_extract(data, '$.registration_order'), 0), rowid`, nil, func(_ string, data []byte) error {
		var e contract.Extension
		if err := json.Unmarshal(data, &e); err != nil {
			return err
		}
		fn(e)
		return nil
	})
}

// CachedResult identifies an accepted execution and, for a gather, the
// piece whose outputs are addressed through the logical parent.
type CachedResult struct {
	contract.AttemptRef
	Parent string `json:"parent,omitempty"`
	Piece  string `json:"piece,omitempty"`
}

// Machine is a machine's durable identity and operator state. Live readings
// stay in memory.
type Machine struct {
	LastProductionEnd    time.Time      `json:"last_production_end,omitzero"`
	AgentHost            bool           `json:"agent_host,omitempty"`
	CachedResults        []CachedResult `json:"cached_results,omitempty"` // transfer hints until the next inventory
	InteractiveReserveGB uint64         `json:"interactive_reserve_gb,omitempty"`

	ID             string                     `json:"id"`
	Session        string                     `json:"session,omitempty"`
	Ledger         string                     `json:"ledger,omitempty"`
	Previous       []string                   `json:"previous_sessions,omitempty"` // sessions Session took over that custody may still name; see core.Checkin
	Version        string                     `json:"version,omitempty"`
	Inventory      contract.Inventory         `json:"inventory"`
	Role           string                     `json:"role,omitempty"`
	Off            string                     `json:"off,omitempty"`
	ExpectedReturn *time.Time                 `json:"expected_return,omitempty"`
	DevicesOff     map[string]string          `json:"devices_off,omitempty"`
	Maintenance    []contract.MaintenanceHold `json:"maintenance,omitempty"`
	Leaving        bool                       `json:"leaving,omitempty"`
	FirstSeen      time.Time                  `json:"first_seen"`
	Preparations   []*Preparation             `json:"preparations,omitempty"`  // one per build, each replaced and never edited
	MemoryStopAt   time.Time                  `json:"memory_stop_at,omitzero"` // worker clock; admit only on a later RAM reading
	RAMFloor       uint64                     `json:"ram_floor,omitempty"`     // superseded reservation in this session

	RAMFault RAMReadingFault `json:"ram_fault,omitzero"`

	// Refusals outlive each engine that failed to load, so its recipe isn't tried here again.
	Refusals map[contract.WorkKey]contract.Refusals `json:"refusals,omitempty"`
}

// RAMReading identifies a completed sample within the machine's bound session.
type RAMReading struct {
	At       time.Time `json:"at"`
	Sequence uint64    `json:"sequence,omitempty"`
}

func (r RAMReading) After(last RAMReading) bool {
	if r.At.IsZero() {
		return false
	}
	// Prefer sequence even if the worker's clock moved. Older workers only
	// provide a timestamp, which orders samples but does not measure grace.
	if r.Sequence != 0 || last.Sequence != 0 {
		return r.Sequence > last.Sequence
	}
	return r.At.After(last.At)
}

type RAMReadingFault struct {
	Reading   RAMReading `json:"reading,omitzero"`
	Since     time.Time  `json:"since,omitzero"` // queue receipt of the first sample without RAM
	Confirmed bool       `json:"confirmed,omitempty"`
}

func (m *Machine) Worker() contract.WorkerID {
	return contract.WorkerID{Session: m.Session, Version: m.Version, Fingerprint: m.Inventory.Fingerprint}
}

// UnmarshalJSON also reads the one receipt a machine had room for before, and
// why engines failed to load in its old form.
func (m *Machine) UnmarshalJSON(data []byte) error {
	type plain Machine
	row := struct {
		*plain
		Preparation *Preparation `json:"preparation"`
	}{plain: (*plain)(m)}
	if err := json.Unmarshal(data, &row); err != nil {
		return err
	}
	if row.Preparation != nil && len(m.Preparations) == 0 {
		m.Preparations = []*Preparation{row.Preparation}
	}
	if len(m.Refusals) == 0 {
		old, err := readOldRefusals(data)
		if err != nil {
			return err
		}
		m.Refusals = old.ofMachine()
	}
	return nil
}

// Build is m's receipt for one recipe, or nil.
func (m *Machine) Build(key string) *Preparation {
	for _, p := range m.Preparations {
		if p.Key == key {
			return p
		}
	}
	return nil
}

// Receipts are m's builds that its worker reports under way, and the one it
// was last offered, with the disk each was admitted with.
func (m *Machine) Receipts(reports map[string]contract.EnvironmentPreparation, offered string) map[string]uint64 {
	var out map[string]uint64
	for _, p := range m.Preparations {
		if p.Key == offered || reports[p.Key].State == contract.EnvironmentBuilding {
			if out == nil {
				out = map[string]uint64{}
			}
			out[p.Key] = p.DiskBytes
		}
	}
	return out
}

// SetBuild replaces m's receipt for p's recipe.
func (m *Machine) SetBuild(p *Preparation) {
	m.Preparations = append(slices.DeleteFunc(slices.Clone(m.Preparations), func(o *Preparation) bool { return o.Key == p.Key }), p)
}

// File is one entry of the file reference index. Seen is the latest time a
// holder named the file or a holder finished; retention compares it.
type File struct {
	contract.OwnedFile
	Seen            time.Time `json:"seen"`
	Drop            bool      `json:"drop,omitempty"`
	SaveJob         string    `json:"save_job,omitempty"` // upload sentinel or job ID prefixed by a bit that flips on each name
	SaveReplaced    int64     `json:"save_replaced,omitempty"`
	SaveReplacement uint64    `json:"save_replacement_seq,omitempty"`
}

// PolicyDoc is the owner policy document and its revision.
type PolicyDoc struct {
	Revision uint64 `json:"revision"`
	// Every release so far refuses to open a queue whose YAML has a rule it
	// doesn't know. YAML leaves the newer rules out and Full has them all.
	YAML string `json:"yaml"`
	Full string `json:"full,omitempty"`
}

// Text is the document as its owner wrote it.
func (p PolicyDoc) Text() string { return cmp.Or(p.Full, p.YAML) }

// Use is one project's decayed slot-seconds for fair share.
type Use struct {
	Seconds float64   `json:"seconds"`
	At      time.Time `json:"at"`
}

// LogRow is one chunk of an attempt's output.
type LogRow struct {
	Job       string        `json:"job"`
	Attempt   int           `json:"attempt"`
	At        time.Time     `json:"at"`
	Text      string        `json:"text"`
	Raw       []byte        `json:"raw,omitempty"`   // preserve non-UTF-8 and split code points
	End       int64         `json:"end,omitempty"`   // worker's stream offset after this chunk
	Apart     int64         `json:"apart,omitempty"` // LogSpan.Apart
	Tail      bool          `json:"tail,omitempty"`  // LogSpan.Tail
	Retention *LogRetention `json:"retention,omitempty"`
}

type LogRetention struct {
	Bytes   int64 `json:"bytes"`
	Removed int64 `json:"removed,omitempty"`
	Through int64 `json:"through,omitempty"` // sequence of the cumulative notice
}

func (r LogRow) Contents() string {
	if r.Raw != nil {
		return string(r.Raw)
	}
	return r.Text
}

// ---- typed access ------------------------------------------------------

func nanos(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixNano()
}

func live(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (t *Tx) PutJob(j *Job) error {
	if err := t.putEnvironment(j); err != nil {
		return err
	}
	if err := t.Put(Jobs, j.ID, storedRow(j), j.Spec.Project, live(!j.State.Terminal()), nanos(j.FinishedAt)); err != nil {
		return err
	}
	return t.updateCompletionJob(j)
}

func (t *Tx) Job(id string) (*Job, error) {
	var data json.RawMessage
	ok, err := t.Get(Jobs, id, &data)
	if !ok || err != nil {
		return nil, err
	}
	return t.DecodeJob(data)
}

// Jobs calls fn for each job matching where.
func (t *Tx) Jobs(where string, args []any, fn func(*Job) error) error {
	return t.Scan(Jobs, where, args, func(_ string, data []byte) error {
		j, err := t.DecodeJob(data)
		if err != nil {
			return err
		}
		return fn(j)
	})
}

// FinishedJobs calls fn with the ID and finish time (Unix nanoseconds) of up
// to limit jobs that finished after (after, afterID) and before before, in
// that order. It walks the finished-time index, so it reads only those rows.
func (t *Tx) FinishedJobs(after int64, afterID string, before int64, limit int, fn func(id string, finished int64) error) error {
	rows, err := t.tx.Query(`SELECT id, finished FROM jobs WHERE (finished, id) > (?, ?) AND finished < ? ORDER BY finished, id LIMIT ?`, after, afterID, before, limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var at int64
		if err := rows.Scan(&id, &at); err != nil {
			return err
		}
		if err := fn(id, at); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (t *Tx) PutAttempt(a *Attempt) error {
	return t.Put(Attempts, AttemptID(a.Ref), a, a.Ref.Job, live(a.Live()))
}

// AttemptID is the row ID of an attempt.
func AttemptID(r contract.AttemptRef) string { return r.Job + "/" + itoa(r.Attempt) }

func (t *Tx) Attempts(where string, args []any, fn func(*Attempt) error) error {
	return t.Scan(Attempts, where, args, func(_ string, data []byte) error {
		var a Attempt
		if err := json.Unmarshal(data, &a); err != nil {
			return err
		}
		return fn(&a)
	})
}

func (t *Tx) PutSubmission(s *Submission) error {
	return t.Put(Submissions, SubmissionID(s.Project, s.Key), s)
}

func (t *Tx) Submission(project, key string) (*Submission, error) {
	var s Submission
	ok, err := t.Get(Submissions, SubmissionID(project, key), &s)
	if !ok || err != nil {
		return nil, err
	}
	return &s, nil
}

func (t *Tx) PutMachine(m *Machine) error { return t.Put(Machines, m.ID, m) }

// DeleteMachine forgets the inventory and the machine's deletion obligations.
// It returns changed live attempts so the caller can update its memory.
func (t *Tx) DeleteMachine(id string) ([]string, error) {
	var waived []*Attempt
	if err := t.Attempts(`json_extract(data, '$.machine') = ? AND json_extract(data, '$.ended_at') IS NOT NULL
		AND (json_extract(data, '$.private_data') = 1 OR EXISTS (
			SELECT 1 FROM jobs WHERE id = attempts.job AND json_extract(jobs.data, '$.spec.worker_data') = ?
		))`, []any{id, contract.WorkerDataEphemeral}, func(a *Attempt) error {
		if a.OwesDeletion(contract.WorkerDataEphemeral) {
			waived = append(waived, a)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	var live []string
	for _, a := range waived {
		a.DeletionWaived = true
		if err := t.PutAttempt(a); err != nil {
			return nil, err
		}
		if a.Live() {
			live = append(live, AttemptID(a.Ref))
		}
	}
	if err := t.Delete(Machines, id); err != nil {
		return nil, err
	}
	_, err := t.Expire(Settings, deletionRange+" AND json_extract(data, '$.machine') = ?",
		expiredDeletionPrefix, expiredDeletionEnd, id)
	return live, err
}

// Use the existing settings table so the previous release can open and
// preserve these records without a schema change.
const (
	expiredDeletionPrefix = "core.expired-deletion/"
	expiredDeletionEnd    = "core.expired-deletion0"
	deletionRange         = "id >= ? AND id < ?"
)

// ExpiredDeletion is the portion of an expired attempt needed for private
// cleanup. Its key is the attempt ref. SettledAt keeps receipt retries
// idempotent for a retention window, without retaining the receipt body.
type ExpiredDeletion struct {
	Machine         string `json:"machine"`
	ResultAccepted  bool   `json:"result_accepted,omitempty"`
	ResultAbandoned bool   `json:"result_abandoned,omitempty"`
	SettledAt       int64  `json:"settled_at,omitempty"` // queue time, Unix nanoseconds
}

func (t *Tx) ExpiredDeletion(ref contract.AttemptRef) (ExpiredDeletion, bool, error) {
	var d ExpiredDeletion
	ok, err := t.Get(Settings, expiredDeletionPrefix+AttemptID(ref), &d)
	return d, ok, err
}

func (t *Tx) PutExpiredDeletion(ref contract.AttemptRef, d ExpiredDeletion) error {
	return t.Put(Settings, expiredDeletionPrefix+AttemptID(ref), d)
}

func (t *Tx) PruneSettledDeletions(cutoff time.Time, limit int) (int64, error) {
	return t.Expire(Settings, `id IN (
		SELECT id FROM settings WHERE `+deletionRange+`
		AND json_extract(data, '$.settled_at') < ? LIMIT ?
	)`, expiredDeletionPrefix, expiredDeletionEnd, cutoff.UnixNano(), limit)
}

// SeeFiles records that holders named refs at time at. A file keeps every
// owner it was ever named for. A new name clears a pending drop.
func (t *Tx) SeeFiles(at time.Time, refs ...contract.OwnedFile) error {
	return t.seeFiles(at, "", refs...)
}

const newSaveUpload = "upload"

// SeeUpload can mark a new digest as available for an exclusive save.
func (t *Tx) SeeUpload(at time.Time, refs ...contract.OwnedFile) error {
	return t.seeFiles(at, newSaveUpload, refs...)
}

// SeeCheckpoint keeps exclusive use only for a new upload or the same job's
// rolling save. An ordinary name or another job ends that eligibility.
func (t *Tx) SeeCheckpoint(at time.Time, job string, refs ...contract.OwnedFile) error {
	return t.seeFiles(at, job, refs...)
}

func (t *Tx) seeFiles(at time.Time, saveJob string, refs ...contract.OwnedFile) error {
	if !t.write {
		return errReadOnly
	}
	var rows []File
	named := map[string]int{}
	for _, r := range refs {
		if r.SHA256 == "" {
			continue
		}
		i, ok := named[r.SHA256]
		if r.For == nil {
			r.For = nobody
		}
		if !ok {
			named[r.SHA256] = len(rows)
			row := File{OwnedFile: r, Seen: at}
			if saveJob == newSaveUpload {
				row.SaveJob = newSaveUpload
			}
			rows = append(rows, row)
		} else if was := rows[i].For; !maps.Equal(was, r.For) {
			rows[i].For = maps.Clone(r.For)
			maps.Copy(rows[i].For, was)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	data, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	// Storing the bytes of a file again names nobody, so it changes nothing
	// about whose the file is.
	// A row from an earlier release says that its owners weren't noted.
	const had = `CASE WHEN json_type(CAST(files.data AS TEXT), '$.for') IS NULL THEN json_set(CAST(files.data AS TEXT), '$.for', json('{"` + contract.OwnersEarlier + `":1}')) ELSE CAST(files.data AS TEXT) END`
	const sent = `CASE json_extract(CAST(excluded.data AS TEXT), '$.for') WHEN '{}' THEN json_remove(CAST(excluded.data AS TEXT), '$.for') ELSE CAST(excluded.data AS TEXT) END`
	const merged = `json_remove(CASE WHEN files.seen <= excluded.seen
		THEN json_patch(` + had + `, ` + sent + `)
		ELSE json_patch(` + sent + `, ` + had + `) END, '$.drop', '$.save_job', '$.save_replaced', '$.save_replacement_seq')`
	const priorSave = `json_extract(CAST(files.data AS TEXT), '$.save_job')`
	_, err = t.affected(`INSERT INTO files(id, data, seen)
		SELECT json_extract(value, '$.sha256'), CAST(value AS BLOB), ? FROM json_each(?) WHERE true
		ON CONFLICT(id) DO UPDATE SET seen=max(files.seen, excluded.seen), data=CAST(CASE
			WHEN ? NOT IN ('', '`+newSaveUpload+`') AND (`+priorSave+` = '`+newSaveUpload+`' OR substr(`+priorSave+`, 2) = ?)
			THEN json_set(`+merged+`, '$.save_job', (CASE substr(`+priorSave+`, 1, 1) WHEN '0' THEN '1' ELSE '0' END) || ?)
			ELSE `+merged+` END AS BLOB)`, at.UnixNano(), string(data), saveJob, saveJob, saveJob)
	return err
}

// ReplaceCheckpoint dates the old files in the transaction that accepts their
// successor. Naming a file in the new save clears the date.
func (t *Tx) ReplaceCheckpoint(at time.Time, job string, owners map[string]int, refs []contract.FileRef) error {
	if !t.write {
		return errReadOnly
	}
	data, err := json.Marshal(refs)
	if err != nil {
		return err
	}
	ownerData, err := json.Marshal(owners)
	if err != nil {
		return err
	}
	// The checkpoint's job update makes this a new commit. The backup
	// identifies the committed snapshot by this same sequence.
	_, err = t.affected(`UPDATE files
		SET data=CAST(json_set(CAST(data AS TEXT), '$.save_replaced', ?,
			'$.save_replacement_seq', coalesce((SELECT value FROM meta WHERE key='seq'), 0) + 1) AS BLOB)
		WHERE id IN (SELECT json_extract(value, '$.sha256') FROM json_each(?))
		AND substr(json_extract(CAST(data AS TEXT), '$.save_job'), 2) = ?
		AND NOT EXISTS (
			SELECT key FROM json_each(CAST(files.data AS TEXT), '$.for')
			EXCEPT SELECT key FROM json_each(?)
		)`, at.UnixNano(), string(data), job, string(ownerData))
	return err
}

// DropFiles requests early reclamation without changing when a file was seen.
func (t *Tx) DropFiles(at time.Time, refs ...contract.FileRef) error {
	for _, r := range refs {
		var row File
		ok, err := t.Get(Files, r.SHA256, &row)
		if err != nil {
			return err
		}
		if !ok {
			row = File{OwnedFile: contract.OwnedFile{FileRef: r, For: nobody}, Seen: at}
		}
		if row.Drop {
			continue
		}
		if row.For == nil {
			row.For = map[string]int{contract.OwnersEarlier: 1}
		}
		row.Drop = true
		if err := t.Put(Files, r.SHA256, row, row.Seen.UnixNano()); err != nil {
			return err
		}
	}
	return nil
}

const dropField = `json_extract(CAST(data AS TEXT), '$.drop')`
const dropRequested = dropField + ` = 1`
const saveReplacedField = `json_extract(CAST(data AS TEXT), '$.save_replaced')`

// Older queues merge unknown fields during a name or reupload. Discard
// checkpoint evidence they leave untouched, even at the same clock tick.
// A drop request from an interrupted sender must not bypass the grace and
// backup checks for an already retired save, including after rollback.
const protectSave = `CREATE TRIGGER IF NOT EXISTS files_protect_save
	AFTER UPDATE OF seen ON files
	WHEN (json_extract(CAST(new.data AS TEXT), '$.save_job') =
		json_extract(CAST(old.data AS TEXT), '$.save_job')
		AND coalesce(json_extract(CAST(new.data AS TEXT), '$.drop'), 0) != 1)
		OR (json_extract(CAST(old.data AS TEXT), '$.save_replaced') IS NOT NULL
			AND json_extract(CAST(new.data AS TEXT), '$.drop') = 1)
	BEGIN
		UPDATE files SET data=CASE WHEN json_extract(CAST(new.data AS TEXT), '$.drop') = 1 THEN old.data
			ELSE CAST(json_remove(CAST(new.data AS TEXT),
				'$.save_job', '$.save_replaced', '$.save_replacement_seq') AS BLOB) END WHERE id=new.id;
	END`

// FileCandidates reads the ordinary expiry backlog and requests for early removal.
func (t *Tx) FileCandidates(before time.Time, replaced int64, visit func(File) error) error {
	return t.Scan(Files, "seen < ? OR "+dropRequested+" OR "+saveReplacedField+" <= ?", []any{before.UnixNano(), replaced}, func(_ string, data []byte) error {
		var f File
		if err := json.Unmarshal(data, &f); err != nil {
			return err
		}
		return visit(f)
	})
}

// nobody owns an upload until something names it.
var nobody = map[string]int{}

// Dropped is the legacy timestamp for a request to remove a file early.
var Dropped = time.Unix(0, 1).UTC()

// Ledger appends job's entry e. A row keeps only what the queue records;
// the sequence is the row number, and a reply derives the rest.
func (t *Tx) Ledger(job string, e contract.LedgerEntry) error {
	_, err := t.Append(Ledger, ledgerRow{At: e.At, Attempt: e.Attempt, Machine: e.Machine, Session: e.Session, Kind: e.Kind, Reason: e.Reason, State: e.State}, job)
	return err
}

// ledgerRow is a stored ledger entry; it decodes as a contract.LedgerEntry.
type ledgerRow struct {
	At      time.Time `json:"at"`
	Attempt int       `json:"attempt"`
	Machine string    `json:"machine,omitempty"`
	Session string    `json:"session,omitempty"`
	Kind    string    `json:"kind"`
	Reason  string    `json:"reason,omitempty"`
	State   string    `json:"state,omitempty"`
}

func (t *Tx) Observe(o contract.Observation) error {
	_, err := t.Append(Observations, o, o.At.UnixNano())
	return err
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

// Trial is one internal run of a job in a form not yet shown right. Its
// output is compared with the job's own accepted result.
type Trial struct {
	Job     string           `json:"job"`    // the run itself
	Source  string           `json:"source"` // the job whose result is the reference
	Work    contract.WorkKey `json:"work"`
	Program contract.WorkKey `json:"program"` // the kind of work the verdict is for
	Variant string           `json:"variant"` // VariantKeyOn the machine
	Machine string           `json:"machine"`
	Kind    string           `json:"kind"` // contract.TrialCheck or TrialNoise

	Check      string               `json:"check,omitempty"` // a noise run's ordinary run
	Noise      []string             `json:"noise,omitempty"` // earlier noise runs, which did not settle it
	NeedsNoise bool                 `json:"needs_noise,omitempty"`
	Report     *contract.FormReport `json:"report,omitempty"`
	Failed     string               `json:"failed,omitempty"` // the program failed there
}
