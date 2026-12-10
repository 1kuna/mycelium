package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"mycelium/v7/contract"
)

// Job is one job's stored facts. Reasons, status and estimates are never
// stored; they are computed when asked.
type Job struct {
	PipelineMember *contract.PipelineMember     `json:"pipeline_member,omitempty"`
	PipelineLaunch *contract.PipelineLaunch     `json:"pipeline_launch,omitempty"`
	PipelineTasks  map[string]map[string]string `json:"pipeline_tasks,omitempty"`
	PipelineNames  []string                     `json:"pipeline_names,omitempty"`
	PipelineUnits  int                          `json:"pipeline_units,omitempty"`
	ID             string                       `json:"id"`
	Spec           contract.Spec                `json:"spec"` // folded and validated; no Advanced
	WorkRecipe     contract.WorkKey             `json:"-"`    // cached sibling execution identity (command + env)
	MemoryRecipe   contract.WorkKey             `json:"-"`    // cached identity of the immutable spec
	State          contract.JobState            `json:"state"`
	Revision       uint64                       `json:"revision"`
	Queued         time.Time                    `json:"queued"`
	WaitingSince   time.Time                    `json:"waiting_since"`
	Front          int                          `json:"front,omitempty"`
	Fingerprint    string                       `json:"fingerprint,omitempty"`
	Notify         string                       `json:"notify,omitempty"` // completion target (--notify)

	Attempt         int       `json:"attempt"`                // current attempt
	LastGranted     int       `json:"last_granted,omitempty"` // previous high-water if custody returned to an earlier attempt
	Starts          int       `json:"starts"`
	Losses          int       `json:"losses"`
	InfraRetries    int       `json:"infrastructure_retries"`
	Preemptions     int       `json:"preemption_count"`
	PlannedStops    int       `json:"planned_stops"`
	LastPlannedStop time.Time `json:"last_planned_stop,omitzero"`
	InteractiveTurn string    `json:"interactive_turn,omitempty"` // machine that yielded an interactive resident
	// Refused counts each machine's deterministic launch refusals for this
	// job (a failed build, a runner that can't start it) since its last
	// start there.
	Refused map[string]int `json:"refused,omitempty"`

	Pause         *contract.JobPause `json:"pause,omitempty"`
	PauseRevision uint64             `json:"pause_revision"`
	NeedsYou      string             `json:"needs_you,omitempty"` // detail of a core-set needs_you wait
	StartBy       *time.Time         `json:"start_by,omitempty"`  // production start deadline, set when the job becomes ready
	PausedAt      *time.Time         `json:"paused_at,omitempty"` // when the current pause began

	// StartWait is since when a production job's relative start window waits
	// for room or for a release it caused; StartBy moves on meanwhile.
	StartWait *time.Time `json:"start_wait,omitempty"`

	FinishedAt  *time.Time `json:"finished_at,omitempty"`
	CancelledAt *time.Time `json:"cancelled_at,omitempty"`
	// CancelAcked is when a cancel first reached this job after it had
	// already finished: the job stays as it finished, and every cancel-ack
	// echoes this time (r6.77's acknowledged_at). Nothing else reads it.
	CancelAcked *time.Time      `json:"cancel_acked_at,omitempty"`
	ExitCode    *int            `json:"exit_code,omitempty"`
	Cause       *contract.Cause `json:"cause,omitempty"`
	Reason      string          `json:"reason,omitempty"` // terminal or cancellation text
	Diagnostic  string          `json:"diagnostic_code,omitempty"`

	Outputs    contract.FileManifest     `json:"outputs,omitempty"`
	Checkpoint *Checkpoint               `json:"checkpoint,omitempty"` // newest accepted generation
	Parent     string                    `json:"parent,omitempty"`     // fan-out parent
	Piece      string                    `json:"piece,omitempty"`      // piece key under Parent
	Children   []string                  `json:"children,omitempty"`   // fan-out pieces, in declared order
	PiecesRan  bool                      `json:"pieces_ran,omitempty"` // a finished fan-out: some piece ever started
	Dependency *contract.DependencyState `json:"dependency,omitempty"`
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

// Checkpoint is one accepted checkpoint generation and where it was written.
type Checkpoint struct {
	Generation  int64                    `json:"generation"`
	Files       contract.FileManifest    `json:"files"`
	Marker      contract.FileRef         `json:"marker"`
	Target      contract.ExecutionTarget `json:"target"`
	SaveSeconds float64                  `json:"save_seconds,omitempty"`
	Attempt     int                      `json:"attempt"`
	Machine     string                   `json:"machine,omitempty"`
	At          time.Time                `json:"at"`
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
	PipelineTiming     *contract.PipelineTiming         `json:"pipeline_timing,omitempty"`
	PipelineDispatched bool                             `json:"pipeline_dispatched,omitempty"`
	PipelineReplica    bool                             `json:"pipeline_replica,omitempty"`
	PipelineLeases     []contract.AttemptRef            `json:"pipeline_leases,omitempty"`
	Resident           *contract.AttemptRef             `json:"resident_attempt,omitempty"`
	WorkerBuild        string                           `json:"worker_build,omitempty"`
	ModelReadyAt       *time.Time                       `json:"model_ready_at,omitempty"`
	Drain              bool                             `json:"pipeline_drain,omitempty"`
	DrainAt            *time.Time                       `json:"pipeline_drain_at,omitempty"`
	Ref                contract.AttemptRef              `json:"ref"`
	Machine            string                           `json:"machine"`
	Session            string                           `json:"session"`
	Variant            int                              `json:"variant"`
	VariantKey         string                           `json:"variant_key"`
	Target             contract.ExecutionTarget         `json:"target"`
	Devices            []string                         `json:"devices,omitempty"`
	Whole              bool                             `json:"whole_devices,omitempty"` // holds its devices whole (contract.SharesDevice)
	Unsent             bool                             `json:"unsent,omitempty"`        // first start directive has never been sent
	GrantOrder         int                              `json:"grant_order,omitempty"`   // rank order among grants from one plan
	Backfill           bool                             `json:"backfill,omitempty"`      // admitted as movable backfill behind a fence
	Cores              float64                          `json:"cores"`
	Expected           map[string]uint64                `json:"expected,omitempty"`
	MemorySources      map[string]contract.MemorySource `json:"memory_sources,omitempty"`
	UnifiedMemory      bool                             `json:"unified_memory,omitempty"`
	Prepare            bool                             `json:"prepare,omitempty"`
	Class              string                           `json:"class"`
	Resumable          bool                             `json:"resumable,omitempty"`

	GrantedAt         time.Time                    `json:"granted_at"`
	StartedAt         *time.Time                   `json:"started_at,omitempty"`
	ExpiredAt         *time.Time                   `json:"expired_at,omitempty"`   // result authority suspended until recovery or a later offer
	PeerOffered       bool                         `json:"peer_offered,omitempty"` // an expired attempt has a replacement offer on another machine
	EndedAt           *time.Time                   `json:"ended_at,omitempty"`
	Phase             contract.AttemptPhase        `json:"phase,omitempty"`
	Reported          bool                         `json:"reported,omitempty"` // a check-in has listed it
	App               *AppProgress                 `json:"-"`                  // volatile: the job's newest progress report, never stored
	Stop              *StopOrder                   `json:"stop,omitempty"`
	Outcome           contract.Outcome             `json:"outcome,omitempty"`
	Cause             *contract.Cause              `json:"cause,omitempty"`
	Fault             *contract.Cause              `json:"fault,omitempty"`
	Released          bool                         `json:"released,omitempty"`
	Kept              contract.FileManifest        `json:"kept,omitempty"`
	ResultTransferred bool                         `json:"result_transferred,omitempty"` // the queue committed an ephemeral attempt result
	Deletion          *contract.DeletionReceipt    `json:"deletion,omitempty"`
	LastSave          time.Time                    `json:"last_save,omitzero"`
	Peaks             map[string]contract.PoolPeak `json:"peaks,omitempty"`
	PeakSamples       map[string]uint64            `json:"peak_samples,omitempty"`
	MemoryAtStop      *contract.MemoryStopReading  `json:"memory_at_stop,omitempty"`
	WorkerStop        contract.StopCause           `json:"worker_stop,omitempty"`
	WorkerStopAt      time.Time                    `json:"worker_stop_at,omitzero"`
	WorkerStopBy      time.Time                    `json:"worker_stop_by,omitzero"`
}

// Live reports whether the attempt may still hold its machine.
func (a *Attempt) Live() bool { return !a.Released }

// Executable reports whether this grant can still run and publish.
func (a *Attempt) Executable() bool { return a.EndedAt == nil && a.ExpiredAt == nil }

// StopKind includes worker-local stops and drains persisted by older queues.
func (a *Attempt) StopKind() contract.StopCause {
	if a.Stop != nil {
		return a.Stop.Cause
	}
	if a.WorkerStop != "" {
		return a.WorkerStop
	}
	if a.Drain {
		return contract.StopDrain
	}
	return ""
}

// StopOrder is a committed stop through the one move path.
type StopOrder struct {
	AcknowledgedAt *time.Time         `json:"acknowledged_at,omitempty"` // first resident check-in acknowledging the stop
	Cause          contract.StopCause `json:"cause"`
	Save           bool               `json:"save,omitempty"`
	Grace          time.Duration      `json:"grace,omitempty"`
	At             time.Time          `json:"at"`
	By             time.Time          `json:"by,omitzero"` // placement window; retained across changes in stop cause
	OverdueYield   bool               `json:"overdue_yield,omitempty"`
	For            string             `json:"for,omitempty"`
	Kill           bool               `json:"kill,omitempty"`
	RAMAtReserve   bool               `json:"ram_at_reserve,omitempty"` // a planner memory move used a measured RAM shortage
}

// Submission binds (project, submission_key) to one job, or reserves the key
// as cancelled before any job was submitted under it.
type Submission struct {
	Project     string     `json:"project"`
	Key         string     `json:"key"`
	Fingerprint string     `json:"fingerprint,omitempty"`
	Legacy      string     `json:"legacy_fingerprint,omitempty"` // an imported binding: r6.77's as-submitted fingerprint
	Job         string     `json:"job,omitempty"`
	CancelledAt *time.Time `json:"cancelled_at,omitempty"`
}

// Fingerprint identifies a submission's content: the folded, normalized spec
// without its key and authoring origin. An identical repeat under the same
// key returns the bound job; a different fingerprint is a conflict.
func Fingerprint(s contract.Spec) string {
	s.SubmissionKey, s.AuthoringOrigin = "", ""
	data, _ := json.Marshal(s)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// SubmissionID is the row ID of a (project, key) pair.
func SubmissionID(project, key string) string { return project + "\x00" + key }

// Machine is a machine's durable identity and operator state. Live readings
// stay in memory.
type Machine struct {
	ID             string             `json:"id"`
	Session        string             `json:"session,omitempty"`
	Previous       []string           `json:"previous_sessions,omitempty"` // sessions Session took over that custody may still name; see core.Checkin
	Version        string             `json:"version,omitempty"`
	Inventory      contract.Inventory `json:"inventory"`
	Role           string             `json:"role,omitempty"`
	Off            string             `json:"off,omitempty"`
	ExpectedReturn *time.Time         `json:"expected_return,omitempty"`
	DevicesOff     map[string]string  `json:"devices_off,omitempty"`
	Leaving        bool               `json:"leaving,omitempty"`
	FirstSeen      time.Time          `json:"first_seen"`
	MemoryStopAt   time.Time          `json:"memory_stop_at,omitzero"` // worker clock; admit only on a later RAM reading
}

// File is one entry of the file reference index. Seen is the latest time a
// holder named the file or a holder finished; retention compares it.
type File struct {
	contract.FileRef
	Seen time.Time `json:"seen"`
}

// PolicyDoc is the owner policy document and its revision.
type PolicyDoc struct {
	Revision uint64 `json:"revision"`
	YAML     string `json:"yaml"`
}

// Use is one project's decayed slot-seconds for fair share.
type Use struct {
	Seconds float64   `json:"seconds"`
	At      time.Time `json:"at"`
}

// LogRow is one chunk of an attempt's output.
type LogRow struct {
	Job     string    `json:"job"`
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
	Text    string    `json:"text"`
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
	if err := t.Put(Jobs, j.ID, j, j.Spec.Project, live(!j.State.Terminal()), nanos(j.FinishedAt)); err != nil {
		return err
	}
	return t.updateCompletionJob(j)
}

func (t *Tx) Job(id string) (*Job, error) {
	var j Job
	ok, err := t.Get(Jobs, id, &j)
	if !ok || err != nil {
		return nil, err
	}
	return &j, nil
}

// Jobs calls fn for each job matching where.
func (t *Tx) Jobs(where string, args []any, fn func(*Job) error) error {
	return t.Scan(Jobs, where, args, func(_ string, data []byte) error {
		var j Job
		if err := json.Unmarshal(data, &j); err != nil {
			return err
		}
		return fn(&j)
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

// SeeFiles records that a holder named refs at time at.
func (t *Tx) SeeFiles(at time.Time, refs ...contract.FileRef) error {
	for _, r := range refs {
		if r.SHA256 == "" {
			continue
		}
		var f File
		ok, err := t.Get(Files, r.SHA256, &f)
		if err != nil {
			return err
		}
		if ok && !f.Seen.Before(at) {
			continue
		}
		f = File{FileRef: r, Seen: at}
		if err := t.Put(Files, r.SHA256, f, at.UnixNano()); err != nil {
			return err
		}
	}
	return nil
}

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
