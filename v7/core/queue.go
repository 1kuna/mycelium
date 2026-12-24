// Package core is the queue authority. It implements contract.Queue over
// package store: facts live in SQLite and in memory, everything else (job
// replies, reasons, status, estimates) is computed when asked.
//
// Locking: q.mu guards memory and orders standalone decisions. SQLite writes
// release the memory lock. Methods that verify bytes take a snapshot under
// the lock, call Blobs.Stat outside it, and recheck their fence inside it.
package core

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/localfs"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

// Config wires the queue. Blobs, Planner, Learn and Variants are other
// pieces' code, injected by package cmd.
type Config struct {
	DB          string // SQLite path
	Clock       contract.Clock
	Blobs       contract.Blobs                               // Stat outside the lock only
	CheckInputs func(context.Context, contract.Spec) []error // outside the lock only
	Planner     contract.Planner
	Watch       func(contract.Snapshot, contract.Plan)                         // sees each committed plan, under the lock; optional
	Show        func(contract.Snapshot, contract.Plan, []contract.Observation) // sees the queue and its finished runs at least each tick; it must only take a note; optional
	Learn       func(prior *learn.State, obs []contract.Observation, now time.Time) contract.Estimator
	Variants    contract.VariantCompiler
	RebuildFor  []string // GPU platforms jobs may be rebuilt for; nil for the default, empty for none
	Portability contract.JobPortabilityFunc
	Register    func(contract.Extension) (contract.Extension, error) // validates an extension and computes its digest
	// LegacyFingerprint is r6.77's fingerprint of a folded spec as
	// submitted; keyed bindings imported from r6.77 are matched by it.
	LegacyFingerprint func(contract.Spec) string
	FileRetention     time.Duration // default 72h; 0 keeps everything
	StoreHost         string        // worker colocated with the queue file store
	StoreVolume       func() string // cached filesystem identity; no I/O under q.mu
	StoreDemand       func() uint64 // atomic read of upload admission demand

}

// DefaultFileRetention is MY-47's 72 hours.
const DefaultFileRetention = 72 * time.Hour

// Queue is the queue authority.
type Queue struct {
	checkinHints
	wakes time.Duration // how long jobs have taken to go on from a copy, at worst, less a tenth for each since
	retentionHealth
	legacyPlacement bool           // legacy replicated decisions must reproduce the committed roots
	legacyResume    bool           // only unversioned replicated grants and delivery
	buildTiers      map[string]int // current competing recipes on a private check-in image
	cfg             Config
	db              *store.DB
	clock           contract.Clock

	mu           queueLock
	pending      *txn                  // reserved standalone write; only its machine fences are read during I/O
	jobs         map[string]*store.Job // non-terminal jobs
	variants     map[string][]contract.Variant
	planInputs   map[string]*liveJob
	pieces       map[string]accepted           // live fan-out parent -> its succeeded pieces
	specRefusals map[string]*contract.APIError // job -> why the variant compiler refuses its spec
	attempts     map[string]*store.Attempt     // attempts not yet proven released
	machines     map[string]*machine
	exts         map[string]contract.Extension // by digest
	latestExt    map[string]string             // extension name -> most recently registered digest
	demand       demand
	approvals    []contract.ParityApproval
	policy       contract.Policy
	policyDoc    store.PolicyDoc
	usage        map[string]store.Use
	obs          []contract.Observation // retained observations, oldest first
	trials       []store.Trial          // form checks without a verdict yet
	judging      atomic.Bool            // one comparison at a time, outside mu
	// What private said of jobs others come from, in this pass and the one before.
	privateJobs, privateBefore map[string]bool
	learned                    *learn.State // observations folded when their records expired
	estimator                  contract.Estimator
	estAt                      int // len(obs) the estimator was built from
	plan                       contract.Plan
	portAdvice                 plan.PortAdvice
	fleet                      contract.FleetRelease
	moved                      *contract.QueueMove // the replicated queue this one continues; set only while opening
	following                  map[string]follower // machines still sending that queue's numbered rounds
	openedAt                   time.Time
	condemned                  map[string]bool   // files condemned by the last CondemnFiles call
	fence                      map[string]uint64 // file -> epoch of its last condemnation change
	epoch                      uint64            // rises with every CondemnFiles call
	named                      map[string]bool   // files commits named while CondemnFiles scans the index; nil otherwise
	sweep                      sync.Mutex        // serializes changes to the active file sweep
	sweepBefore                time.Time         // index cutoff of the active sweep
	dropped                    chan struct{}     // FilesDropped

	planPolicyRevision uint64
	placementVersion   atomic.Uint64 // durable commits and volatile worker samples invalidate idle advice

	capacitySpells map[projectSlot]time.Time // first observation of each project's open idle spell

	// Check-in arrivals must be recorded even when the queue writer stalls.
	// contactMu protects only this in-memory registry and never acquires mu.
	contactMu sync.Mutex
	contacts  map[string]machineContact

	planMu   sync.Mutex // one plan pass at a time
	dirty    bool
	planning bool
	closed   bool
	wg       sync.WaitGroup

	evmu     sync.Mutex
	lastSeq  uint64
	subs     map[*subscriber]bool // nil once the queue closes
	retained retainedJobs
}

// A standalone decision owns the writer from staging through publication.
// During I/O, only check-ins may inspect the still-committed state. Hand
// off directly to the oldest waiter in each class, alternating when both
// have work. Arrivals cannot take a turn already promised to a waiter.
type queueLock struct {
	state              sync.Mutex
	reserved           bool // outside the lock for I/O or handing off to the next owner
	checkins, ordinary []chan struct{}
	ordinaryNext       bool
}

func (m *queueLock) Lock() {
	m.state.Lock()
	if m.reserved {
		m.wait(&m.ordinary)
	}
}

func (m *queueLock) TryLock() bool {
	if !m.state.TryLock() {
		return false
	}
	if m.reserved {
		m.state.Unlock()
		return false
	}
	return true
}

func (m *queueLock) wait(line *[]chan struct{}) {
	turn := make(chan struct{})
	*line = append(*line, turn)
	m.state.Unlock()
	<-turn
	m.state.Lock()
}

func (m *queueLock) Unlock() {
	switch {
	case len(m.ordinary) > 0 && (m.ordinaryNext || len(m.checkins) == 0):
		close(m.ordinary[0])
		m.ordinary = m.ordinary[1:]
		m.ordinaryNext = false
	case len(m.checkins) > 0:
		close(m.checkins[0])
		m.checkins = m.checkins[1:]
		m.ordinaryNext = true
	default:
		m.reserved = false
		m.ordinaryNext = false
	}
	m.state.Unlock()
}

// Keep the decision reserved even if the store rolls back. The caller
// regains exclusive access before handling either result.
func (m *queueLock) outside(fn func()) {
	m.reserved = true
	m.state.Unlock()
	defer m.state.Lock()
	fn()
}

// machine is one machine's durable record plus its live, volatile state.
type machine struct {
	rec      store.Machine
	sample   contract.Sample
	lastSeen time.Time // zero: not heard from since the queue opened
	period   time.Duration
	gaps     []time.Duration
	ready    []string
	cached   []string
	round    uint64 // committed worker receipt
	sender   string // the worker process whose check-in was applied last
	delivery uint64 // its number, on the plain queue
	reported int    // attempts listed by the last check-in
	lost     bool
	away     bool // see markAway

	unsized []contract.UnsizedRun // see contract.MachineView
	setUp   map[string]time.Time  // the same
	written map[contract.AttemptRef]written

	replanRAM         bool // a replicated reservation was refused pending a fresh reading
	custodyIncomplete bool // the worker can report exact custody but cannot accept starts
	inFlight          bool // the last round planned from carried evidence while its own was in flight

	setupPermits       int
	prewarm            bool
	supportsSharedHost bool
	preparing          bool   // offered or still held, including cancellation
	offered            string // recipe in the last reply, until the next report says what became of it
	buildRAM           uint64
	publicEnvironments bool
	environments       map[string]contract.EnvironmentPreparation
	buildStaging       map[string]uint64
	stagingRoot        *contract.WorkerVersion
}

func newQueue(cfg Config) (*Queue, error) {
	if cfg.Clock == nil || cfg.Planner == nil || cfg.Variants == nil || cfg.Register == nil || cfg.LegacyFingerprint == nil {
		return nil, errors.New("core: Clock, Planner, Variants, Register and LegacyFingerprint are required")
	}
	if cfg.FileRetention < 0 {
		cfg.FileRetention = DefaultFileRetention
	}
	q := queueImage(cfg)
	q.checkinHints.now = cfg.Clock.Now
	return q, nil
}

func queueImage(cfg Config) *Queue {
	if cfg.Planner == nil {
		cfg.Planner = plan.New()
	}
	return &Queue{
		cfg: cfg, clock: cfg.Clock,
		jobs: map[string]*store.Job{}, variants: map[string][]contract.Variant{}, pieces: map[string]accepted{}, specRefusals: map[string]*contract.APIError{},
		attempts: map[string]*store.Attempt{}, machines: map[string]*machine{},
		exts: map[string]contract.Extension{}, latestExt: map[string]string{}, usage: map[string]store.Use{},
		condemned: map[string]bool{}, fence: map[string]uint64{}, dropped: make(chan struct{}, 1),
		subs: map[*subscriber]bool{}, contacts: map[string]machineContact{},
	}
}

// Open opens the queue database, creating it in an empty state root.
func Open(cfg Config) (*Queue, error) {
	q, err := newQueue(cfg)
	if err != nil {
		return nil, err
	}
	if err := claimStateRoot(filepath.Dir(cfg.DB), filepath.Base(cfg.DB)); err != nil {
		return nil, err
	}
	db, err := store.Open(cfg.DB, cfg.Clock)
	if err != nil {
		return nil, err
	}
	q.db = db
	if err := q.migrateCustody(); err != nil {
		db.Close()
		return nil, err
	}
	if err := db.Read(q.load); err != nil {
		db.Close()
		return nil, err
	}
	if err := q.checkImport(); err != nil {
		db.Close()
		return nil, err
	}
	q.lastSeq = db.Seq()
	db.SubscribeStream(q.publish)
	if err := q.resolveOpened(); err != nil {
		q.Close()
		return nil, err
	}
	q.openedAt = q.clock.Now()
	return q, nil
}

// Damaged closes when the queue database is found corrupt, and DamageErr
// says where. The queue refuses every decision from then on.
func (q *Queue) Damaged() <-chan struct{} { return q.db.Damaged() }
func (q *Queue) DamageErr() error         { return q.db.Err() }

// ID names this queue: a move to it is signed for this number.
func (q *Queue) ID() uint64 { return q.db.ID() }

// Generation tells this queue from copies restored from its backups.
func (q *Queue) Generation() uint64 { return q.db.Generation() }

// StartServing starts the restart grace after preparing the listeners and
// release, so startup I/O cannot spend a worker's opportunity to report.
func (q *Queue) StartServing() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.openedAt = q.clock.Now()
}

// Backup copies one committed state to a new local file and checks it.
func (q *Queue) Backup(ctx context.Context, path string) (uint64, error) {
	return q.db.Backup(ctx, path)
}

// resolveOpened decides every waiting consumer as the queue opens. A stage
// imported, or written by an earlier build, whose producer has already
// finished settles now instead of waiting on it for good.
func (q *Queue) resolveOpened() error {
	var waiting []string
	rows := map[string]*store.Job{}
	err := q.db.Read(func(tx *store.Tx) error {
		for id, j := range q.jobs {
			a := j.Spec.After
			if !waitingForDependency(j) {
				continue
			}
			waiting = append(waiting, id)
			if q.jobs[a.Job] == nil {
				if err := readProducer(tx, a, rows); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil || len(waiting) == 0 {
		return err
	}
	slices.Sort(waiting)
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.tx(func(w *txn) error {
		w.rows = rows
		for _, id := range waiting {
			w.walk(jobTask{ID: id, Op: resolveDependency})
		}
		return nil
	})
}

// claimStateRoot writes the .myce-format marker into a new state root and
// refuses a non-empty root without it (MY-03). The marker is synced before it
// gets its name: a power cut that left it empty would keep the queue closed.
func claimStateRoot(dir, dbName string) error {
	marker := filepath.Join(dir, ".myce-format")
	if data, err := os.ReadFile(marker); err == nil {
		if got := strings.TrimSpace(string(data)); got != contract.StateFormat {
			return &contract.APIError{Status: 500, Code: "legacy_state_present", Message: "state root holds another format: " + got}
		}
		return nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".myce-format.tmp-") {
			continue // a power cut came before the marker was in place
		}
		// The file store (package files) shares the root: blobs, uploads, tmp;
		// so does the joining identity the installer carries over from r6.77.
		if name != dbName && name != dbName+"-wal" && name != dbName+"-shm" && name != dbName+".lock" && name != dbName+".checked" && name != "blobs" && name != "uploads" && name != "tmp" && name != "joining" && name != contract.FileStoreConfigName {
			message := "state root has no .myce-format marker, and it already holds " + name
			if name == "queue-backup.json" {
				message += "; move that file out, start the queue once, then put it back"
			}
			return &contract.APIError{Status: 500, Code: "legacy_state_present", Message: message}
		}
	}
	return localfs.WriteDurable(marker, []byte(contract.StateFormat))
}

func (q *Queue) load(tx *store.Tx) error {
	if err := tx.Jobs("live=1", nil, func(j *store.Job) error {
		j.MemoryRecipe = j.Spec.MemoryRecipe()
		q.jobs[j.ID] = j
		return nil
	}); err != nil {
		return err
	}
	parents := map[string]*store.Job{}
	programs := map[string]contract.WorkKey{}
	for _, j := range q.jobs {
		// Released attempts leave the live ledger. Restore a pending
		// handoff once, while loading the queue, from the last grant.
		if (j.PlannedStops > 0 || j.Checkpoint != nil) && (j.State == contract.StateQueued || j.State == contract.StatePaused) {
			var a store.Attempt
			id := store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})
			if _, err := tx.Get(store.Attempts, id, &a); err != nil {
				return err
			}
			j.YieldTo, j.CarryTo = yieldedTo(&a), carriesTo(&a)
		}
		var parent *store.Job
		if j.Parent != "" {
			parent = q.jobs[j.Parent]
			if parent == nil {
				if p, ok := parents[j.Parent]; ok {
					parent = p
				} else {
					var err error
					parent, err = tx.Job(j.Parent)
					if err != nil {
						return err
					}
					parents[j.Parent] = parent
				}
			}
		}
		j.WorkRecipe = workRecipe(j, parent)
		if j.Trial != nil {
			continue
		}
		root := cmp.Or(j.Parent, j.ID)
		if _, ok := programs[root]; !ok {
			spec := j.Spec
			if parent != nil {
				spec = parent.Spec
			}
			programs[root] = spec.ProgramRecipe()
		}
		if j.Program = programs[root]; parent != nil {
			j.Program = j.Spec.PieceProgram(programs[root], pieceArgs(j.Spec, parent.Spec), j.OwnInputs)
		}
	}
	for id, j := range q.jobs {
		if len(j.Children) == 0 {
			continue
		}
		out := newAccepted()
		for _, cid := range j.Children {
			c, err := tx.Job(cid)
			if err != nil {
				return err
			}
			if c != nil && c.State.Terminal() {
				out.count(c)
			}
		}
		q.pieces[id] = out
	}
	if err := tx.Attempts("live=1", nil, func(a *store.Attempt) error {
		// Older records have no measured window. Use the idle allowance
		// so their forecasts also stay fixed after the queue opens.
		if a.ReleaseBy.IsZero() {
			switch {
			case !a.WorkerStopAt.IsZero():
				a.ReleaseBy = a.WorkerStopAt.Add(a.WorkerStopGrace + 3*idlePeriod)
			case a.Stop != nil:
				a.ReleaseBy = a.Stop.At.Add(a.Stop.Grace + 3*idlePeriod)
			}
			if r := a.Replacement; r != nil && r.Until.Before(a.ReleaseBy) {
				a.ReleaseBy = r.Until
			}
		}
		q.attempts[store.AttemptID(a.Ref)] = a
		return nil
	}); err != nil {
		return err
	}
	if err := tx.Scan(store.Machines, "", nil, func(_ string, data []byte) error {
		m := &machine{}
		if err := json.Unmarshal(data, &m.rec); err != nil {
			return err
		}
		q.machines[m.rec.ID] = m
		q.bindContact(&m.rec)
		return nil
	}); err != nil {
		return err
	}
	if err := tx.ExtensionsInRegistrationOrder(func(e contract.Extension) {
		environment.RestoreExtensionFiles(&e) // older registrations stored them once
		q.exts[e.Digest] = e
		q.latestExt[e.Name] = e.Digest
	}); err != nil {
		return err
	}

	if err := tx.Scan(store.Usage, "", nil, func(id string, data []byte) error {
		var u store.Use
		err := json.Unmarshal(data, &u)
		q.usage[id] = u
		return err
	}); err != nil {
		return err
	}
	if _, err := tx.Get(store.Settings, learnedSetting, &q.learned); err != nil {
		return err
	}
	if _, err := tx.Get(store.Settings, trialsSetting, &q.trials); err != nil {
		return err
	}
	if err := q.loadObservations(tx); err != nil {
		return err
	}
	approvals, err := loadApprovals(tx)
	if err != nil {
		return err
	}
	q.approvals = approvals
	var doc store.PolicyDoc
	if _, err := tx.Get(store.Policies, "policy", &doc); err != nil {
		return err
	}
	p, err := parsePolicy([]byte(doc.YAML))
	if err != nil {
		return err
	}
	p.Revision = doc.Revision
	q.policy, q.policyDoc = p, doc
	if err := q.loadMove(tx); err != nil {
		return err
	}
	if _, err := tx.Get(store.Settings, contract.SettingRelease, &q.fleet); err != nil {
		return err
	}
	for id, j := range q.jobs {
		if !pipelineTask(j) {
			q.compile(id, j.Spec)
		}
	}
	return nil
}

// compile runs the variant compiler for job id. A spec it refuses after
// submission (an extension since removed, an imported job missing what v7
// needs) has no variants. The next tick settles the queued job as failed.
func (q *Queue) compile(id string, s contract.Spec) {
	v, err := q.compileVariants(s, q.extensionFor(s))
	if s.AuthoringOrigin == "pipeline_replica" {
		v = contract.ResidentVariants(v)
	}
	if len(q.rebuildFor()) == 0 && !q.runsRebuilt(id) {
		v = slices.DeleteFunc(v, func(v contract.Variant) bool { return v.Form != nil && v.Form.Check })
	}
	q.variants[id] = v
	delete(q.specRefusals, id)
	if err != nil {
		q.variants[id] = nil
		var e *contract.APIError
		if !errors.As(err, &e) {
			e = fieldErr("job_spec_invalid", "", "the job no longer resolves to an executable variant")
		}
		q.specRefusals[id] = e
	}
}

// Committed quorum decisions used only the extension's own minimums.
// Current placement also enforces the minimums on the submitted job.
func (q *Queue) compileVariants(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
	if q.legacyPlacement && x != nil {
		s.Needs.MinCPUCores, s.Needs.MinHostMemoryGB, s.Needs.MinDeviceMemoryGB = 0, 0, 0
		s.Disk = nil
	}
	return q.cfg.Variants(s, x)
}

func (q *Queue) extensionFor(s contract.Spec) *contract.Extension {
	if s.ExtensionDigest != "" {
		if e, ok := q.exts[s.ExtensionDigest]; ok {
			return &e
		}
	}
	return nil
}

// StartMigration uses the same publication cursor as standalone writes.
// The caller must stop following and close the journal before Queue.Close.
func (q *Queue) StartMigration() (*store.Journal, error) {
	return q.db.StartJournalWithLimit(1 << 30)
}

// Close stops background plan passes and closes the database.
func (q *Queue) Close() error {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.wg.Wait()
	q.evmu.Lock()
	for s := range q.subs {
		close(s.live)
	}
	q.subs = nil
	q.evmu.Unlock()
	return q.db.Close()
}

func newID() string {
	var b [8]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func apiErr(status int, code, msg string) *contract.APIError {
	return &contract.APIError{Status: status, Code: code, Message: msg}
}

func fieldErr(code, field, msg string) *contract.APIError {
	return &contract.APIError{Status: 400, Code: code, Field: field, Message: msg}
}

func tptr(t time.Time) *time.Time { return &t }

// ---- transactions --------------------------------------------------------

// txn collects one write. Records are copied on first touch, changed on the
// copy, written in one store transaction, and installed in memory only after
// the commit, so a failed write leaves memory as it was.
type txn struct {
	frontier        *[]jobTask
	family          *familyFold
	q               *Queue
	now             time.Time
	jobs            map[string]*store.Job
	before          map[string]jobVersion
	attempts        map[string]*store.Attempt
	machines        map[string]*store.Machine
	trials          []store.Trial // replaces q.trials when set
	order           []string      // job IDs in first-touch order
	extra           []func(*store.Tx) error
	usage           map[string]store.Use
	obs             []contract.Observation
	observed        []contract.AttemptRef
	see             []contract.FileRef
	drop            []contract.FileRef    // named by nobody from this write on
	pieces          map[string]accepted   // parent -> its succeeded pieces after this write
	notes           map[string]string     // job -> ledger reason for this write
	rows            map[string]*store.Job // finished rows read for this write before q.mu (read-only)
	custody         *custodyEffects       // detached, paged transaction
	preparing       *store.Tx             // leader's rollback-only transaction
	lookupErr       error
	checkinEvidence contract.Sample // incoming sample, still unpublished during reconciliation
	reportFence     string          // a check-in, sleep or removal also changes volatile state for this machine
	replanRAM       string          // machine that retired a superseded grant in this transaction
	kick            bool
	fleet           *contract.FleetRelease
}

// queueView binds lookups to the same snapshot as a decision or reply.
// Standalone callers open ordinary reads. The leader supplies the owner's
// preparation transaction or a version-checked read snapshot.
type queueView struct {
	pin *paged.View
	*Queue
	read        func(func(*store.Tx) error) error
	finished    *finishedJobs // terminal job index of a pinned member view
	statusPeaks *statusPeakIndex
}

// decision uses the same policy with immediate standalone commits or
// private staging for a single replicated proposal.
type decision struct {
	queueView
	change func(func(*txn) error) error
}

func (q *Queue) local() decision {
	return decision{queueView{Queue: q, read: q.db.Read}, q.tx}
}

// Seq shares the SQLite writer with journal and maintenance commits.
func (q *Queue) writerSeq() (seq uint64) {
	q.mu.outside(func() { seq = q.db.Seq() })
	return seq
}

// tx runs fn and commits its changes. The caller holds q.mu.
func (q *Queue) tx(fn func(w *txn) error) error {
	w, err := q.stage(fn)
	if err != nil || w == nil {
		return err
	}
	q.pending = w
	q.mu.outside(func() { _, err = q.db.Write(w.persist) })
	q.pending = nil
	if err != nil {
		return err
	}
	w.install()
	return nil
}

func (w *txn) replicated() bool {
	return w.preparing != nil || w.custody != nil
}

// job returns the writable copy of a job, loading a terminal one from the
// database; nil when unknown.
func (w *txn) job(id string) *store.Job {
	if j, ok := w.jobs[id]; ok {
		return j
	}
	// A failed job can still own a stopping attempt. Its final release
	// settles usage against the retained row in this decision's snapshot.
	var j *store.Job
	if w.custody != nil {
		j = w.view(id)
	} else if w.preparing == nil {
		j = w.q.lookup(id)
	} else if j = w.q.jobs[id]; j == nil {
		var err error
		j, err = w.preparing.Job(id)
		if err != nil {
			w.lookupErr = err
		}
	}
	if j == nil {
		return nil
	}
	return w.edit(j)
}

// edit takes the first writable copy of an already resolved job.
func (w *txn) edit(j *store.Job) *store.Job {
	c := *j
	w.jobs[j.ID], w.before[j.ID] = &c, versionOf(j)
	w.order = append(w.order, j.ID)
	return &c
}

// view is a job as this write sees it, loading nothing: touched in this
// write, live in memory, or a row read for the write before the lock. Read
// only; change a job through job.
func (w *txn) view(id string) *store.Job {
	if j := w.jobs[id]; j != nil {
		return j
	}
	if j := w.q.jobs[id]; j != nil {
		return j
	}
	return w.rows[id]
}

func (w *txn) create(j *store.Job) {
	w.jobs[j.ID], w.before[j.ID] = j, jobVersion{}
	w.order = append(w.order, j.ID)
}

func (w *txn) attempt(id string) *store.Attempt {
	if a, ok := w.attempts[id]; ok {
		return a
	}
	a := w.q.attempts[id]
	if a == nil {
		return nil
	}
	c := *a
	w.attempts[id] = &c
	return &c
}

func (w *txn) machine(id string) *store.Machine {
	if m, ok := w.machines[id]; ok {
		return m
	}
	m := w.q.machines[id]
	if m == nil {
		return nil
	}
	c := m.rec
	w.machines[id] = &c
	return &c
}

func (w *txn) note(job, reason string) { w.notes[job] = reason }

// log commits a log row with the rest of the write, so a replay cannot
// duplicate it.
func (w *txn) log(row store.LogRow) {
	if w.custody != nil {
		w.custody.Logs = append(w.custody.Logs, row)
		return
	}
	w.extra = append(w.extra, func(tx *store.Tx) error {
		_, err := tx.Append(store.Logs, row, row.Job, row.At.UnixNano())
		return err
	})
}

// stage computes the private copies for one decision. The caller holds
// q.mu and discards the whole transaction on any preparation failure.
func (q *Queue) stage(fn func(*txn) error) (*txn, error) {
	w := &txn{q: q, now: q.clock.Now(), jobs: map[string]*store.Job{}, before: map[string]jobVersion{},
		attempts: map[string]*store.Attempt{}, machines: map[string]*store.Machine{}, notes: map[string]string{}, pieces: map[string]accepted{}, usage: map[string]store.Use{}}
	if err := fn(w); err != nil {
		return nil, err
	}
	if w.lookupErr != nil {
		return nil, w.lookupErr
	}
	if len(w.jobs)+len(w.attempts)+len(w.machines)+len(w.extra)+len(w.obs)+len(w.see)+len(w.drop)+len(w.usage) == 0 && w.trials == nil && (w.custody == nil || len(w.custody.Misses) == 0 && w.custody.forget == "") {
		return nil, nil
	}
	for _, id := range slices.Sorted(maps.Keys(w.attempts)) {
		a := w.attempts[id]
		if a.Released && a.Replacement != nil && w.now.Before(a.Replacement.Until) {
			w.holdReplacementRelease(a)
		}
	}
	return w, nil
}

// Version and stored fields belong to the logical write, independent of
// how many times the traversal edits the same job. A reference belongs
// to one version of its field, never to a particular API operation.
type jobVersion struct {
	State         contract.JobState
	PauseRevision uint64
}

func versionOf(j *store.Job) jobVersion {
	return jobVersion{State: j.State, PauseRevision: j.PauseRevision}
}

type jobProjection struct {
	row     store.PagedJob
	entry   contract.LedgerEntry
	changed bool
}

func projectJob(now time.Time, row store.PagedJob, before jobVersion, note string, attempt *store.Attempt, pauseRef uint64) jobProjection {
	row.Revision++
	finished := !before.State.Terminal() && row.State.Terminal()
	reopened := before.State.Terminal() && !row.State.Terminal()
	resumed := before.State == contract.StatePaused && row.Pause == nil
	if finished || row.State == contract.StatePaused && before.PauseRevision != row.PauseRevision {
		row.OriginalOpening = false
	}
	if row.Reason != "" || finished || reopened || resumed {
		row.OriginalReason, row.Yielded = false, false
	}
	if row.Diagnostic != "" || finished || reopened {
		row.OriginalDiagnostic = false
	}
	if resumed || row.NeedsYou != "" {
		row.OriginalNeeds = false
	}
	if row.StartBuildWait == nil {
		row.BuildUntil = nil
	}
	if row.Pause == nil {
		row.PauseRef, row.Yielded = 0, false
	} else if before.PauseRevision != row.PauseRevision {
		row.PauseRef, row.Yielded = pauseRef, false
	}
	if row.PauseRef != 0 && row.Pause != nil {
		if row.State == contract.StatePaused && (before.State == contract.StateRunning || before.State == contract.StateStopping) {
			row.Reason, row.Yielded, row.OriginalReason = "", true, false
		}
		p := *row.Pause
		p.Reason = ""
		row.Pause = &p
	}
	if row.SpecRef != 0 {
		row.Spec = store.ControlSpec(row.Spec)
	}
	e, changed := stateEntry(now, &row.Job, before.State, note, attempt)
	return jobProjection{row: row, entry: e, changed: changed}
}

func stateEntry(now time.Time, j *store.Job, before contract.JobState, note string, attempt *store.Attempt) (contract.LedgerEntry, bool) {
	if before == j.State && note == "" {
		return contract.LedgerEntry{}, false
	}
	e := contract.LedgerEntry{At: now, Attempt: j.Attempt, Kind: "state", State: string(j.State), Reason: note}
	if attempt != nil {
		e.Machine, e.Session = attempt.Machine, attempt.Session
	}
	return e, true
}

// persist writes the same row effects in an ordinary store write or a
// rollback-only preparation. The decision owns the attempt ledger until install.
func (w *txn) persist(tx *store.Tx) error {
	for _, id := range w.order {
		j := w.jobs[id]
		a := w.attemptOr(store.AttemptID(contract.AttemptRef{Job: id, Attempt: j.Attempt}))
		write := projectJob(w.now, store.PagedJob{Job: *j}, w.before[id], w.notes[id], a, 0)
		*j = write.row.Job
		if err := tx.PutJob(j); err != nil {
			return err
		}
		if write.changed {
			if err := tx.Ledger(id, write.entry); err != nil {
				return err
			}
		}
	}
	for _, a := range w.attempts {
		if err := tx.PutAttempt(a); err != nil {
			return err
		}
	}
	for _, m := range w.machines {
		if err := tx.PutMachine(m); err != nil {
			return err
		}
	}
	for project, usage := range w.usage {
		if err := tx.Put(store.Usage, project, usage); err != nil {
			return err
		}
	}
	for _, o := range w.obs {
		if err := tx.Observe(o); err != nil {
			return err
		}
	}
	if err := tx.SeeFiles(w.now, w.see...); err != nil {
		return err
	}
	if err := tx.DropFiles(w.drop...); err != nil {
		return err
	}
	if w.trials != nil {
		if err := tx.Put(store.Settings, trialsSetting, w.trials); err != nil {
			return err
		}
	}
	for _, fn := range w.extra {
		if err := fn(tx); err != nil {
			return err
		}
	}
	return nil
}

// install publishes the private copies under q.mu after durable apply.
func (w *txn) install() {
	q := w.q
	if len(w.drop) > 0 {
		select {
		case q.dropped <- struct{}{}:
		default:
		}
	}
	if w.fleet != nil {
		q.fleet = *w.fleet
	}
	if q.named != nil {
		for _, r := range w.see {
			q.named[r.SHA256] = true
		}
	}
	for id, out := range w.pieces {
		q.pieces[id] = out
	}
	q.demand.stale = q.demand.stale || len(w.jobs) > 0
	for id, j := range w.jobs {
		if j.State.Terminal() {
			delete(q.jobs, id)
			delete(q.variants, id)
			delete(q.pieces, id)
			delete(q.specRefusals, id)
		} else {
			if _, ok := q.variants[id]; !pipelineTask(j) && (!ok || w.before[id].State == "") {
				q.compile(id, j.Spec)
			}
			q.jobs[id] = j
		}
	}
	for id, a := range w.attempts {
		if newOrder(q.attempts[id], a) {
			q.WakeCheckin(contract.WorkerSession{Machine: a.Machine, Session: a.Session})
		}
		if m := q.machines[a.Machine]; m != nil {
			m.noteUnsized(q.attempts[id], a, func() contract.WorkKey {
				j := w.jobs[a.Ref.Job]
				if j == nil {
					j = q.jobs[a.Ref.Job]
				}
				if j == nil {
					return ""
				}
				return q.work(j)
			})
		}
		if a.Live() {
			q.attempts[id] = a
		} else {
			delete(q.attempts, id)
		}
	}
	for id, m := range w.machines {
		if mm := q.machines[id]; mm != nil {
			mm.rec = *m
		} else {
			q.machines[id] = &machine{rec: *m}
		}
		// A leader binds the session and its round together on publication.
		if q.db != nil {
			q.bindContact(m)
		}
	}
	if w.replanRAM != "" {
		q.machines[w.replanRAM].replanRAM = true
	}
	for project, usage := range w.usage {
		q.usage[project] = usage
	}
	if w.trials != nil {
		q.trials = w.trials
	}
	q.obs = append(q.obs, w.obs...)
	if w.kick || len(w.jobs)+len(w.attempts) > 0 {
		q.kickLocked()
	}
}

// unsizedKept is how many ended jobs of unknown size a machine remembers: more
// than any runs side by side, which is all the planner compares them with.
const unsizedKept = 256

// noteUnsized remembers how a job of unknown size that ended here did.
func (m *machine) noteUnsized(was, a *store.Attempt, work func() contract.WorkKey) {
	if !guessed(a) || was == nil || was.EndedAt != nil || a.EndedAt == nil || a.StartedAt == nil {
		return
	}
	code := ""
	if a.Cause != nil {
		code = a.Cause.Code
	}
	run := contract.UnsizedRun{Work: work(), Start: *a.StartedAt, End: *a.EndedAt, RAM: max(a.PeakSamples["ram"], a.Peaks["ram"].Bytes),
		Over: a.WorkerStop == contract.StopMemory || a.Stop != nil && a.Stop.Cause == contract.StopMemory ||
			code == "memory_killed" || code == contract.CauseMemoryOverExpected || code == contract.CauseMemoryHeadroom}
	run.Well = !run.Over && (a.Outcome == contract.OutcomeAccepted || a.Outcome == contract.OutcomeJobFault)
	// A new slice each time: a plan may still read the old one.
	m.unsized = append(slices.Clone(m.unsized[max(0, len(m.unsized)+1-unsizedKept):]), run)
}

// noteSetUp remembers that a command began in the environment of v, set up here
// for it. That shows this machine can set it up, and a short job ends before any
// plan sees it. An environment that was ready already would show nothing.
func (m *machine) noteSetUp(v *contract.Variant, now time.Time) {
	if v.Environment == nil {
		return
	}
	// A new map each time: a plan may still read the old one.
	kept := map[string]time.Time{v.Environment.Key: now}
	for key, at := range m.setUp {
		if key != v.Environment.Key && now.Sub(at) < contract.SetupDisproves {
			kept[key] = at
		}
	}
	m.setUp = kept
}

// guessed says whether nobody knew how much memory a would take.
func guessed(a *store.Attempt) bool {
	for _, source := range a.MemorySources {
		if source == contract.MemoryGuess {
			return true
		}
	}
	return false
}

// storedJob reads one job row; nil when unknown.
func (q *Queue) storedJob(id string) *store.Job {
	var j *store.Job
	q.db.Read(func(tx *store.Tx) error {
		var err error
		j, err = tx.Job(id)
		return err
	})
	return j
}

// ---- events ----------------------------------------------------------------

// subscriber is one Events reader. Commits reach it through live while it
// keeps up; when live fills, the publisher stops sending and signals
// behind, and the reader reads what it missed from the change log.
type subscriber struct {
	live    chan store.Commit
	behind  chan struct{} // capacity 1
	lagging bool          // guarded by evmu: the publisher skips this reader
}

// publish runs on the writer after each commit. It never blocks: a reader
// that fell behind catches up from the change log.
func (q *Queue) publish(c store.Commit) {
	q.evmu.Lock()
	defer q.evmu.Unlock()
	if c.Changes == nil {
		q.retained.dirty = nil // streamed commit, no inline row identities
	} else if q.retained.dirty != nil {
		for _, change := range c.Changes {
			if change.Table == store.Jobs {
				q.retained.dirty[change.ID] = true
			}
		}
	}
	q.placementVersion.Add(1)
	q.lastSeq = c.Seq
	for s := range q.subs {
		if s.lagging {
			continue
		}
		if c.Changes != nil {
			select {
			case s.live <- c:
				continue
			default:
			}
		}
		s.lagging = true
		s.behind <- struct{}{} // empty: the reader drains it before lagging clears
	}
}

// EventSequence captures the current stream position without loading a view.
func (q *Queue) EventSequence() uint64 { return q.db.Seq() }

// Events delivers committed changes after seq, in order and without gaps.
// A reader that falls behind continues from the change log, so a slow
// reader never loses its stream. The channel closes when ctx ends or the
// queue closes.
func (q *Queue) Events(ctx context.Context, after uint64) (contract.EventStream, error) {
	s := &subscriber{live: make(chan store.Commit, 1024), behind: make(chan struct{}, 1)}
	q.evmu.Lock()
	if q.subs == nil {
		q.evmu.Unlock()
		return contract.EventStream{}, apiErr(503, "status_unavailable", "the queue is stopping, retry the subscription")
	}
	upTo := q.lastSeq
	q.subs[s] = true
	q.evmu.Unlock()
	out := make(chan contract.Event, 64)
	ended := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(ended)
		defer func() {
			q.evmu.Lock()
			delete(q.subs, s)
			q.evmu.Unlock()
		}()
		send := func(c store.Commit) bool {
			for _, e := range events(c) {
				select {
				case out <- e:
				case <-ctx.Done():
					return false
				}
			}
			after = c.Seq
			return true
		}
		for {
			// What live didn't carry, up to upTo, is in the change log.
			if after < upTo {
				if err := q.db.VisitChanges(ctx, after, upTo, send); err != nil {
					if ctx.Err() == nil {
						ended <- err
					}
					return
				}
				after = upTo
			}
			select {
			case c, ok := <-s.live:
				if !ok {
					return
				}
				if c.Seq > after && !send(c) {
					return
				}
			case <-s.behind:
				// Everything still in live is at most lastSeq: drop it and
				// read through lastSeq from the change log instead.
				q.evmu.Lock()
				if !q.subs[s] {
					q.evmu.Unlock()
					return
				}
				for drained := false; !drained; {
					select {
					case <-s.live:
					default:
						drained = true
					}
				}
				upTo, s.lagging = q.lastSeq, false
				q.evmu.Unlock()
			case <-ctx.Done():
				return
			}
		}
	}()
	return contract.EventStream{Events: out, Errors: ended}, nil
}

// events maps one commit to the public event stream.
func events(c store.Commit) []contract.Event {
	var out []contract.Event
	for _, ch := range c.Changes {
		e := contract.Event{Seq: c.Seq, At: c.At}
		switch ch.Table {
		case store.Jobs:
			var j struct {
				ID       string            `json:"id"`
				State    contract.JobState `json:"state"`
				Revision uint64            `json:"revision"`
			}
			if json.Unmarshal(ch.Data, &j) != nil {
				continue
			}
			e.Kind, e.Job, e.State, e.Revision = "job", j.ID, j.State, j.Revision
		case store.Machines:
			e.Kind, e.Machine = "machine", ch.ID
		case store.Policies:
			e.Kind = "policy"
		case store.Receivers:
			e.Kind = "receiver" // no name: the URL is a secret and the row says nothing else
		case store.SubmissionDeliveries:
			// A first write wakes delivery. Outcome updates and acknowledgement
			// deletes need no wake; the sender already tracks their retries.
			var delivery contract.SubmissionDelivery
			if ch.Op != "put" || json.Unmarshal(ch.Data, &delivery) != nil || delivery.Outcome.Failures != 0 {
				continue
			}
			e.Kind = "submission"
		default:
			continue
		}
		out = append(out, e)
	}
	return out
}

func errorf(format string, args ...any) error { return fmt.Errorf("core: "+format, args...) }
