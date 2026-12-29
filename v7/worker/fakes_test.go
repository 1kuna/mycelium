package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

var errOffline = errors.New("connection refused")

// events is the ordered trace a scenario asserts on.
type events struct {
	mu   sync.Mutex
	list []string
}

func (e *events) add(s string) {
	e.mu.Lock()
	e.list = append(e.list, s)
	e.mu.Unlock()
}

func (e *events) all() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.list...)
}

// fakeAPI is the in-process queue side of the worker protocol.
type fakeAPI struct {
	ev *events

	mu            sync.Mutex
	custodyProofs bool
	offline       bool
	replies       []contract.CheckinReply // consumed in order; empty => an empty reply
	approved      *contract.ReleaseTarget // named in every reply, as a queue does
	drop          int                     // the next n replies are lost after the queue saw the check-in
	checkins      []contract.Checkin
	results       []contract.AttemptResult
	logs          []string
	logBytes      map[contract.AttemptRef]int64
	loseLogReply  bool
	slept         int
	loseSleep     bool // the queue applied a sleep notice but its reply is lost
	loseComplete  bool
	stale         map[contract.AttemptRef]bool // Complete and logs refused as stale
	// session is the one the queue holds this machine's attempts under, as
	// core does: a new session takes over only when it names this one as
	// its previous session. Reports under any other session are stale.
	session           string
	logsApart         int64         // LogSpan.Apart of the newest span
	logsTail          string        // what came as LogSpan.Tail
	logGate           chan struct{} // when set, AppendLogs waits on it: a slow link
	logEntered        chan struct{}
	logsOffline       bool // only log uploads fail; check-ins keep working
	busy              int  // the next n results are refused: retention is removing a named file
	pendingCheckpoint bool // the exact attempt's expired custody is awaiting proof
	saves             []contract.CheckpointPublication
	forgot            bool                    // the queue forgot this machine: it refuses check-ins until one carries the inventory
	jobs              map[string]contract.Job // job status the queue reports; others are running

	noRetainedData bool // current privacy policy, carried in every reply
}

func (f *fakeAPI) Checkin(_ context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline {
		return contract.CheckinReply{}, errOffline
	}
	f.checkins = append(f.checkins, c)
	if f.forgot && c.Inventory == nil {
		return contract.CheckinReply{}, &contract.APIError{Status: 404, Code: contract.CodeMachineUnknown}
	}
	f.forgot = false
	if f.session == "" || c.PreviousSession == f.session {
		f.session = c.Session
	}
	var r contract.CheckinReply
	// A queue holds a start until the check-in carries a current RAM reading.
	held := c.Sample.MemoryStale && len(f.replies) > 0 && slices.ContainsFunc(f.replies[0].Directives,
		func(d contract.Directive) bool { return d.Action == contract.ActStart })
	if len(f.replies) > 0 && !held {
		r, f.replies = f.replies[0], f.replies[1:]
	}
	if f.approved != nil {
		r.Release = f.approved
	}
	r.CustodyProofs = r.CustodyProofs || f.custodyProofs
	r.NoRetainedData = r.NoRetainedData || f.noRetainedData
	if r.CustodyProofs {
		for _, a := range c.Attempts {
			if a.Phase == contract.PhaseReleased && a.Deletion == nil {
				r.ReleaseAcks = append(r.ReleaseAcks, a.Ref)
			}
		}
	}
	if f.drop > 0 {
		f.drop--
		return contract.CheckinReply{}, errOffline
	}
	return r, nil
}

func (f *fakeAPI) Leave(context.Context, string, bool) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline {
		return false, errOffline
	}
	return false, nil
}

func (f *fakeAPI) Complete(_ context.Context, r contract.AttemptResult) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline {
		return errOffline
	}
	if f.stale[r.Ref] || r.Session != f.session {
		return contract.ErrStale
	}
	if f.busy > 0 {
		f.busy--
		f.ev.add("busy")
		return &contract.APIError{Status: 503, Code: contract.CodeFileStoreBusy}
	}
	f.results = append(f.results, r)
	f.ev.add("complete")
	if f.loseComplete {
		f.loseComplete = false
		return errOffline
	}
	return nil
}

func (f *fakeAPI) PublishCheckpoint(_ context.Context, p contract.CheckpointPublication) (contract.CheckpointAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline {
		return contract.CheckpointAck{}, errOffline
	}
	if f.stale[p.Ref] || p.Session != f.session {
		return contract.CheckpointAck{}, contract.ErrStale
	}
	if f.pendingCheckpoint {
		f.ev.add("checkpoint pending")
		return contract.CheckpointAck{}, &contract.APIError{Status: 503, Code: contract.CodeCustodyPending}
	}
	f.saves = append(f.saves, p)
	f.ev.add("save")
	return contract.CheckpointAck{Accepted: true, Generation: p.Checkpoint.Generation}, nil
}

func (f *fakeAPI) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	f.mu.Lock()
	gate := f.logGate
	if f.logEntered != nil {
		close(f.logEntered)
		f.logEntered = nil
	}
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline || f.logsOffline {
		return errOffline
	}
	for _, c := range b.Chunks {
		if f.stale[c.Ref] || b.Session != f.session {
			return contract.ErrStale
		}
		if span := c.Span; span != nil {
			if f.logBytes == nil {
				f.logBytes = map[contract.AttemptRef]int64{}
			}
			next := f.logBytes[c.Ref]
			if span.Offset != next {
				return &contract.APIError{Code: contract.LogCursorConflict, Status: 409, LogOffset: &next}
			}
			if c.Text != "" || span.Count != int64(len(span.Data)) || span.Stream != "combined" {
				return errors.New("invalid combined log span")
			}
			f.logs, f.logsApart = append(f.logs, string(span.Data)), span.Apart
			f.logBytes[c.Ref] += span.Count
			if span.Tail {
				f.logsTail += string(span.Data)
			}
			if f.loseLogReply {
				f.loseLogReply = false
				return errOffline
			}
			continue
		}
		f.logs = append(f.logs, c.Text)
	}
	return nil
}

func (f *fakeAPI) Sleep(context.Context, contract.SleepNotice) error {
	f.mu.Lock()
	f.slept++
	f.mu.Unlock()
	if f.loseSleep {
		return errOffline
	}
	return nil
}

func (f *fakeAPI) Job(_ context.Context, id, _ string) (contract.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline {
		return contract.Job{}, errOffline
	}
	j, ok := f.jobs[id]
	if !ok {
		j = contract.Job{ID: id, State: contract.StateRunning}
	}
	return j, nil
}

func (f *fakeAPI) push(r ...contract.CheckinReply) {
	f.mu.Lock()
	f.replies = append(f.replies, r...)
	f.mu.Unlock()
}

func (f *fakeAPI) setOffline(v bool) {
	f.mu.Lock()
	f.offline = v
	f.mu.Unlock()
}

func (f *fakeAPI) last() contract.Checkin {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.checkins[len(f.checkins)-1]
}

func (f *fakeAPI) result() (contract.AttemptResult, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.results) == 0 {
		return contract.AttemptResult{}, false
	}
	return f.results[len(f.results)-1], true
}

// fakeProc is a process tree the test ends by hand.
type fakeProc struct {
	ref  contract.AttemptRef
	dirs contract.AttemptDirs
	ev   *events
	done chan contract.Exit
	once sync.Once

	mu             sync.Mutex
	terminated     int
	killed         int
	background     bool
	keep           float64
	failBackground int // changes of priority that fail first
	changes        int // and those that worked
	treeExit       time.Time
	started        time.Time
	killHold       <-chan struct{} // test can withhold exact exit after a kill
	verified       bool            // runtime has checked the live process identity
}

func newProc(ref contract.AttemptRef, dirs contract.AttemptDirs, ev *events) *fakeProc {
	return &fakeProc{ref: ref, dirs: dirs, ev: ev, done: make(chan contract.Exit, 1), started: time.Now()}
}

func (p *fakeProc) TreeExitAt() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.treeExit
}

func (p *fakeProc) exit(e contract.Exit) {
	p.once.Do(func() { p.ev.add("exit"); p.done <- e })
}

func (p *fakeProc) Ref() contract.AttemptRef { return p.ref }
func (p *fakeProc) Custody() contract.Custody {
	return contract.Custody{Ref: p.ref, Leader: 4242, Birth: "birth", Group: "4242", Dirs: p.dirs}
}
func (p *fakeProc) Done() <-chan contract.Exit { return p.done }
func (p *fakeProc) SetShare(share int) error {
	p.ev.add(fmt.Sprintf("share %d", share))
	return nil
}
func (p *fakeProc) Terminate() error {
	p.mu.Lock()
	p.terminated++
	p.mu.Unlock()
	return nil
}
func (p *fakeProc) Kill() error {
	p.mu.Lock()
	p.killed++
	hold := p.killHold
	p.mu.Unlock()
	if hold != nil {
		<-hold
	}
	p.exit(contract.Exit{Code: -1, Signaled: true})
	return nil
}
func (p *fakeProc) Background(on bool, keep float64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failBackground > 0 {
		p.failBackground--
		return errors.New("process table busy")
	}
	p.background, p.keep = on, keep
	p.changes++
	return nil
}
func (p *fakeProc) Reading() (contract.AttemptReading, error) { return contract.AttemptReading{}, nil }

func (p *fakeProc) LiveTree() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.verified
}

// Started: the fake's main begins with the tree unless a test set it.
func (p *fakeProc) Started() (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.started, !p.started.IsZero()
}

func (p *fakeProc) state() (terminated, killed int, background bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.terminated, p.killed, p.background
}

type fakeRunner struct {
	ev *events

	mu     sync.Mutex
	starts []contract.ProcessSpec
	procs  []*fakeProc
	adopt  map[contract.AttemptRef]*fakeProc // nil entry => the tree is gone
	// What the last Adopt was given: the log writer and the bytes it held.
	adoptLogs io.Writer
	adoptFrom int64
	exited    func(contract.Custody) bool
	// waiting: main hasn't begun when the tree starts (sidecars not ready)
	waiting bool
	// recorded, when set, is signalled once a start's custody is on disk;
	// the start then waits for proceed.
	recorded, proceed chan struct{}
}

func (r *fakeRunner) Start(_ context.Context, s contract.ProcessSpec) (contract.Process, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := newProc(s.Ref, s.Dirs, r.ev)
	if r.waiting {
		p.started = time.Time{}
	}
	if s.Observe != nil {
		s.Observe(p)
	}
	if err := s.ReleaseSupervisor(p.Custody(), func() error {
		if r.recorded != nil {
			r.recorded <- struct{}{}
			<-r.proceed
		}
		return nil
	}); err != nil {
		return nil, err
	}
	// Only this attempt must be durable. An older attempt's deletion
	// acknowledgement can remove its record while this launch starts.
	root := filepath.Dir(filepath.Dir(s.Dirs.Root))
	data, err := os.ReadFile(recordPath(root, s.Ref))
	if err != nil {
		return nil, err
	}
	var rec record
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, err
	}
	if rec.Ref != s.Ref || rec.Dirs != s.Dirs || rec.Custody == nil {
		return nil, errors.New("job would run before its custody was recorded")
	}
	r.starts, r.procs = append(r.starts, s), append(r.procs, p)
	r.ev.add("start")
	return p, nil
}

func (r *fakeRunner) Adopt(_ context.Context, c contract.Custody, logs io.Writer, from int64) (contract.Process, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p := r.adopt[c.Ref]; p != nil {
		r.adoptLogs, r.adoptFrom = logs, from
		return p, nil
	}
	return nil, errors.New("tree gone")
}

func (r *fakeRunner) Exited(c contract.Custody) bool {
	return r.exited != nil && r.exited(c)
}

func (r *fakeRunner) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.starts)
}

func (r *fakeRunner) proc(i int) *fakeProc {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.procs[i]
}

func (r *fakeRunner) spec(i int) contract.ProcessSpec {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.starts[i]
}

type fakeProber struct {
	clock contract.Clock
	sig   chan contract.HostSignal
	inv   *contract.Inventory

	mu          sync.Mutex
	sample      contract.Sample
	gate        chan struct{} // set: Sample waits until it closes, as nvidia-smi waits on a busy driver
	entered     chan struct{} // receipt of a blocked read
	hostGate    chan struct{} // set: Sample blocks here after its memory reading
	memoryReads int
}

func (p *fakeProber) Inventory(context.Context) (contract.Inventory, error) {
	if p.inv != nil {
		return *p.inv, nil
	}
	return contract.Inventory{
		Kind:        contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "fake"}},
		LogicalCPUs: 8,
		Devices:     []contract.Device{{ID: "fake:0", Platform: "fake", Selector: "0"}},
	}, nil
}

func (p *fakeProber) Sample(ctx context.Context, _ []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	s, err := p.read(ctx)
	if err != nil {
		return s, err
	}
	memory(s)
	p.mu.Lock()
	gate := p.hostGate
	p.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return contract.Sample{}, ctx.Err()
		}
	}
	return s, nil
}

func (p *fakeProber) read(ctx context.Context) (contract.Sample, error) {
	p.mu.Lock()
	gate, entered := p.gate, p.entered
	p.mu.Unlock()
	if gate != nil {
		if entered != nil {
			entered <- struct{}{}
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return contract.Sample{}, ctx.Err()
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sample
	s.At = p.clock.Now()
	// Each real reading has maps of its own, which the worker changes and then
	// hands on to results that are written without its lock.
	s.Attempts = slices.Clone(s.Attempts)
	for i := range s.Attempts {
		r := &s.Attempts[i]
		r.Footprint, r.HighWater = maps.Clone(r.Footprint), maps.Clone(r.HighWater)
	}
	return s, nil
}

func (p *fakeProber) Memory(ctx context.Context, _ []contract.Process) (contract.Sample, error) {
	p.mu.Lock()
	p.memoryReads++
	p.mu.Unlock()
	return p.read(ctx)
}

func (p *fakeProber) Signals() <-chan contract.HostSignal { return p.sig }
func (p *fakeProber) AllowSleep()                         {}
func (p *fakeProber) DropCache(context.Context) error     { return nil }

func (p *fakeProber) set(f func(*contract.Sample)) {
	p.mu.Lock()
	f(&p.sample)
	p.mu.Unlock()
}

type fakeEnvs struct{}

func (fakeEnvs) Prepare(_ context.Context, req contract.EnvRequest) (contract.Activation, error) {
	if req.ViewRoot != "" {
		return contract.Activation{}, contract.ErrPublicViewUnavailable
	}
	if req.Logs != nil {
		io.WriteString(req.Logs, "environment ready\n")
	}
	return contract.Activation{Key: "env", Env: map[string]string{"VIRTUAL_ENV": "/env"}}, nil
}
func (fakeEnvs) AttemptFailures(contract.Inventory) []string { return nil }

func (fakeEnvs) Ready(contract.Inventory) []string            { return []string{"env"} }
func (fakeEnvs) Release(...string)                            {}
func (fakeEnvs) RecoverBuilds(context.Context)                {}
func (fakeEnvs) HoldRecovered(...string) func()               { return func() {} }
func (fakeEnvs) HoldRecoveredKeys([]string, ...string) func() { return func() {} }
func (fakeEnvs) PruneRetired(context.Context) error           { return nil }
func (fakeEnvs) Entries() []contract.CacheEntry               { return nil }
func (fakeEnvs) Remove(context.Context, string) error         { return nil }
func (fakeSweeper) Register(contract.Evictable)               {}
func (fakeSweeper) Need(context.Context, string, uint64) (contract.DiskReservation, error) {
	return fakeDiskReservation{}, nil
}
func (fakeSweeper) SetNeeded(map[string]string)              {}
func (fakeSweeper) Trim(context.Context, string, bool) error { return nil }
func (fakeSweeper) Reserve(context.Context, ...contract.DiskWrite) (contract.DiskReservation, error) {
	return fakeDiskReservation{}, nil
}

type fakeSweeper struct{}

// stalledEnvs and stalledStager hold the launch in their phase until the
// worker process ends, signalling entered first.
type stalledEnvs struct {
	fakeEnvs
	entered chan struct{}
}

func (e stalledEnvs) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	if req.BuildRunning != nil {
		req.BuildRunning(true)
		defer req.BuildRunning(false)
	}
	e.entered <- struct{}{}
	<-ctx.Done()
	return contract.Activation{}, ctx.Err()
}

// stuckEnvs ignores a request to stop.
type stuckEnvs struct {
	fakeEnvs
	entered, release chan struct{}
}

func (e stuckEnvs) Prepare(ctx context.Context, _ contract.EnvRequest) (contract.Activation, error) {
	e.entered <- struct{}{}
	<-e.release
	return contract.Activation{}, ctx.Err()
}

type stalledStager struct {
	fakeStager
	entered chan struct{}
}

func (s stalledStager) Stage(ctx context.Context, _ contract.Launch, _ string) (contract.Staged, error) {
	s.entered <- struct{}{}
	<-ctx.Done()
	return contract.Staged{}, ctx.Err()
}

type fakeStager struct {
	env map[string]string
	err error
}

func (fakeStager) PruneStaging() error { return nil }

func (s fakeStager) Stage(context.Context, contract.Launch, string) (contract.Staged, error) {
	return contract.Staged{Env: s.env, Bytes: 10}, s.err
}
func (fakeStager) Cached() []string { return nil }

// fakeTransfer stores bytes by digest.
type fakeTransfer struct {
	mu     sync.Mutex
	blobs  map[string][]byte
	puts   int
	refuse error // set: every Put is refused with it
}

func (t *fakeTransfer) Put(_ context.Context, f *os.File) (contract.FileRef, error) {
	t.mu.Lock()
	refuse := t.refuse
	t.mu.Unlock()
	if refuse != nil {
		return contract.FileRef{}, refuse
	}
	data, err := io.ReadAll(io.NewSectionReader(f, 0, 1<<40))
	if err != nil {
		return contract.FileRef{}, err
	}
	sum := sha256.Sum256(data)
	ref := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
	t.mu.Lock()
	t.blobs[ref.SHA256] = data
	t.puts++
	t.mu.Unlock()
	return ref, nil
}

func (t *fakeTransfer) Get(_ context.Context, ref contract.FileRef, dest string) error {
	t.mu.Lock()
	data, ok := t.blobs[ref.SHA256]
	t.mu.Unlock()
	if !ok {
		return &contract.APIError{Status: 404, Code: contract.CodeArtifactUnknown}
	}
	return os.WriteFile(dest, data, 0o600)
}

func (t *fakeTransfer) ref(data string) contract.FileRef {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.refLocked(data)
}

func (t *fakeTransfer) refLocked(data string) contract.FileRef {
	sum := sha256.Sum256([]byte(data))
	ref := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
	t.blobs[ref.SHA256] = []byte(data)
	return ref
}

type fakePublisher struct {
	ev   *events
	xfer *fakeTransfer
	dir  string
}

// Restore places the accepted generation and records it as accepted, or
// fails as files' publisher does when the store no longer has it.
func (p fakePublisher) Restore(ctx context.Context, l contract.Launch) error {
	dir := p.dir
	if l.Resume == nil {
		return nil
	}
	for name, ref := range l.Resume.Files {
		dest := filepath.Join(dir, filepath.FromSlash(name))
		os.MkdirAll(filepath.Dir(dest), 0o700)
		if err := p.xfer.Get(ctx, ref, dest); err != nil {
			return &contract.CauseError{Cause: contract.Cause{Operation: "checkpoint_restore", Class: "not_found", Code: "checkpoint_floor_missing"}, Err: err}
		}
	}
	p.ev.add("restore")
	data, _ := json.Marshal(map[string]any{"protocol": contract.CheckpointProtocolFiles, "generation": l.Resume.Generation})
	return os.WriteFile(filepath.Join(dir, contract.CheckpointAccepted), data, 0o600)
}

func (p fakePublisher) Run(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func (p fakePublisher) Final(context.Context) error {
	p.ev.add("final")
	return nil
}

// harness is one worker over fakes, driven a check-in at a time.
type harness struct {
	moves   bool // this machine may put its jobs away whole
	t       *testing.T
	ctx     context.Context
	stop    context.CancelFunc
	root    string
	clock   *contract.FakeClock
	ev      *events
	api     *fakeAPI
	runner  *fakeRunner
	prober  *fakeProber
	xfer    *fakeTransfer
	w       *worker
	stager  fakeStager
	envs    contract.Environments
	environ []string
	publish func(ref contract.AttemptRef, dir, session string) Publisher // nil: fakePublisher
	collect func(dir string, launch contract.Launch) ([]string, error)   // nil: files.Collect
}

func newHarness(t *testing.T) *harness {
	h := makeHarness(t)
	h.boot()
	return h
}

func makeHarness(t *testing.T) *harness {
	h := &harness{t: t, root: t.TempDir(), clock: contract.NewFakeClock(time.Unix(1_000_000, 0)), ev: &events{}}
	h.api = &fakeAPI{ev: h.ev, stale: map[contract.AttemptRef]bool{}}
	h.runner = &fakeRunner{ev: h.ev, adopt: map[contract.AttemptRef]*fakeProc{}}
	h.prober = &fakeProber{clock: h.clock}
	// A queue grants work only to a worker that measured RAM.
	h.prober.sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 << 30, FreeBytes: 48 << 30, ReserveBytes: 1 << 30}}
	h.xfer = &fakeTransfer{blobs: map[string][]byte{}}
	return h
}

// boot starts a worker process over the harness's state root.
func (h *harness) boot() {
	h.bootWith(h.config())
}

func (h *harness) bootWith(cfg Config) {
	w, err := newWorker(cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	if h.environ != nil {
		w.environ = h.environ
	}
	h.ctx, h.stop = context.WithCancel(context.Background())
	h.t.Cleanup(func() { h.stop(); w.wg.Wait() })
	if err := w.start(h.ctx); err != nil {
		h.t.Fatal(err)
	}
	h.w = w
}

// config is the worker config over the harness's fakes.
func (h *harness) config() Config {
	cfg := Config{
		Node:     contract.NodeConfig{Host: "node-a", StateRoot: h.root, MovesJobs: h.moves},
		API:      h.api,
		Runner:   h.runner,
		Prober:   h.prober,
		Envs:     fakeEnvs{},
		Stager:   h.stager,
		Transfer: h.xfer,
		Sweeper:  fakeSweeper{},
		Collect:  files.Collect,
		Publish: func(_ contract.AttemptRef, dir, _ string) Publisher {
			return fakePublisher{ev: h.ev, xfer: h.xfer, dir: dir}
		},
		Clock:   h.clock,
		Version: "v7-test",
	}
	if h.publish != nil {
		cfg.Publish = h.publish
	}
	if h.envs != nil {
		cfg.Envs = h.envs
	}
	if h.collect != nil {
		cfg.Collect = h.collect
	}
	return cfg
}

// restart ends this worker process as a service restart would, leaving
// running trees alone, and boots a new one.
func (h *harness) restart() {
	h.stop()
	h.w.wg.Wait()
	h.boot()
}

// cycle is one sample, then one check-in carrying it: the sampler and the
// check-in loop in step.
func (h *harness) cycle() {
	h.w.observe(h.ctx, true)
	h.w.cycle(h.ctx)
}

// recorded waits for the attempt records being written. Their disk is real, so
// a test that counts steps of a fake clock can't let one pass meanwhile.
func (h *harness) recorded() {
	h.w.mu.Lock()
	attempts := slices.Collect(maps.Values(h.w.attempts))
	h.w.mu.Unlock()
	for _, a := range attempts {
		h.w.lockRecord(a)
		h.w.mu.Unlock()
	}
}

func (h *harness) report(ref contract.AttemptRef) (contract.AttemptReport, bool) {
	for _, r := range h.api.last().Attempts {
		if r.Ref == ref {
			return r, true
		}
	}
	return contract.AttemptReport{}, false
}

// until checks in, and advances the clock one period when advance is set,
// until cond holds.
func (h *harness) until(cond func() bool, advance bool) {
	h.t.Helper()
	h.wait(cond, advance, h.cycle)
}

// untilReleased waits for a release already delivered to finish. It does not
// check in: the check-in that reports a release also forgets the attempt, so
// one landing between two looks would hide the phase for good.
func (h *harness) untilReleased(ref contract.AttemptRef, advance bool) {
	h.t.Helper()
	h.wait(h.phase(ref, contract.PhaseReleased), advance, func() {})
}

func (h *harness) wait(cond func() bool, advance bool, step func()) {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatal("condition not reached")
		}
		if advance {
			h.clock.Advance(firstPeriod)
		}
		step()
		time.Sleep(time.Millisecond)
	}
}

func (h *harness) phase(ref contract.AttemptRef, want contract.AttemptPhase) func() bool {
	return func() bool {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()
		a := h.w.attempts[ref]
		return a != nil && a.phase == want
	}
}

func (h *harness) freeSetups() int {
	h.w.mu.Lock()
	defer h.w.mu.Unlock()
	return h.w.setupFreeLocked()
}

func (h *harness) gone(ref contract.AttemptRef) func() bool {
	return func() bool {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()
		return h.w.attempts[ref] == nil
	}
}

func start(ref contract.AttemptRef, mod ...func(*contract.Launch)) contract.Directive {
	l := contract.Launch{
		Ref:      ref,
		Project:  "demo",
		Class:    "experiment",
		Command:  []string{"sh", "-c", "true"},
		Variant:  contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}},
		Cores:    2,
		Expected: map[string]uint64{"ram": 1 << 30},
	}
	for _, m := range mod {
		m(&l)
	}
	return contract.Directive{Ref: ref, Action: contract.ActStart, Launch: &l}
}

func resumable(l *contract.Launch) { l.Resumable = true }

var _ io.Writer = (*spool)(nil)

type fakeDiskReservation struct{}

func (fakeDiskReservation) Finish() {}

func (fakeDiskReservation) Allocate(_ string, _ uint64, allocate func() (bool, error)) (bool, error) {
	return allocate()
}
func (fakeDiskReservation) Release() {}
