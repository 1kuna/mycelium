package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

// fakePlanner places each ready queued job without a core reason on the
// first fresh, on, idle machine that has its tools (one attempt per machine), and gives every
// other waiting job a Mycelium reason: releasing while a stop is in progress.
type fakePlanner struct {
	mu    sync.Mutex
	stops []contract.Stop
	idle  bool // starts nothing
}

func (p *fakePlanner) Plan(s contract.Snapshot) contract.Plan {
	p.mu.Lock()
	stops := p.stops
	p.stops = nil
	idle := p.idle
	p.mu.Unlock()
	out := contract.Plan{At: s.Now, Reasons: map[string]contract.Reason{}, Stops: stops}
	busy := map[string]bool{}
	releasing := false
	for _, m := range s.Machines {
		for _, r := range m.Running {
			busy[m.ID] = true
			releasing = releasing || r.Stopping
		}
	}
	by := s.Now.Add(time.Minute)
	for _, j := range s.Jobs {
		if j.Running != nil || j.State != contract.StateQueued {
			continue
		}
		if j.Reason != nil {
			out.Reasons[j.ID] = *j.Reason
			continue
		}
		if !j.Ready {
			out.Reasons[j.ID] = contract.Reason{Code: contract.ReasonUpstream, Owner: contract.OwnerMycelium, Clears: "producer accepted", By: &by}
			continue
		}
		placed := false
		for _, m := range s.Machines {
			if idle || !m.Fresh || m.Off != "" || busy[m.ID] || len(j.Variants) == 0 {
				continue
			}
			if len(j.Allowed) > 0 && j.Allowed[0] != m.ID {
				continue
			}
			if slices.ContainsFunc(j.Variants[0].Tools, func(t string) bool { return !slices.Contains(m.Inventory.Tools, t) }) {
				continue
			}
			busy[m.ID], placed = true, true
			out.Starts = append(out.Starts, contract.Start{Job: j.ID, Machine: m.ID, Expected: map[string]uint64{"ram": 1 << 30}, MemorySources: map[string]contract.MemorySource{"ram": contract.MemoryDeclared}, Cores: 1, Why: "first fit"})
			break
		}
		if !placed && releasing {
			out.Reasons[j.ID] = contract.Reason{Code: contract.ReasonReleasing, Owner: contract.OwnerMycelium, Clears: "the stop releases", By: &by}
		} else if !placed {
			out.Reasons[j.ID] = contract.Reason{Code: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium, Clears: "room frees", By: &by}
		}
	}
	return out
}

func (p *fakePlanner) rest(idle bool) {
	p.mu.Lock()
	p.idle = idle
	p.mu.Unlock()
}

func (p *fakePlanner) stop(s contract.Stop) {
	p.mu.Lock()
	p.stops = append(p.stops, s)
	p.mu.Unlock()
}

func cpuVariants(s contract.Spec, e *contract.Extension) ([]contract.Variant, error) {
	return []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: 1, Tools: s.Needs.Tools}}, nil
}

// sizedVariants says what each command takes, for tests that start several at
// once: work of unknown size starts a little at a time.
func sizedVariants(s contract.Spec, e *contract.Extension) ([]contract.Variant, error) {
	vs, err := cpuVariants(s, e)
	vs[0].FirstRunHost = 1 << 30
	return vs, err
}

// fakeBlobs knows a set of digests and the ones retention removed; Stat
// blocks while block is set.
type fakeBlobs struct {
	mu          sync.Mutex
	have        map[string]bool
	gone        map[string]bool
	block       chan struct{}
	statEntered chan struct{}
}

func (b *fakeBlobs) add(refs ...contract.FileRef) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range refs {
		b.have[r.SHA256] = true
		delete(b.gone, r.SHA256)
	}
}

// expire is retention removing the bytes.
func (b *fakeBlobs) expire(refs ...contract.FileRef) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range refs {
		delete(b.have, r.SHA256)
		b.gone[r.SHA256] = true
	}
}

func (b *fakeBlobs) Expired(_ context.Context, ref contract.FileRef) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.gone[ref.SHA256], nil
}

func (b *fakeBlobs) Stat(ctx context.Context, ref contract.FileRef) (bool, error) {
	b.mu.Lock()
	block := b.block
	if b.statEntered != nil {
		close(b.statEntered)
		b.statEntered = nil
	}
	b.mu.Unlock()
	if block != nil {
		<-block
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.have[ref.SHA256], nil
}
func (b *fakeBlobs) VerifyCheckpoint(ctx context.Context, ref contract.FileRef) (bool, error) {
	return b.Stat(ctx, ref)
}
func (b *fakeBlobs) Open(context.Context, contract.FileRef) (io.ReadCloser, error) {
	return nil, errors.New("not used")
}
func (b *fakeBlobs) Put(context.Context, io.Reader, contract.FileRef) error { return nil }
func (b *fakeBlobs) Remove(context.Context, contract.FileRef) error         { return nil }
func (b *fakeBlobs) Handler() http.Handler                                  { return http.NotFoundHandler() }

type env struct {
	cached  []string // what ledgerQueue's machine reports holding
	t       *testing.T
	q       *Queue
	clock   *contract.FakeClock
	blobs   *fakeBlobs
	planner *fakePlanner
	cfg     Config
	ctx     context.Context
}

func newEnv(t *testing.T) *env {
	t.Helper()
	// These queues have many almost-empty tables. Smaller pages also
	// shrink every WAL frame. Persist the page size before Open starts WAL.
	file := filepath.Join(t.TempDir(), "queue.db")
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec("PRAGMA page_size=1024; VACUUM")
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	return envFromDB(t, file)
}

func envFromDB(t *testing.T, path string) *env {
	t.Helper()
	e := &env{t: t, clock: contract.NewFakeClock(t0), blobs: &fakeBlobs{have: map[string]bool{}, gone: map[string]bool{}}, planner: &fakePlanner{}, ctx: context.Background()}
	e.cfg = Config{DB: path, Clock: e.clock, Blobs: e.blobs, Planner: e.planner,
		Variants: cpuVariants, Register: register, FileRetention: DefaultFileRetention}
	e.open()
	return e
}

func (e *env) open() {
	e.t.Helper()
	q, err := Open(e.cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	e.q = q
	e.t.Cleanup(func() { q.Close() })
}

func (e *env) reopen() {
	e.t.Helper()
	if err := e.q.Close(); err != nil {
		e.t.Fatal(err)
	}
	e.open()
}

func spec(cmd ...string) contract.Spec {
	return contract.Spec{Name: "t", Project: "p", Run: contract.RunSpec{Command: cmd}}
}

func (e *env) submit(s contract.Spec) contract.Job {
	e.t.Helper()
	j, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s})
	if err != nil {
		e.t.Fatal(err)
	}
	return j
}

func (e *env) job(id string) contract.Job {
	e.t.Helper()
	j, err := e.q.Job(e.ctx, id)
	if err != nil {
		e.t.Fatal(err)
	}
	return j
}

// snapshot is what the planner is shown, read beside the background pass.
func (e *env) snapshot() contract.Snapshot {
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	return e.q.snapshot()
}

func (e *env) tick() {
	e.t.Helper()
	if err := e.q.Tick(e.ctx); err != nil {
		e.t.Fatal(err)
	}
}

var inventory = contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: 8, RAMBytes: 32 << 30, Fingerprint: "fp", Sandbox: []string{"bwrap"}}

func (e *env) checkin(machine, session string, reports ...contract.AttemptReport) contract.CheckinReply {
	e.t.Helper()
	return e.checkinAt(e.clock.Now(), machine, session, reports...)
}

// checkinAt delivers a check-in the worker built at its clock's time at,
// which may be earlier than its arrival.
func (e *env) checkinAt(at time.Time, machine, session string, reports ...contract.AttemptReport) contract.CheckinReply {
	e.t.Helper()
	return e.checkinInventory(at, machine, session, inventory, reports...)
}

func (e *env) checkinInventory(at time.Time, machine, session string, inv contract.Inventory, reports ...contract.AttemptReport) contract.CheckinReply {
	e.t.Helper()
	r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: machine, Session: session, Inventory: &inv, Attempts: reports, SupportsSharedHost: true,
		Sample: contract.Sample{At: at, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}})
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

func find(r contract.CheckinReply, act contract.DirectiveAction) *contract.Directive {
	for i := range r.Directives {
		if r.Directives[i].Action == act {
			return &r.Directives[i]
		}
	}
	return nil
}

func running(ref contract.AttemptRef) contract.AttemptReport {
	return contract.AttemptReport{Ref: ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &t0}
}

// start runs a submitted job on machine m: plan, deliver the start, report it running.
func (e *env) start(m, session string) contract.AttemptRef {
	e.t.Helper()
	e.checkin(m, session)
	e.tick()
	d := find(e.checkin(m, session), contract.ActStart)
	if d == nil {
		e.t.Fatalf("no start for %s", m)
	}
	e.checkin(m, session, running(d.Ref))
	return d.Ref
}

func (e *env) complete(m, session string, ref contract.AttemptRef, ok bool, outcome contract.Outcome, outputs contract.FileManifest) error {
	code := 0
	if !ok {
		code = 1
	}
	return e.q.Complete(e.ctx, contract.AttemptResult{Ref: ref, Machine: m, Session: session, Success: ok, ExitCode: &code,
		Outcome: outcome, Outputs: outputs, Released: true, Run: time.Minute})
}

func ref(n int) contract.FileRef {
	h := "0000000000000000000000000000000000000000000000000000000000000000"
	s := strconv.Itoa(n)
	return contract.FileRef{SHA256: h[:64-len(s)] + s, SizeBytes: int64(n)}
}

func (e *env) lastObs() contract.Observation {
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	return e.q.obs[len(e.q.obs)-1]
}

func (e *env) stored(id string) store.Job {
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	return *e.q.lookup(id)
}

// register stands in for env.Register: a digest over the extension.
func register(e contract.Extension) (contract.Extension, error) {
	e.Digest = ""
	data, _ := json.Marshal(e)
	sum := sha256.Sum256(data)
	e.Digest = hex.EncodeToString(sum[:])
	return e, nil
}

// pieceFiles is what one piece of a fan-out receives.
func pieceFiles(files contract.FileManifest, key string) contract.FileManifest {
	common, own := splitFiles(files)
	maps.Copy(common, own[key])
	return common
}

// buildOn is the recipe p would have machine set up first, or nil.
func buildOn(p contract.Plan, machine string) *contract.EnvironmentRecipe {
	if builds := p.Builds[machine]; len(builds) > 0 {
		return builds[0].Recipe
	}
	return nil
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
