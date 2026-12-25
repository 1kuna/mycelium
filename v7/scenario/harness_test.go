// Package scenario checks Mycelium's consumer and worker journeys against
// the real v7 queue: core, store, planner, learner, file store and HTTP API,
// assembled exactly as `myce queue` assembles them (dev.NewQueue), on a fake
// clock. Consumers call the HTTP API through the Go client; machines are
// worker doubles that speak the v7 check-in protocol and decide when their
// attempts run, save, exit and release. Everything the queue decides is the
// queue's own.
package scenario

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/dev"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

const gib = uint64(1) << 30

// fleet is one queue and its machines.
type fleet struct {
	planner string // the queue's; "" is the default
	t       *testing.T
	ctx     context.Context
	root    string
	nas     string        // checkpoint mirror root, when set
	keep    time.Duration // file retention; 0 is the default 72 hours
	clock   *contract.FakeClock
	node    *dev.QueueNode
	srv     *httptest.Server
	c       *client.Client
	token   string
	m       map[string]*machine
	order   []string
}

func newFleet(t *testing.T, kinds ...kind) *fleet {
	t.Helper()
	f := &fleet{t: t, ctx: t.Context(), root: t.TempDir(), clock: contract.NewFakeClock(t0), token: "scenario-token", m: map[string]*machine{}}
	f.open()
	t.Cleanup(f.close)
	for i, k := range kinds {
		f.join(k, k.name+"-"+string(rune('a'+i)))
	}
	return f
}

func (f *fleet) open() {
	f.t.Helper()
	cfg := dev.QueueConfig{DB: filepath.Join(f.root, "queue", "queue.db"), Clock: f.clock, Retention: cmp.Or(f.keep, core.DefaultFileRetention), NASRoot: f.nas, Planner: f.planner}
	n, err := dev.NewQueue(cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	f.node = n
	f.srv = httptest.NewServer(n.HandlerWith(api.Options{Token: f.token}))
	if f.c, err = client.New(client.Config{Queue: f.srv.URL, Token: f.token}); err != nil {
		f.t.Fatal(err)
	}
	for _, m := range f.m {
		m.c = f.c
	}
}

func (f *fleet) close() {
	if f.srv != nil {
		f.srv.Close()
		f.node.Close()
		f.srv = nil
	}
}

// restart stops the queue process and starts it again on the same state.
func (f *fleet) restart() {
	f.t.Helper()
	f.close()
	f.open()
}

// tick runs the queue's clocked decisions and a plan pass, then checks the
// never-stuck invariant: every waiting job has one valid reason.
func (f *fleet) tick() {
	f.t.Helper()
	if err := f.node.Queue.Tick(f.ctx); err != nil {
		f.t.Fatal(err)
	}
	v, err := f.node.Queue.View(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	for _, j := range v.Jobs {
		if j.State.Terminal() || j.State == contract.StateRunning || j.State == contract.StateStopping || j.FanOut != nil {
			continue
		}
		if j.Hold == nil {
			f.t.Fatalf("job %s (%s) waits with no reason", j.ID, j.State)
		}
		r := contract.Reason{Code: j.Hold.Kind, Owner: j.Hold.Owner, Clears: j.Hold.Clears, By: j.Hold.By, Machine: j.Hold.Scope, Next: j.Hold.Next}
		if err := r.Validate(); err != nil {
			f.t.Fatalf("job %s: %v", j.ID, err)
		}
	}
}

// step advances the clock by one check-in period, ticks, and lets every
// online machine check in.
func (f *fleet) step() {
	f.t.Helper()
	f.clock.Advance(time.Second)
	f.tick()
	for _, id := range f.order {
		if m := f.m[id]; m.online {
			m.checkin()
		}
	}
}

// wait lets d pass with every machine checking in every two seconds.
func (f *fleet) wait(d time.Duration) {
	f.t.Helper()
	for end := f.clock.Now().Add(d); f.clock.Now().Before(end); {
		f.clock.Advance(time.Second)
		f.step()
	}
}

// until steps until cond holds.
func (f *fleet) until(what string, cond func() bool) {
	f.t.Helper()
	for range 60 {
		if cond() {
			return
		}
		f.step()
	}
	f.t.Fatalf("never: %s", what)
}

func (f *fleet) submit(s contract.Spec) contract.Job {
	f.t.Helper()
	j, err := f.c.Submit(f.ctx, s, "")
	if err != nil {
		f.t.Fatalf("submit %s: %v", s.Name, err)
	}
	return j
}

func (f *fleet) job(id string) contract.Job {
	f.t.Helper()
	j, err := f.c.Job(f.ctx, id, "")
	if err != nil {
		f.t.Fatalf("job %s: %v", id, err)
	}
	return j
}

func (f *fleet) state(id string) contract.JobState { return f.job(id).State }

func (f *fleet) is(id string, s contract.JobState) func() bool {
	return func() bool { return f.state(id) == s }
}

// reason is a waiting job's hold kind.
func (f *fleet) reason(id string) string {
	if h := f.job(id).Hold; h != nil {
		return h.Kind
	}
	return ""
}

func (f *fleet) pause(id string, r contract.PauseJobRequest) (contract.Job, error) {
	var j contract.Job
	return j, f.c.Call(f.ctx, http.MethodPost, client.JobPath(id, "/pause"), r, &j)
}

func (f *fleet) resume(id string, revision uint64) (contract.Job, error) {
	var j contract.Job
	return j, f.c.Call(f.ctx, http.MethodPost, client.JobPath(id, "/resume"), contract.ResumeJobRequest{IfRevision: revision}, &j)
}

// put stores bytes in the queue's file store over tus.
func (f *fleet) put(data string) contract.FileRef {
	f.t.Helper()
	p := filepath.Join(f.t.TempDir(), "blob")
	if err := os.WriteFile(p, []byte(data), 0o600); err != nil {
		f.t.Fatal(err)
	}
	ref, err := f.c.PutPath(f.ctx, p)
	if err != nil {
		f.t.Fatal(err)
	}
	return ref
}

// fetch downloads and verifies one file.
func (f *fleet) fetch(ref contract.FileRef) (string, error) {
	p := filepath.Join(f.t.TempDir(), "out")
	if err := f.c.Get(f.ctx, ref, p); err != nil {
		return "", err
	}
	data, err := os.ReadFile(p)
	return string(data), err
}

func refOf(data string) contract.FileRef {
	sum := sha256.Sum256([]byte(data))
	return contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
}

// ---- jobs -----------------------------------------------------------------

func command(name string, args ...string) contract.Spec {
	return contract.Spec{Name: name, Project: "proj", Run: contract.RunSpec{Command: append([]string{name}, args...)},
		Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}}}
}

func gpu(name string, memGB float64) contract.Spec {
	s := command(name)
	s.Needs = contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}, MemoryGB: memGB}
	return s
}

func keyed(s contract.Spec, key string) contract.Spec { s.SubmissionKey = key; return s }

func class(s contract.Spec, c string) contract.Spec { s.Class = c; return s }

func resumable(s contract.Spec) contract.Spec {
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	return s
}

func sized(s contract.Spec, hostGB float64) contract.Spec { s.Needs.HostMemoryGB = hostGB; return s }

// ---- machines -------------------------------------------------------------

// kind is a machine shape.
type kind struct {
	name           string
	os             string
	arch           string
	cpus           int
	ramGB          float64
	devices        []contract.Device
	unified        bool
	sandbox        []string
	isolatedBuilds bool
	residentStages bool
}

var (
	cpuBox   = kind{name: "cpu", os: "linux", arch: "amd64", cpus: 16, ramGB: 64}
	smallGPU = kind{name: "small-gpu", os: "linux", arch: "amd64", cpus: 16, ramGB: 64,
		devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", Selector: "0", Fingerprint: "c0", MemoryBytes: 16 * gib}}}
	largeGPU = kind{name: "large-gpu", os: "linux", arch: "amd64", cpus: 32, ramGB: 256,
		devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", Selector: "0", Fingerprint: "c1", MemoryBytes: 80 * gib}}}
	twoGPU = kind{name: "two-gpu", os: "linux", arch: "amd64", cpus: 32, ramGB: 128,
		devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", Selector: "0", Fingerprint: "c2", MemoryBytes: 24 * gib},
			{ID: "cuda:1", Platform: "cuda", Selector: "1", Fingerprint: "c3", MemoryBytes: 24 * gib}}}
	xpuHost = kind{name: "xpu", os: "linux", arch: "amd64", cpus: 24, ramGB: 64,
		devices: []contract.Device{{ID: "xpu:0", Platform: "xpu", Selector: "0", Fingerprint: "x0", MemoryBytes: 24 * gib},
			{ID: "xpu:1", Platform: "xpu", Selector: "1", Fingerprint: "x1", MemoryBytes: 24 * gib}}}
	macGPU = kind{name: "mac", os: "darwin", arch: "arm64", cpus: 12, ramGB: 64, unified: true,
		devices: []contract.Device{{ID: "metal:0", Platform: "metal", Selector: "0", Fingerprint: "m0", MemoryBytes: 64 * gib, Unified: true}}}
)

func (k kind) inventory(id string) contract.Inventory {
	platforms := []string{"cpu"}
	for _, d := range k.devices {
		if !slices.Contains(platforms, d.Platform) {
			platforms = append(platforms, d.Platform)
		}
	}
	layout := "discrete"
	if k.unified {
		layout = "unified"
	}
	inv := contract.Inventory{Kind: contract.MachineKind{OS: k.os, Arch: k.arch, Platforms: platforms, MemoryLayout: layout},
		LogicalCPUs: k.cpus, RAMBytes: uint64(k.ramGB * float64(gib)), Devices: k.devices, Chassis: "server",
		Fingerprint: "fp-" + id, Containment: "none", Role: "node", Sandbox: k.sandbox, ResidentStages: k.residentStages}
	if k.isolatedBuilds {
		inv.WheelImages, inv.IsolatedEnvironmentBuilds = true, "ready"
	}
	return inv
}

// machine is a worker double: it checks in, holds the attempts the queue
// starts on it, and does what the test says with them.
type machine struct {
	f           *fleet
	id          string
	session     string
	prev        string
	k           kind
	c           *client.Client
	online      bool
	sentInv     bool
	path        []string // executables on its PATH
	tools       []string // the asked tools it reported having
	owner       *contract.OwnerPresence
	ownerRAM    uint64
	deviceUsed  map[string]uint64 // device memory outside managed attempts
	reserve     uint64
	othersCache uint64 // file cache the worker can't free
	ownerCPUs   float64
	diskFree    uint64
	volume      func() contract.DiskVolume // set: the disk ledger to report
	ramPressure bool
	noGPUServer bool
	ready       []string
	cached      []string
	setups      int             // launches and builds it prepares at once; 0 = the queue's default
	refuse      *contract.Cause // set: refuse every new start with this cause
	checks      bool            // set: a new start repeats its extension's check first
	reply       contract.CheckinReply
	mu          sync.Mutex
	attempts    map[contract.AttemptRef]*held
	starts      int
	sessions    int

	environments       map[string]contract.EnvironmentPreparation
	buildStaging       map[string]uint64 // measured build sizes by recipe key
	publicEnvironments bool
}

// held is one attempt on a machine double.
type held struct {
	ref       contract.AttemptRef
	launch    contract.Launch
	phase     contract.AttemptPhase
	cause     *contract.Cause
	stop      *contract.Directive
	localStop contract.StopCause
	began     *time.Time    // when its command began, as a worker stamps it; nil if refused
	foot      uint64        // RAM footprint the double reports
	run       time.Duration // run time its result reports; 0 = a minute
	staged    uint64
	staging   time.Duration
	setup     time.Duration // after staging, before its command
	quiet     time.Duration // how long its setup has shown no work
}

func (f *fleet) join(k kind, id string) *machine {
	f.t.Helper()
	m := &machine{f: f, id: id, session: id + "-s1", k: k, c: f.c, online: true, attempts: map[contract.AttemptRef]*held{}, sessions: 1}
	f.m[id] = m
	f.order = append(f.order, id)
	m.checkin()
	return m
}

func (f *fleet) machine(id string) *machine { return f.m[id] }

func (m *machine) sample() contract.Sample {
	used := m.ownerRAM
	cores := m.ownerCPUs
	cards := map[string]uint64{}
	var readings []contract.AttemptReading
	for _, a := range m.attempts {
		if a.phase == contract.PhasePreparing {
			readings = append(readings, contract.AttemptReading{Ref: a.ref, Quiet: a.quiet})
		}
		if a.phase != contract.PhaseRunning && a.phase != contract.PhaseSaving && a.phase != contract.PhaseFrozen {
			continue
		}
		used += a.foot
		cores += a.launch.Cores
		footprint := map[string]uint64{"ram": a.foot}
		for _, d := range a.launch.Devices {
			if bytes, discrete := a.launch.Expected[d]; discrete {
				cards[d] += bytes
				footprint[d] = bytes
			}
		}
		readings = append(readings, contract.AttemptReading{Ref: a.ref, Footprint: footprint, HighWater: footprint, Clean: true})
	}
	ram := uint64(m.k.ramGB * float64(gib))
	s := contract.Sample{At: m.f.clock.Now(), FreeCPUs: max(0, float64(m.k.cpus)-cores), Attempts: readings,
		Owner: contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true},
		Disk:  []contract.DiskVolume{{ID: "root", Roots: []string{"/"}, TotalBytes: 1 << 42, FreeBytes: 1 << 41, RoomBytes: 1<<41 - 40*gib, LentBytes: 1<<42 - 40*gib}}}
	if m.owner != nil {
		s.Owner = *m.owner
	}
	if m.diskFree > 0 {
		s.Disk[0].FreeBytes, s.Disk[0].RoomBytes = m.diskFree, m.diskFree-min(m.diskFree, 40*gib)
	}
	if m.volume != nil {
		s.Disk = []contract.DiskVolume{m.volume()}
	}
	s.Pools = append(s.Pools, contract.Pool{Name: "ram", CapacityBytes: ram, FreeBytes: ram - min(ram, used),
		ReserveBytes: m.reserve, Pressure: m.ramPressure, NoGPUServer: m.noGPUServer, ReclaimableBytes: m.othersCache})
	for _, d := range m.k.devices {
		if !d.Unified {
			used := cards[d.ID] + m.deviceUsed[d.ID]
			s.Pools = append(s.Pools, contract.Pool{Name: d.ID, CapacityBytes: d.MemoryBytes, FreeBytes: d.MemoryBytes - min(d.MemoryBytes, used)})
		}
	}
	return s
}

// checkin sends the machine's state and applies the reply's directives.
func (m *machine) checkin() contract.CheckinReply {
	m.f.t.Helper()
	reply, err := m.tryCheckin()
	if err != nil {
		m.f.t.Fatalf("%s check-in: %v", m.id, err)
	}
	return reply
}

func (m *machine) tryCheckin() (contract.CheckinReply, error) {
	m.mu.Lock()
	c := contract.Checkin{Machine: m.id, Session: m.session, PreviousSession: m.prev, Version: "v7-scenario",
		Sample: m.sample(), Ready: m.ready, Prewarm: true, ParallelBuilds: true, PrewarmReceipts: true, PublicEnvironments: m.publicEnvironments,
		SetupPermits: m.setups, BuildStaging: m.buildStaging, Environments: m.environments, Cached: m.cached, Attempts: []contract.AttemptReport{}}
	if !m.sentInv {
		inv := m.k.inventory(m.id)
		inv.Tools = slices.Clone(m.tools)
		c.Inventory = &inv
	}
	for _, a := range m.attempts {
		c.Attempts = append(c.Attempts, contract.AttemptReport{Ref: a.ref, Phase: a.phase, Started: a.began != nil, StartedAt: a.began, Cause: a.cause,
			Stopping: a.localStop != "", StopKind: a.localStop})
	}
	m.mu.Unlock()
	reply, err := m.c.Checkin(m.f.ctx, c)
	if api := (*contract.APIError)(nil); errors.As(err, &api) && api.Code == contract.CodeMachineUnknown {
		// As the worker does: introduce the machine again, next check-in.
		m.mu.Lock()
		m.sentInv = false
		m.mu.Unlock()
		reply, err = m.tryCheckin()
	}
	if err != nil {
		return reply, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sentInv, m.prev, m.reply = true, "", reply
	for _, t := range reply.Tools { // answered on the next check-in, as the worker does
		if slices.Contains(m.path, t) && !slices.Contains(m.tools, t) {
			m.tools, m.sentInv = append(m.tools, t), false
		}
	}
	for _, r := range c.Attempts {
		if a := m.attempts[r.Ref]; a != nil && a.phase == contract.PhaseReleased {
			delete(m.attempts, r.Ref)
		}
	}
	for _, ref := range reply.Stale {
		delete(m.attempts, ref)
	}
	for _, d := range reply.Directives {
		a := m.attempts[d.Ref]
		switch d.Action {
		case contract.ActStart:
			if a == nil && d.Launch != nil {
				// A reach-sized reservation is not a command instantly filling RAM.
				ram := uint64(m.k.ramGB * float64(gib))
				a = &held{ref: d.Ref, launch: *d.Launch, phase: contract.PhaseRunning, foot: min(d.Launch.Expected["ram"], ram-gib)}
				if m.refuse != nil {
					a.phase, a.cause = contract.PhaseRefused, m.refuse
				} else if m.checks && d.Launch.Check {
					a.phase = contract.PhasePreparing
				} else {
					now := m.f.clock.Now()
					a.began = &now
				}
				m.attempts[d.Ref] = a
				m.starts++
			}
		case contract.ActStop, contract.ActKill:
			if a != nil && a.stop == nil {
				dd := d
				a.stop = &dd
				if a.phase == contract.PhaseRunning || a.phase == contract.PhaseFrozen {
					a.phase = contract.PhaseSaving
				}
			}
		case contract.ActRelease:
			if a != nil {
				a.phase = contract.PhaseReleased
			}
		}
	}
	return reply, nil
}

// running lists the attempts the machine runs now.
func (m *machine) running() []contract.AttemptRef {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []contract.AttemptRef
	for ref, a := range m.attempts {
		if a.phase == contract.PhaseRunning || a.phase == contract.PhaseSaving {
			out = append(out, ref)
		}
	}
	slices.SortFunc(out, func(a, b contract.AttemptRef) int { return strings.Compare(a.Job, b.Job) })
	return out
}

// runs reports whether the machine holds a live attempt of job.
func (m *machine) runs(job string) bool {
	for _, r := range m.running() {
		if r.Job == job {
			return true
		}
	}
	return false
}

// runsAny is a condition for until.
func (m *machine) runsAny(job string) func() bool { return func() bool { return m.runs(job) } }

func (m *machine) attempt(job string) *held {
	m.mu.Lock()
	defer m.mu.Unlock()
	var best *held
	for ref, a := range m.attempts {
		if ref.Job == job && a.phase != contract.PhaseReleased && (best == nil || ref.Attempt > best.ref.Attempt) {
			best = a
		}
	}
	return best
}

// stopped is the stop directive the queue sent for job, if any.
func (m *machine) stopped(job string) *contract.Directive {
	if a := m.attempt(job); a != nil {
		m.mu.Lock()
		defer m.mu.Unlock()
		return a.stop
	}
	return nil
}

// exit ends job's attempt: outputs are uploaded, then the result is
// completed. A nonzero code after a stop is the planned stop's end; any
// other nonzero code is the command's own failure.
func (m *machine) exit(job string, exitCode int, outputs map[string]string) error {
	m.f.t.Helper()
	a := m.attempt(job)
	if a == nil {
		m.f.t.Fatalf("%s holds no attempt of %s", m.id, job)
	}
	res := contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session, ExitCode: &exitCode, Released: true, Run: cmp.Or(a.run, time.Minute), StartedAt: a.began,
		Setup: a.staging + a.setup, Staging: a.staging, StagedBytes: a.staged,
		Peaks: map[string]contract.PoolPeak{"ram": {Bytes: a.foot, Expected: a.launch.Expected["ram"], Clean: true}}}
	switch {
	case a.stop != nil && exitCode != 0:
		res.Outcome, res.Cause = contract.OutcomePlanned, &contract.Cause{Operation: "stop", Class: "planned", Code: string(a.stop.Cause)}
		if a.stop.Cause == contract.StopCancel {
			res.Outcome = contract.OutcomeCancelled
		}
	case exitCode == 0:
		res.Success, res.Outcome = true, contract.OutcomeAccepted
		res.Outputs = contract.FileManifest{}
		for name, data := range outputs {
			res.Outputs[name] = m.f.put(data)
		}
	default:
		res.Outcome, res.Cause = contract.OutcomeJobFault, &contract.Cause{Operation: "command", Class: "command_exit", ExitCode: &exitCode}
	}
	err := m.c.Complete(m.f.ctx, res)
	switch {
	case err == nil:
		m.mu.Lock()
		a.phase = contract.PhaseExited
		m.mu.Unlock()
	case code(err) == contract.CodeRequestStale:
		// The simulated tree exited. A fenced result still needs an
		// exact release report during the next check-in.
		m.mu.Lock()
		a.phase = contract.PhaseReleased
		m.mu.Unlock()
	}
	return err
}

// save publishes a checkpoint generation for job's attempt.
func (m *machine) save(job string, gen int64, data string) (contract.CheckpointAck, error) {
	m.f.t.Helper()
	a := m.attempt(job)
	if a == nil {
		m.f.t.Fatalf("%s holds no attempt of %s", m.id, job)
	}
	file := m.f.put(data)
	marker := m.f.put(`{"generation":` + itoa(gen) + `}`)
	return m.c.PublishCheckpoint(m.f.ctx, contract.CheckpointPublication{Ref: a.ref, Machine: m.id, Session: m.session,
		Checkpoint:  contract.FileCheckpoint{Generation: gen, Files: contract.FileManifest{"generation-" + itoa(gen) + "/state": file}},
		SaveSeconds: 2, Marker: marker})
}

// restartWorker is a new worker process on the machine: a new session that
// reports the attempts it adopted with previous_session.
func (m *machine) restartWorker() {
	m.mu.Lock()
	m.sessions++
	m.prev, m.session = m.session, m.id+"-s"+itoa(int64(m.sessions))
	m.mu.Unlock()
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

// code is an error's API code.
func code(err error) string {
	var e *contract.APIError
	if errors.As(err, &e) {
		return e.Code
	}
	if errors.Is(err, contract.ErrStale) {
		return contract.CodeRequestStale
	}
	return ""
}
