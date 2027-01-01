package scenario

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/dev"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/localfs"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
)

// The test binary is also the runtime's attempt supervisor and launcher.
func TestMain(m *testing.M) {
	runtime.RunTestChild()
	if len(os.Args) == 3 && os.Args[1] == "worker" {
		runWorkerProcess(os.Args[2])
	}
	os.Exit(runTests(m))
}

// Every test runs in parallel, so the process environment is fixed here:
// no submitter default webhook, and a fake uv for the only environment
// build these scenarios run.
func runTests(m *testing.M) int {
	bin, err := os.MkdirTemp("", "myce-scenario-bin")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(bin)
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte(`#!/bin/sh
set -eu
if [ "$1 $2" = "pip compile" ]; then
    exit 1 # no registry to plan from, so the worker installs directly
elif [ "$1" = pip ]; then
    gate=$(sed -n 's/^# wait for //p' requirements.txt)
    if [ -n "$gate" ]; then
        touch "$gate.started"
        while [ ! -e "$gate" ]; do sleep 0.05; done
    fi
    mkdir -p "$UV_CACHE_DIR"
    touch "$UV_CACHE_DIR/.lock"
    printf 'download\n' >> "$UV_CACHE_DIR/package"
    printf 'locked package\n' > installed-package
else
    mkdir -p venv/bin venv/lib/python3.12/site-packages
    touch venv/bin/python
fi
`), 0700); err != nil {
		panic(err)
	}
	os.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	os.Unsetenv("MYCE_NOTIFY")
	return testhost.Run(m)
}

// The worker journeys run real commands on two machines of a dev-style
// fleet: the real queue and API, the real worker, runner and file cache,
// with fake inventory whose owner and sleep signals the test drives. The
// job is the Python checkpoint helper's own save loop.

// Hold the first attempt after three saves so a slow check-in cannot race
// job completion. A move must restore that progress. A worker restart lets
// the original process finish once the new session has bound.
const helperJob = `
import importlib.util, json, os, signal, sys, time
from pathlib import Path
spec = importlib.util.spec_from_file_location("checkpoint", sys.argv[1])
cp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cp)
stop = []
signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
c = cp.Checkpoint()
folder = c.load_files()
step = json.loads((folder / "state.json").read_text())["step"] if folder else 0
pid = Path(os.environ["PIDFILE"])
first = os.environ["MYCE_ATTEMPT"] == "1"
if not first and step < 3:
    sys.exit("moved without restoring the accepted checkpoint")
total = int(sys.argv[2])
while step < total:
    if first and step == 3:
        ready = pid.with_suffix(".tmp")
        ready.write_text(str(os.getpid()))
        ready.replace(pid)
        deadline = time.monotonic() + 60
        while not stop and not Path(str(pid) + ".finish").exists():
            if time.monotonic() > deadline:
                sys.exit("fixture never received a stop or finish request")
            time.sleep(0.02)
    step += 1
    with c.save_files(expected_bytes=64) as f:
        (f / "state.json").write_text(json.dumps({"step": step}))
    if stop:
        sys.exit(143)
open("result.txt", "w").write(str(step))
`

type live struct {
	t          *testing.T
	ctx        context.Context
	root       string
	node       *dev.QueueNode
	queue      dev.QueueConfig
	handler    atomic.Pointer[http.Handler]
	closeQueue func()
	srv        *httptest.Server
	c          *client.Client
	workers    map[string]*liveWorker
	marker     string
}

type liveWorker struct {
	node   contract.NodeConfig
	prober *probe.FakeProber
	native bool
	stop   context.CancelFunc
	done   chan error
	bound  chan struct{}
}

// These machines run native commands with a read-only public cache. They
// have no isolated builder, so their startup never mounts a build volume.
type commandRunner struct{ *runtime.Runner }

func (commandRunner) IsolatesBuilds() bool { return false }

func newLive(t *testing.T, middleware ...func(http.Handler) http.Handler) *live {
	return newLiveWithDevices(t, []probe.FakeDevice{{Platform: "fake", MemoryGB: 8}}, middleware...)
}

func newLiveWithDevices(t *testing.T, devices []probe.FakeDevice, middleware ...func(http.Handler) http.Handler) *live {
	return newLiveConfigured(t, devices, dev.QueueConfig{}, middleware...)
}

func newLiveConfigured(t *testing.T, devices []probe.FakeDevice, cfg dev.QueueConfig, middleware ...func(http.Handler) http.Handler) *live {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	var b [6]byte
	rand.Read(b[:])
	l := &live{t: t, ctx: t.Context(), root: t.TempDir(), workers: map[string]*liveWorker{}, marker: "myce-scenario-" + hex.EncodeToString(b[:])}
	cfg.DB = filepath.Join(l.root, "queue", "queue.db")
	if cfg.Clock == nil {
		cfg.Clock = contract.SystemClock{}
	}
	if cfg.Retention == 0 {
		cfg.Retention = core.DefaultFileRetention
	}
	l.queue = cfg
	l.openQueue()
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := l.handler.Load()
		if current == nil {
			http.Error(w, "test queue is restarting", http.StatusBadGateway)
			return
		}
		(*current).ServeHTTP(w, r)
	})
	for _, wrap := range middleware {
		handler = wrap(handler)
	}
	l.srv = httptest.NewServer(handler)
	var err error
	if l.c, err = client.New(client.Config{Queue: l.srv.URL, Token: "live-token"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for name := range l.workers {
			l.stopWorker(name)
		}
		l.srv.Close()
		l.closeQueue()
		// No process of any attempt outlives its fleet.
		if out, _ := exec.Command("pgrep", "-f", l.marker).Output(); len(strings.TrimSpace(string(out))) > 0 {
			t.Errorf("attempt processes left behind: %s", out)
		}
		// A stopped worker can still hold private data pending release.
		// Only fixture teardown may discard that tree without a receipt.
		if err := localfs.RemoveTree(l.root); err != nil {
			t.Error(err)
		}
	})
	for _, name := range []string{"fake-1", "fake-2"} {
		root := filepath.Join(l.root, "workers", name)
		l.workers[name] = &liveWorker{node: contract.NodeConfig{Host: name, Roles: []string{"worker"}, Queue: l.srv.URL, Role: "node",
			StateRoot: filepath.Join(root, "state"), CacheRoot: filepath.Join(root, "cache")},
			prober: probe.Fake(4, 8, devices).(*probe.FakeProber)}
		l.startWorker(name)
	}
	// A pinned submission is refused if only the other machine has joined.
	for name := range l.workers {
		l.awaitBound(name)
	}
	return l
}

func (l *live) openQueue() {
	l.t.Helper()
	n, err := dev.NewQueue(l.queue)
	if err != nil {
		l.t.Fatal(err)
	}
	l.node = n
	handler := n.HandlerWith(api.Options{Token: "live-token"})
	l.handler.Store(&handler)
	ctx, stop := context.WithCancel(context.Background())
	ran := make(chan error, 1)
	go func() { ran <- n.Run(ctx) }()
	l.closeQueue = sync.OnceFunc(func() {
		l.handler.Store(nil)
		stop()
		if err := <-ran; err != nil {
			l.t.Errorf("queue: %v", err)
		}
		if err := n.Close(); err != nil {
			l.t.Errorf("close queue: %v", err)
		}
	})
}

// roomyDisk keeps what these machines may store independent of the disk the
// tests run on.
func roomyDisk(string) (free, total uint64, err error) { return 500 << 30, 1000 << 30, nil }

func (l *live) startWorker(name string) {
	l.t.Helper()
	w := l.workers[name]
	ctx, stop := context.WithCancel(context.Background())
	w.stop, w.done, w.bound = stop, make(chan error, 1), make(chan struct{})
	var run contract.Runner
	if !w.native {
		cache := filepath.Join(w.node.CacheRoot, "environments")
		r := runtime.New(runtime.Config{StateRoot: w.node.StateRoot, PublicImages: env.PublicImageRoot(cache)})
		run = commandRunner{r.(*runtime.Runner)}
	}
	go func() {
		w.done <- dev.RunWorker(ctx, dev.WorkerConfig{Node: w.node, API: l.c, Transfer: files.NewTransfer(l.srv.URL, "live-token", nil),
			Runner: run, Bound: func() { close(w.bound) },
			Prober: w.prober, Clock: contract.SystemClock{}, Version: "v7-scenario", Disk: roomyDisk})
	}()
}

func (l *live) awaitBound(name string) {
	l.t.Helper()
	w := l.workers[name]
	select {
	case <-w.bound:
	case err := <-w.done:
		w.stop()
		w.stop = nil
		l.t.Fatalf("worker %s exited before binding: %v", name, err)
	case <-testhost.LastCall(l.t):
		l.t.Fatalf("worker %s never bound to the queue", name)
	}
}

// stopWorker ends the worker process; its attempts keep running.
func (l *live) stopWorker(name string) {
	if w := l.workers[name]; w != nil && w.stop != nil {
		w.stop()
		if err := <-w.done; err != nil {
			l.t.Errorf("worker %s: %v", name, err)
		}
		w.stop = nil
	}
}

func (l *live) submit(s contract.Spec) contract.Job {
	l.t.Helper()
	j, err := l.c.Submit(l.ctx, s, "")
	if err != nil {
		l.t.Fatal(err)
	}
	return j
}

func (l *live) job(id string) contract.Job {
	l.t.Helper()
	j, err := l.c.Job(l.ctx, id, "")
	if err != nil {
		l.t.Fatal(err)
	}
	return j
}

// eventually polls the queue until cond holds; the fleet runs on real time.
func (l *live) eventually(what string, cond func() bool) {
	l.t.Helper()
	for last := testhost.LastCall(l.t); !cond(); {
		select {
		case <-last:
			l.t.Fatalf("never: %s", what)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// finishes waits for the job to end and names where it stood if it never does.
func (l *live) finishes(id string) {
	l.t.Helper()
	last := testhost.LastCall(l.t)
	for j := l.job(id); !j.State.Terminal(); j = l.job(id) {
		select {
		case <-last:
			l.t.Fatalf("never finished: %s attempt %d on %s, reason %q, hold %+v, saved %+v", j.State, j.Attempt, j.Machine, j.Reason, j.Hold, j.ResumeFiles)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func TestWorkerReceivesCheckpointInterval(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	s, _ := l.counter("checkpoint-interval", 1)
	s.Run.Command = []string{"sh", "-c", `printf '%s' "$MYCE_CHECKPOINT_INTERRUPTION_SECONDS" > result.txt`}
	j := l.submit(s)
	l.finishes(j.ID)
	got := l.result(l.job(j.ID))
	if seconds, err := strconv.ParseFloat(got, 64); err != nil || seconds != 7200 {
		t.Fatalf("checkpoint interval input = %q, want 7200 seconds", got)
	}
}

// counter is a resumable helper job counting to total.
func (l *live) counter(name string, total int) (contract.Spec, string) {
	repo, _ := filepath.Abs("../..")
	pidfile := filepath.Join(l.t.TempDir(), name+".pid")
	s := contract.Spec{Name: name, Project: "proj", Resumable: true, CheckpointPolicy: "local_files",
		Run: contract.RunSpec{Command: []string{"python3", "-I", "-c", helperJob, filepath.Join(repo, "clients/python/src/mycelium/checkpoint.py"),
			strconv.Itoa(total), l.marker}, Env: map[string]string{"PIDFILE": pidfile}},
		Needs:   contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: 1},
		Outputs: map[string]string{"result.txt": "result.txt"}}
	return s, pidfile
}

func (l *live) result(j contract.Job) string {
	l.t.Helper()
	ref, ok := j.OutputRefs["result.txt"]
	if !ok {
		l.t.Fatalf("no result: %+v", j)
	}
	p := filepath.Join(l.t.TempDir(), "result.txt")
	if err := l.c.Get(l.ctx, ref, p); err != nil {
		l.t.Fatal(err)
	}
	data, _ := os.ReadFile(p)
	return string(data)
}

func (l *live) saved(id string, gen int64) func() bool {
	return func() bool { j := l.job(id); return j.ResumeFiles != nil && j.ResumeFiles.Generation >= gen }
}

// processState is the OS run state of pid ("T" when stopped).
func processState(pid string) string {
	out, _ := exec.Command("ps", "-o", "stat=", "-p", pid).Output()
	return strings.TrimSpace(string(out))
}

func TestWorkerRunsOnceAfterLostSubmitReply(t *testing.T) {
	t.Parallel()
	var committed atomic.Pointer[contract.Job]
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/api/jobs" || committed.Load() != nil {
				next.ServeHTTP(w, r)
				return
			}
			rec := httptest.NewRecorder()
			next.ServeHTTP(rec, r)
			var j contract.Job
			if err := json.Unmarshal(rec.Body.Bytes(), &j); rec.Code != http.StatusOK || err != nil || j.ID == "" {
				t.Errorf("first submission did not commit: HTTP %d, job %q, decode error %v", rec.Code, j.ID, err)
				http.Error(w, "fixture could not submit", http.StatusBadRequest)
				return
			}
			committed.Store(&j)
			http.Error(w, "gateway lost the queue reply", http.StatusBadGateway)
		})
	})
	starts := filepath.Join(t.TempDir(), "starts")
	s := keyed(command("lost-submit"), "lost-submit")
	s.AllowedMachines = []string{"fake-1"}
	s.Run = contract.RunSpec{Command: []string{"sh", "-ec", `echo "$MYCE_JOB_ID" >> "$1"`, l.marker, starts}}
	j := l.submit(s)
	first := committed.Load()
	if first == nil || j.ID != first.ID {
		t.Fatalf("replay acknowledged job %q, first committed job %+v", j.ID, first)
	}
	l.finishes(j.ID)
	got := l.job(j.ID)
	data, err := os.ReadFile(starts)
	if got.State != contract.StateSucceeded || got.Attempt != 1 || got.Starts != 1 || string(data) != j.ID+"\n" || err != nil {
		t.Fatalf("state %s, attempt %d, starts %d, command record %q: %v", got.State, got.Attempt, got.Starts, data, err)
	}
}

func TestGPURefillsWhileResultIsPending(t *testing.T) {
	t.Parallel()
	completing, deliver := make(chan time.Time, 1), make(chan struct{})
	var opened atomic.Bool
	unblock := func() {
		if opened.CompareAndSwap(false, true) {
			close(deliver)
		}
	}
	defer unblock()
	l := newLiveWithDevices(t, []probe.FakeDevice{
		{Platform: "fake", MemoryGB: 24}, {Platform: "fake", MemoryGB: 16},
	}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/workers/complete" {
				select {
				case completing <- time.Now():
				default:
				}
				select {
				case <-deliver:
				case <-r.Context().Done():
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	})
	dir, err := os.MkdirTemp(l.root, "gpu-pids-")
	if err != nil {
		t.Fatal(err)
	}
	spec := func(name, tier, card string, memory float64) contract.Spec {
		return contract.Spec{
			Name: name, Project: "proj", Class: tier, WallTime: "2m",
			Run: contract.RunSpec{Command: []string{"/bin/sh", "-c", `
set -eu
printf '%s' "$$" > "$1.tmp"
mv "$1.tmp" "$1"
while [ ! -f "$1.finish" ]; do sleep 0.05; done
printf '%s' "$2" > result.txt
`, l.marker, filepath.Join(dir, name), name}},
			Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"fake"}}, MemoryGB: memory, HostMemoryGB: 1, CPUCores: 1,
				GPU: &contract.GPUSelection{Devices: []string{card}}},
			Advanced: &contract.Advanced{Pin: &contract.Pin{Host: "fake-1", Reason: "architecture: exercise the fixture host"},
				RequirementReasons: map[string]string{"device": "exercise the fixture card"}},
			Outputs: map[string]string{"result.txt": "result.txt"},
		}
	}
	finish := func(name string) {
		if err := os.WriteFile(filepath.Join(dir, name+".finish"), nil, 0600); err != nil {
			t.Error(err)
		}
	}
	pid := func(name string) string {
		data, _ := os.ReadFile(filepath.Join(dir, name))
		return string(data)
	}
	waitPID := func(name string) string {
		l.eventually(name+" starts a payload", func() bool { return pid(name) != "" })
		return pid(name)
	}
	t.Cleanup(func() {
		names := []string{"first", "resident", "other-card", "peer", "production", "background"}
		for _, name := range names {
			finish(name)
		}
		l.eventually("fixture payloads exit", func() bool {
			for _, name := range names {
				if p := pid(name); p != "" && processState(p) != "" {
					return false
				}
			}
			return true
		})
	})

	first := l.submit(spec("first", "production", "fake:0", 10))
	firstPID := waitPID("first")
	resident := l.submit(spec("resident", "production", "fake:0", 10))
	residentPID := waitPID("resident")
	other := l.submit(spec("other-card", "production", "fake:1", 10))
	otherPID := waitPID("other-card")
	peerSpec := spec("peer", "production", "fake:0", 10)
	peerSpec.Advanced.Pin.Host = "fake-2"
	peer := l.submit(peerSpec)
	peerPID := waitPID("peer")
	background := l.submit(spec("background", "experiment", "fake:0", 10))
	production := l.submit(spec("production", "production", "fake:0", 10))
	l.eventually("the full card holds both queued jobs", func() bool {
		return l.job(production.ID).State == contract.StateQueued && l.job(background.ID).State == contract.StateQueued
	})
	finish("first")
	var completedAt time.Time
	select {
	case completedAt = <-completing:
	case <-testhost.LastCall(t):
		t.Fatal("first worker did not send its completion")
	}
	if processState(firstPID) != "" {
		t.Fatalf("completion was sent before payload %s exited", firstPID)
	}
	l.eventually("production starts while the first result is pending", func() bool { return pid("production") != "" })
	productionPID := pid("production")
	if j := l.job(first.ID); j.State.Terminal() || j.ReleaseConfirmed {
		t.Fatalf("refill depended on accepting the pending result: %+v", j)
	}
	if pid("background") != "" || processState(residentPID) == "" || processState(otherPID) == "" || processState(peerPID) == "" {
		t.Fatalf("background or existing jobs changed during refill: background PID %q, resident PIDs %s, %s and %s",
			pid("background"), residentPID, otherPID, peerPID)
	}
	t.Logf("payload %s exited. Observed production payload %s %s after the held completion request, with resident PIDs %s, %s and %s alive",
		firstPID, productionPID, time.Since(completedAt).Round(time.Millisecond), residentPID, otherPID, peerPID)

	unblock()
	finish("production")
	waitPID("background")
	finish("background")
	finish("resident")
	finish("other-card")
	finish("peer")
	for _, j := range []contract.Job{first, production, background, resident, other, peer} {
		l.finishes(j.ID)
		got := l.job(j.ID)
		if got.State != contract.StateSucceeded || got.Starts != 1 || got.Attempt != 1 || l.result(got) != j.Spec.Name {
			t.Fatalf("%s did not complete exactly once with its output: %+v", j.Spec.Name, got)
		}
	}
}

// TestScenarioWorker runs the planned stop, owner return, sleep, refused
// launch and restart journeys on real processes.
func TestScenarioWorker(t *testing.T) {
	t.Parallel()
	t.Run("a planned stop moves a saving job, which resumes from its last save", func(t *testing.T) {
		t.Parallel()
		l := newLive(t)
		s, _ := l.counter("moved", 6)
		j := l.submit(s)
		l.eventually("a save is accepted", l.saved(j.ID, 3))
		original := l.job(j.ID)
		from := original.Machine
		var st contract.HostState
		if err := l.c.Call(l.ctx, http.MethodPost, "/api/hosts/"+from+"/maintenance", contract.HostOff{Machine: from, Off: true, Stop: true, Reason: "service"}, &st); err != nil {
			t.Fatal(err)
		}
		l.eventually("it moves to the other machine", func() bool { m := l.job(j.ID).Machine; return m != "" && m != from })
		l.finishes(j.ID)
		done := l.job(j.ID)
		if done.State != contract.StateSucceeded || done.InfrastructureRetries != 0 || done.Attempt < 2 || l.result(done) != "6" {
			t.Fatalf("after the move: %s attempt %d retries %d", done.State, done.Attempt, done.InfrastructureRetries)
		}
		late := filepath.Join(t.TempDir(), "late.txt")
		if err := os.WriteFile(late, []byte("late result"), 0600); err != nil {
			t.Fatal(err)
		}
		ref, err := l.c.PutPath(l.ctx, late)
		if err != nil {
			t.Fatal(err)
		}
		zero := 0
		err = l.c.Complete(l.ctx, contract.AttemptResult{
			Ref: contract.AttemptRef{Job: j.ID, Attempt: original.Attempt}, Machine: from, Session: original.Session,
			Success: true, ExitCode: &zero, Released: true, Outputs: contract.FileManifest{"result.txt": ref},
		})
		if code(err) != contract.CodeRequestStale {
			t.Fatalf("late completion from attempt %d: %v", original.Attempt, err)
		}
		if got := l.job(j.ID); got.State != contract.StateSucceeded || got.Attempt != done.Attempt || l.result(got) != "6" {
			t.Fatalf("late completion changed the winner: %s attempt %d", got.State, got.Attempt)
		}
	})
	t.Run("a sleep notice resumes the job on the other machine from its last save", func(t *testing.T) {
		t.Parallel()
		l := newLive(t)
		s, _ := l.counter("sleepy", 6)
		j := l.submit(s)
		l.eventually("a save is accepted", l.saved(j.ID, 3))
		from := l.job(j.ID).Machine
		l.workers[from].prober.Emit(contract.SignalSleepSoon, contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true})
		l.eventually("it moves", func() bool { m := l.job(j.ID).Machine; return m != "" && m != from })
		l.finishes(j.ID)
		l.workers[from].prober.Emit(contract.SignalWoke, contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true})
		if done := l.job(j.ID); done.State != contract.StateSucceeded || done.InfrastructureRetries != 0 || done.Losses != 0 || l.result(done) != "6" {
			t.Fatalf("after sleep: %s retries %d losses %d", done.State, done.InfrastructureRetries, done.Losses)
		}
	})
	t.Run("a launch only its submitter can fix fails", func(t *testing.T) {
		l := newLive(t)
		s, _ := l.counter("bad-workdir", 3)
		s.Run.Workdir = "missing-workdir"
		j := l.submit(s)
		l.eventually("it fails", func() bool {
			j := l.job(j.ID)
			return j.State == contract.StateFailed && j.DiagnosticCode == "workdir_invalid"
		})
	})
	t.Run("a restarted worker keeps custody through slow check-ins", func(t *testing.T) {
		t.Parallel()
		var slow atomic.Bool
		l := newLive(t, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if slow.Load() && r.URL.Path == "/api/workers/checkin" {
					// The worker starts with a one-second contact period.
					select {
					case <-time.After(1500 * time.Millisecond):
					case <-r.Context().Done():
						return
					}
				}
				next.ServeHTTP(w, r)
			})
		})
		s, pidfile := l.counter("kept", 6)
		j := l.submit(s)
		l.eventually("a save is accepted", l.saved(j.ID, 3))
		on := l.job(j.ID).Machine
		l.eventually("the original job records its PID", func() bool {
			_, err := os.Stat(pidfile)
			return err == nil
		})
		pid, err := os.ReadFile(pidfile)
		if err != nil {
			t.Fatal(err)
		}
		finish := sync.OnceFunc(func() {
			if err := os.WriteFile(pidfile+".finish", nil, 0600); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(func() {
			slow.Store(false)
			finish()
			l.eventually("original payload exits", func() bool { return processState(string(pid)) == "" })
		})
		l.stopWorker(on)
		slow.Store(true)
		l.startWorker(on)
		l.awaitBound(on)
		slow.Store(false)
		if got, err := os.ReadFile(pidfile); err != nil || !bytes.Equal(got, pid) || processState(string(pid)) == "" {
			t.Fatalf("original process %q did not survive the worker restart: %q, %v", pid, got, err)
		}
		finish()
		l.finishes(j.ID)
		if done := l.job(j.ID); done.State != contract.StateSucceeded || done.Attempt != 1 || done.Machine != on || l.result(done) != "6" {
			t.Fatalf("after the restart: %s attempt %d on %s", done.State, done.Attempt, done.Machine)
		}
	})
}

func TestLaunchSidecarExhaustsAttemptCap(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	limit := 0.125
	port := 0
	j := l.submit(contract.Spec{
		Name: "sidecar-cap", Project: "proj", MemoryLimitGB: &limit,
		Needs:         contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: 1},
		KeepOnFailure: []contract.KeepFile{{Path: "sidecar-started"}},
		Run: contract.RunSpec{Command: []string{"true"}, Sidecars: []contract.Sidecar{{
			Name: "server", Port: &port, Readiness: &contract.Readiness{Path: "/", Timeout: "10s"},
			Command: []string{"python3", "-I", "-c", `import sys, time
with open("sidecar-started", "w") as f:
    f.write(sys.argv[1])
data = bytearray(160 << 20)
time.sleep(20)`, l.marker},
		}}},
	})
	l.eventually("sidecar exit settles", func() bool {
		j = l.job(j.ID)
		return j.State.Terminal() || j.ExecutionCause != nil
	})
	if j.State != contract.StateFailed || j.DiagnosticCode != "memory_killed" || j.Attempt != 1 || j.Starts != 0 || j.StartedAt != nil ||
		j.ExecutionCause == nil || j.ExecutionCause.Class != "job" || j.ExecutionCause.Code != "memory_killed" {
		t.Fatalf("sidecar cap: %s (%s), attempts %d, starts %d, cause %+v", j.State, j.DiagnosticCode, j.Attempt, j.Starts, j.ExecutionCause)
	}
	if j.KeptFiles[1]["sidecar-started"].SizeBytes != int64(len(l.marker)) {
		t.Fatalf("missing evidence the sidecar started before the kill: %+v", j.KeptFiles)
	}
	if len(j.MemoryAttempts) != 1 || j.MemoryAttempts[0].MemoryPeak == nil || j.MemoryAttempts[0].MemoryPeak.HostGB < limit {
		t.Fatalf("lost the charge that crossed the limit: %+v", j.MemoryAttempts)
	}
}

func TestScenarioQualificationRefusalDeliversStderr(t *testing.T) {
	t.Parallel()
	const stderr = "fixture qualification: expected device output is missing"
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/workers/log-batch" {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if bytes.Contains(body, []byte(stderr)) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_, _ = io.WriteString(w, `{"code":"request_stale","error":"attempt or input custody is stale"}`)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
			}
			next.ServeHTTP(w, r)
		})
	})
	x := fixtureExtension()
	x.Files["check.sh"] = []byte("printf '%s\\n' '" + stderr + "' >&2\nexit 1\n")
	if registered, err := l.node.Queue.AddExtension(l.ctx, x); err != nil || !registered.OK {
		t.Fatalf("register: %+v %v", registered, err)
	}
	j := l.submit(contract.Spec{Name: "qualification log", Project: "fixture", Extension: "fixture@1", AllowedMachines: []string{"fake-1"}})
	l.eventually("the failed qualification reaches the queue", func() bool {
		return l.job(j.ID).ExecutionCause != nil
	})
	if got := l.job(j.ID); got.State != contract.StateQueued || got.ExecutionCause.Code != contract.CauseQualificationFailed || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("qualification refusal: state %s, cause %+v, losses %d, retries %d", got.State, got.ExecutionCause, got.Losses, got.InfrastructureRetries)
	}
	l.checkQualificationLog(j.ID, stderr)
}

func TestScenarioEphemeralQualificationUsesHealthyRoute(t *testing.T) {
	t.Parallel()
	const stderr = "fixture qualification: fake-1 cannot produce the expected result"
	l := newLive(t)
	if _, err := l.node.Queue.SetHostOff(l.ctx, contract.HostOff{Machine: "fake-2", Off: true}); err != nil {
		t.Fatal(err)
	}
	gate := filepath.Join(l.root, "qualification-gate")
	// Release the check on failure too, before the workers are stopped.
	t.Cleanup(func() { _ = os.WriteFile(gate, nil, 0600) })
	x := fixtureExtension()
	x.Files["check.sh"] = []byte(`
if [ "$MYCE_MACHINE" = fake-1 ]; then
    while [ ! -f ` + strconv.Quote(gate) + ` ]; do sleep 0.05; done
    echo '` + stderr + `' >&2
    exit 1
fi
[ "$MYCE_MACHINE" = fake-2 ] && cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"
`)
	if registered, err := l.node.Queue.AddExtension(l.ctx, x); err != nil || !registered.OK {
		t.Fatalf("register: %+v %v", registered, err)
	}
	j := l.submit(contract.Spec{Name: "qualification routes", Project: "fixture",
		Extension: "fixture@1", WorkerData: contract.WorkerDataEphemeral})
	l.eventually("the first grant goes to fake-1", func() bool {
		current := l.job(j.ID)
		return current.Attempt == 1 && current.Machine == "fake-1"
	})
	if _, err := l.node.Queue.SetHostOff(l.ctx, contract.HostOff{Machine: "fake-2"}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	l.finishes(j.ID)
	got := l.job(j.ID)
	if got.State != contract.StateSucceeded || got.Attempt != 2 || got.Machine != "fake-2" || got.Starts != 1 ||
		got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("qualification route: state %s, attempt %d on %s, starts %d, losses %d, retries %d",
			got.State, got.Attempt, got.Machine, got.Starts, got.Losses, got.InfrastructureRetries)
	}
	l.checkQualificationLog(j.ID, stderr)
}

func (l *live) checkQualificationLog(id, stderr string) {
	l.t.Helper()
	logs, err := l.c.Logs(l.ctx, id, 0)
	if err != nil {
		l.t.Fatal(err)
	}
	seen := 0
	for _, row := range logs {
		if strings.Contains(row.Text, stderr) && row.Attempt == 1 {
			seen++
		}
	}
	if seen != 1 {
		l.t.Fatalf("owner saw %d copies of the first qualification stderr, logs: %+v", seen, logs)
	}
}

// An ephemeral job's transferred result survives the deletion of its worker data.
func TestScenarioEphemeralWorkerData(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"job", "shared host", "killed", "unaccepted"} {
		t.Run(name, func(t *testing.T) { t.Parallel(); testPrivateResult(t, name) })
	}
}

func (l *live) shareWorker(name string) {
	l.t.Helper()
	set := func(request contract.HostOff) error {
		request.Machine = name
		_, err := l.node.Queue.SetHostOff(l.ctx, request)
		return err
	}
	if err := set(contract.HostOff{Off: true}); err != nil {
		l.t.Fatal(err)
	}
	// The profile needs a current memory reading, and a worker's newest one can
	// be missing or stale for a moment. Only the queue can say when it has one.
	l.eventually(name+" reports its memory", func() bool {
		err := set(contract.HostOff{Action: "profile", InteractiveReserveGB: 1})
		var api *contract.APIError
		if err != nil && (!errors.As(err, &api) || api.Code != "host_control_invalid") {
			l.t.Fatal(err)
		}
		return err == nil
	})
	if err := set(contract.HostOff{}); err != nil {
		l.t.Fatal(err)
	}
}

// Check the actual private bytes after the command has lost its mount
// namespace. Both the upper and the kernel work directory must still be
// inside the attempt tree that the worker will verify as removed.
func checkPrivateFiles(t *testing.T, root string, volatile bool) {
	t.Helper()
	const input = "ephemeral payload"
	files := map[string]string{"work/input": input, "work/result.txt": input + input, "checkpoint/state": input + input}
	if _, err := os.Stat(filepath.Join(root, "log")); err != nil {
		t.Fatal(err)
	}
	if volatile {
		layers, err := filepath.Glob(filepath.Join(root, ".myce-volatile", "view-*"))
		if err != nil || len(layers) != 2 {
			t.Fatalf("private layers: %v, %v", layers, err)
		}
		for _, layer := range layers {
			for _, dir := range []string{"upper", "work"} {
				if info, err := os.Stat(filepath.Join(layer, dir)); err != nil || !info.IsDir() {
					t.Fatalf("missing %s/%s: %v", layer, dir, err)
				}
			}
		}
		files[".myce-volatile/view-*/upper/scratch"] = input + input
		files[".myce-volatile/view-*/upper/cache/cache"] = input
	} else {
		files["scratch/scratch"] = input + input
		files["tmp/cache/cache"] = input
	}
	for pattern, want := range files {
		matches, err := filepath.Glob(filepath.Join(root, pattern))
		if err != nil || len(matches) != 1 {
			t.Fatalf("private %s: %v, %v", pattern, matches, err)
		}
		if data, err := os.ReadFile(matches[0]); err != nil || string(data) != want {
			t.Fatalf("private %s = %q, %v", pattern, data, err)
		}
	}
}

func testPrivateResult(t *testing.T, scenario string) {
	transfer, accept := make(chan struct{}), make(chan struct{})
	var result contract.AttemptResult
	var firstComplete atomic.Bool
	var acceptRelease atomic.Bool
	var acceptReceipt atomic.Bool
	var gotStale atomic.Bool
	recoveryCheckin := make(chan struct{}, 1)
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/workers/complete":
				if firstComplete.CompareAndSwap(false, true) {
					body, err := io.ReadAll(r.Body)
					if err == nil {
						err = json.Unmarshal(body, &result)
					}
					if err != nil {
						t.Errorf("invalid completion: %v", err)
					}
					r.Body = io.NopCloser(bytes.NewReader(body))
					close(transfer)
					select {
					case <-accept:
						if scenario == "unaccepted" {
							http.Error(w, "result refused", http.StatusBadRequest)
							return
						}
					case <-t.Context().Done():
						// A failed assertion must also release the server.
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					case <-r.Context().Done():
						return
					}
					response := httptest.NewRecorder()
					next.ServeHTTP(response, r)
					if response.Code != http.StatusNoContent && response.Code != http.StatusOK {
						t.Errorf("first result completion status = %d", response.Code)
					}
					http.Error(w, "lost result acknowledgement", http.StatusServiceUnavailable)
					return
				}
				// Complete was committed but its reply was lost. Withhold the
				// check-in that confirms it until Complete is replayed over HTTP.
				response := httptest.NewRecorder()
				next.ServeHTTP(response, r)
				if response.Code == http.StatusConflict {
					gotStale.Store(true)
				}
				for name, values := range response.Header() {
					w.Header()[name] = values
				}
				w.WriteHeader(response.Code)
				_, _ = response.Body.WriteTo(w)
				return
			case "/api/workers/checkin":
				if firstComplete.Load() && !acceptRelease.Load() {
					if gotStale.Load() {
						select {
						case recoveryCheckin <- struct{}{}:
						default:
						}
					}
					http.Error(w, "release transport unavailable", http.StatusServiceUnavailable)
					return
				}
				if !acceptReceipt.Load() {
					// Read a copy so ordinary check-ins can still reach the queue.
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read check-in: %v", err)
						return
					}
					r.Body = io.NopCloser(bytes.NewReader(body))
					var c contract.Checkin
					if err := json.Unmarshal(body, &c); err == nil {
						for _, a := range c.Attempts {
							if a.Deletion != nil {
								http.Error(w, "receipt transport unavailable", http.StatusServiceUnavailable)
								return
							}
						}
					}
				}
			}
			next.ServeHTTP(w, r)
		})
	})
	payload := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(payload, []byte("ephemeral payload"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := l.c.PutPath(l.ctx, payload)
	if err != nil {
		t.Fatal(err)
	}
	policy := contract.WorkerDataEphemeral
	if scenario == "shared host" {
		l.shareWorker("fake-1")
		policy = ""
	}
	end := ""
	if scenario == "killed" {
		end = "kill -KILL $$"
	}
	j := l.submit(contract.Spec{
		Name: "ephemeral", Project: "proj", WorkerData: policy, AllowedMachines: []string{"fake-1"},
		Run: contract.RunSpec{Command: []string{"sh", "-ec", `
			test -z "${MYCE_TOKEN+x}"
			cat input "$MYCE_INPUT_SHARED" >result.txt
			cp result.txt "$MYCE_CHECKPOINT_DIR/state"
			cp result.txt "$MYCE_SCRATCH_DIR/scratch"
			mkdir -p "$XDG_CACHE_HOME"
			cp input "$XDG_CACHE_HOME/cache"
			chmod 500 "$XDG_CACHE_HOME"
			echo ephemeral-log
		` + end, l.marker}},
		Needs:        contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: 1},
		Files:        contract.FileManifest{"input": ref},
		SharedInputs: map[string]contract.SharedInput{"shared": {SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}},
		Outputs:      map[string]string{"result.txt": "result.txt"},
	})
	select {
	case <-transfer:
	case <-testhost.LastCall(t):
		t.Fatal("worker never submitted the result")
	}
	j = l.job(j.ID)
	m := l.workers[j.Machine]
	if m == nil {
		t.Fatalf("unexpected machine %q", j.Machine)
	}
	name := j.ID + "-" + strconv.Itoa(j.Attempt)
	root := filepath.Join(m.node.StateRoot, "attempts", name)
	volatile := result.EnvironmentView != nil && result.EnvironmentView.TemporaryMethod == "overlayfs_volatile"
	if os.Getenv("MYCE_TEST_REQUIRE_OVERLAY") == "1" && !volatile {
		t.Fatalf("temporary storage: %+v", result.EnvironmentView)
	}
	checkPrivateFiles(t, root, volatile)
	if j.State.Terminal() || len(j.WorkerDataDeletions) != 0 {
		t.Fatalf("job settled before transfer acceptance")
	}
	close(accept)
	if scenario == "unaccepted" {
		l.eventually("unaccepted tree preserved", func() bool {
			_, err := os.Stat(filepath.Join(m.node.StateRoot, "preserved", name+".json"))
			return err == nil
		})
		l.stopWorker(j.Machine)
		checkPrivateFiles(t, root, volatile)
		if got := l.job(j.ID); got.State == contract.StateSucceeded || len(got.WorkerDataDeletions) != 0 {
			t.Fatal("unaccepted result was accepted or certified deleted")
		}
		return
	}
	l.finishes(j.ID)
	select {
	case <-recoveryCheckin:
	case <-testhost.LastCall(t):
		t.Fatal("worker never retried the lost Complete reply and checked in")
	}
	checkPrivateFiles(t, root, volatile) // the worker still lacks confirmation of the lost reply
	acceptRelease.Store(true)
	j = l.job(j.ID)
	if scenario == "killed" {
		if j.State != contract.StateFailed || j.ExecutionCause == nil || !strings.Contains(j.ExecutionCause.Reason, "signal 9") {
			t.Fatalf("killed command: %s %+v", j.State, j.ExecutionCause)
		}
	} else if got := l.result(j); j.State != contract.StateSucceeded || got != "ephemeral payloadephemeral payload" {
		t.Fatalf("result = %q", got)
	}
	cache := filepath.Join(m.node.CacheRoot, "inputs", contract.FileKey(ref))
	if _, err := os.Lstat(cache); !os.IsNotExist(err) {
		t.Fatalf("ephemeral input has a shared cache copy: %v", err)
	}
	l.eventually("attempt data deleted", func() bool {
		_, err := os.Lstat(root)
		return os.IsNotExist(err)
	})
	if len(l.job(j.ID).WorkerDataDeletions) != 0 {
		t.Fatal("queue recorded a receipt it never received")
	}
	// The unacknowledged receipt must survive a worker restart.
	l.stopWorker(j.Machine)
	l.startWorker(j.Machine)
	acceptReceipt.Store(true)
	l.eventually("receipt accepted", func() bool {
		return l.job(j.ID).WorkerDataDeletions[j.Attempt].Verified
	})
	receipt := l.job(j.ID).WorkerDataDeletions[j.Attempt]
	if volatile && (receipt.EnvironmentView == nil || receipt.EnvironmentView.TemporaryMethod != "overlayfs_volatile") {
		t.Fatalf("deletion receipt lost the temporary view: %+v", receipt)
	}
	if receipt.Machine != j.Machine || receipt.At.IsZero() || !slices.Equal(receipt.Removed, []string{"attempt_tree", "custody_payload"}) {
		t.Fatalf("deletion receipt = %+v", receipt)
	}
	l.eventually("custody journal retired", func() bool {
		_, err := os.Lstat(filepath.Join(m.node.StateRoot, "custody", name+".json"))
		return os.IsNotExist(err)
	})
}

func TestScenarioEphemeralPublicEnvironmentReuse(t *testing.T) {
	t.Parallel()
	sandboxes := runtime.Sandboxes()
	if !slices.Contains(sandboxes, "seatbelt") && !slices.Contains(sandboxes, "bwrap") {
		t.Skip("this host cannot expose a read-only cache to a plain command")
	}
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Exercise the existing read-only public cache on an older worker
			// inventory. Workers with isolated builds use a writable view.
			if r.URL.Path == "/api/workers/checkin" {
				var checkin contract.Checkin
				if err := json.NewDecoder(r.Body).Decode(&checkin); err != nil {
					t.Error(err)
					http.Error(w, "decode check-in", http.StatusBadRequest)
					return
				}
				r.Body.Close()
				if checkin.Inventory != nil {
					checkin.Inventory.IsolatedEnvironmentBuilds = ""
				}
				data, err := json.Marshal(checkin)
				if err != nil {
					t.Error(err)
					http.Error(w, "encode check-in", http.StatusBadRequest)
					return
				}
				r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(data)), int64(len(data))
			}
			next.ServeHTTP(w, r)
		})
	})
	s := contract.Spec{
		Project: "proj", WorkerData: contract.WorkerDataEphemeral,
		AllowedMachines: []string{"fake-1"},
		Needs:           contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"fake"}}, MemoryGB: 1, HostMemoryGB: 1},
		Environment: contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
			Files: map[string][]byte{"requirements.txt": []byte("packaging==25.0 --hash=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n")}},
		Run: contract.RunSpec{Command: []string{"sh", "-ec", `
			mkdir -p "$XDG_CACHE_HOME"
			echo private > "$XDG_CACHE_HOME/data"
			if (cp "$XDG_CACHE_HOME/data" "$MYCE_ENVIRONMENT_DIR/attempt-data") 2>/dev/null; then
				exit 99
			fi
			cat "$MYCE_ENVIRONMENT_DIR/installed-package" "$XDG_CACHE_HOME/data" > result.txt
		`, l.marker}},
		Outputs: map[string]string{"result.txt": "result.txt"},
	}
	m := l.workers["fake-1"]
	for _, name := range []string{"first", "repeat"} {
		s.Name = name
		j := l.submit(s)
		l.eventually("first attempt finishes", func() bool { return l.job(j.ID).State.Terminal() })
		j = l.job(j.ID)
		if j.State != contract.StateSucceeded || j.Attempt != 1 || l.result(j) != "locked package\nprivate\n" {
			t.Fatalf("%s: unexpected reused result, state=%s attempt=%d code=%s", name, j.State, j.Attempt, j.DiagnosticCode)
		}
		l.eventually("deletion receipt accepted", func() bool {
			return l.job(j.ID).WorkerDataDeletions[1].Verified
		})
		receipt := l.job(j.ID).WorkerDataDeletions[1]
		if !slices.Equal(receipt.Retained, []string{"public_package_environment", "public_package_downloads"}) {
			t.Fatalf("%s: deletion receipt = %+v", name, receipt)
		}
		if _, err := os.Stat(filepath.Join(m.node.StateRoot, "attempts", j.ID+"-1")); !os.IsNotExist(err) {
			t.Fatalf("%s: attempt tree remains: %v", name, err)
		}
	}
	data, err := os.ReadFile(filepath.Join(m.node.CacheRoot, "environments", "downloads", "public-uv-wheels", "package"))
	if err != nil || string(data) != "download\n" {
		t.Fatalf("the worker should download the public package once: %q, %v", data, err)
	}
	// The same verified public recipe builds within each shared-host
	// attempt. A warm reader on the other worker keeps its own cache.
	l.shareWorker("fake-2")
	s.AllowedMachines = []string{"fake-2"}
	s.Run.Command = []string{"sh", "-ec", `
		test "${MYCE_ENVIRONMENT_DIR#"$MYCE_SCRATCH_DIR"/}" != "$MYCE_ENVIRONMENT_DIR"
		cat "$MYCE_ENVIRONMENT_DIR/installed-package" "$MYCE_SCRATCH_DIR/environment/downloads/public-uv-wheels/package" > result.txt
	`, l.marker}
	m = l.workers["fake-2"]
	for _, name := range []string{"private-first", "private-repeat"} {
		s.Name = name
		j := l.submit(s)
		l.eventually("private release", func() bool {
			return l.job(j.ID).WorkerDataDeletions[1].Verified
		})
		j = l.job(j.ID)
		receipt := j.WorkerDataDeletions[1]
		if j.State != contract.StateSucceeded || l.result(j) != "locked package\ndownload\n" ||
			len(receipt.Retained)+len(receipt.RetainedArtifacts)+len(receipt.IsolatedEnvironments) != 0 {
			t.Fatalf("private build %s: %s %+v", name, j.State, receipt)
		}
		for _, path := range []string{filepath.Join(m.node.StateRoot, "attempts", j.ID+"-1"),
			filepath.Join(m.node.CacheRoot, "environments", "downloads"), filepath.Join(m.node.CacheRoot, "environments", "envs-v2")} {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("%s remains: %v", path, err)
			}
		}
	}
	// An ordinary job's environment is all a shared host keeps, for the next
	// one, also through a restart of its worker.
	s.WorkerData = ""
	s.Run.Command = []string{"sh", "-ec", `cat "$MYCE_ENVIRONMENT_DIR/installed-package" > result.txt`, l.marker}
	var kept os.FileInfo
	for _, name := range []string{"kept-first", "kept-repeat", "kept-restarted"} {
		if name == "kept-restarted" {
			l.stopWorker("fake-2")
			l.startWorker("fake-2")
		}
		s.Name = name
		j := l.submit(s)
		l.eventually("files deleted", func() bool { return l.job(j.ID).WorkerDataDeletions[1].Verified })
		j = l.job(j.ID)
		if retained := j.WorkerDataDeletions[1].Retained; j.State != contract.StateSucceeded || l.result(j) != "locked package\n" ||
			!slices.Equal(retained, []string{contract.RetainedProjectEnvironment}) {
			t.Fatalf("%s: %s, retained %v", name, j.State, retained)
		}
		if _, err := os.Stat(filepath.Join(m.node.StateRoot, "attempts", j.ID+"-1")); !os.IsNotExist(err) {
			t.Fatalf("%s: its files remain: %v", name, err)
		}
		dirs, _ := filepath.Glob(filepath.Join(m.node.CacheRoot, "environments", "envs-v2", "*"))
		if len(dirs) != 1 {
			t.Fatalf("%s: environments kept: %v", name, dirs)
		}
		now, err := os.Stat(filepath.Join(dirs[0], "installed-package"))
		if err != nil || kept != nil && !os.SameFile(kept, now) {
			t.Fatalf("%s: built again: %v", name, err)
		}
		kept = now
		l.eventually("queue knows the environment is there", func() bool {
			v, err := l.node.Queue.View(l.ctx)
			return err == nil && slices.ContainsFunc(v.Machines, func(m contract.MachineView) bool {
				return m.ID == "fake-2" && slices.Contains(m.Ready, filepath.Base(dirs[0]))
			})
		})
	}
}

// runWorkerProcess is a worker that a test can kill as a crash would.
func runWorkerProcess(config string) {
	var node contract.NodeConfig
	raw, err := os.ReadFile(config)
	if err == nil {
		err = json.Unmarshal(raw, &node)
	}
	var c *client.Client
	if err == nil {
		c, err = client.New(client.Config{Queue: node.Queue, Token: "live-token"})
	}
	if err == nil {
		run := runtime.New(runtime.Config{StateRoot: node.StateRoot, PublicImages: env.PublicImageRoot(filepath.Join(node.CacheRoot, "environments"))})
		err = dev.RunWorker(context.Background(), dev.WorkerConfig{Node: node, API: c, Transfer: files.NewTransfer(node.Queue, "live-token", nil),
			Runner: commandRunner{run.(*runtime.Runner)}, Prober: probe.Fake(4, 8, []probe.FakeDevice{{Platform: "fake", MemoryGB: 8}}),
			Clock: contract.SystemClock{}, Version: "v7-scenario", Disk: roomyDisk})
	}
	panic(err)
}

// A shared machine's worker is killed while it installs. An ephemeral job
// leaves nothing there once a worker is back, and another job one whole
// environment.
func TestScenarioSharedHostKilledWhileInstalling(t *testing.T) {
	t.Parallel()
	for _, policy := range []string{contract.WorkerDataEphemeral, ""} {
		t.Run("worker_data="+policy, func(t *testing.T) {
			t.Parallel()
			l := newLive(t)
			l.shareWorker("fake-2")
			l.stopWorker("fake-2")
			node := l.workers["fake-2"].node
			raw, err := json.Marshal(node)
			if err != nil {
				t.Fatal(err)
			}
			config := filepath.Join(l.root, "worker.json")
			if err := os.WriteFile(config, raw, 0600); err != nil {
				t.Fatal(err)
			}
			begin := func() *exec.Cmd {
				cmd := exec.Command(os.Args[0], "worker", config)
				cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
				return cmd
			}
			worker := begin()
			gate := filepath.Join(l.root, "gate")
			j := l.submit(contract.Spec{Name: "killed", Project: "proj", WorkerData: policy, AllowedMachines: []string{"fake-2"},
				Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"fake"}}, MemoryGB: 1, HostMemoryGB: 1},
				Environment: contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
					Files: map[string][]byte{"requirements.txt": []byte("# wait for " + gate + "\npackaging==25.0\n")}},
				Run:     contract.RunSpec{Command: []string{"sh", "-ec", `cat "$MYCE_ENVIRONMENT_DIR/installed-package" > result.txt`, l.marker}},
				Outputs: map[string]string{"result.txt": "result.txt"}})
			l.eventually("the installer runs", func() bool { _, err := os.Stat(gate + ".started"); return err == nil })
			worker.Process.Kill()
			worker.Wait()
			if err := os.WriteFile(gate, nil, 0600); err != nil {
				t.Fatal(err)
			}
			begin()
			l.eventually("the job ends and its files are deleted", func() bool {
				now := l.job(j.ID)
				return now.State.Terminal() && now.WorkerDataDeletions[now.Attempt].Verified
			})
			if j = l.job(j.ID); j.State != contract.StateSucceeded || l.result(j) != "locked package\n" {
				t.Fatalf("%s after the restart: %s", j.State, j.Reason)
			}
			if left, _ := os.ReadDir(filepath.Join(node.StateRoot, "attempts")); len(left) != 0 {
				t.Fatalf("attempt files left: %v", left)
			}
			want := 1
			if policy == contract.WorkerDataEphemeral {
				want = 0
			}
			cache := filepath.Join(node.CacheRoot, "environments")
			l.eventually("only what may stay is left", func() bool {
				var installed, other int
				filepath.WalkDir(cache, func(path string, d os.DirEntry, err error) error {
					switch {
					case err != nil || d.IsDir():
					case d.Name() == "installed-package":
						installed++
					case d.Name() == "package" || want == 0 && (d.Name() == "requirements.txt" || d.Name() == "python"):
						other++
					}
					return nil
				})
				envs, _ := filepath.Glob(filepath.Join(cache, "envs-v2", "*"))
				return len(envs) == want && installed == want && other == 0
			})
		})
	}
}

func TestScenarioBrokenUVLockFailsOnce(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	j := l.submit(contract.Spec{
		Name: "broken lock", Project: "fixture", Run: contract.RunSpec{Command: []string{"/bin/sh", "-c", "exit 0"}},
		AllowedMachines: []string{"fake-1"},
		Environment: contract.Environment{LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{
			"uv.lock":        []byte("version = 1\n[[package]\n"),
			"pyproject.toml": []byte("[project]\nname = 'fixture'\nversion = '1'\n"),
		}},
	})
	l.finishes(j.ID)
	got := l.job(j.ID)
	if got.State != contract.StateFailed || got.DiagnosticCode != "job_environment_invalid" ||
		got.InfrastructureRetries != 0 || got.Attempt > 1 ||
		!strings.Contains(got.Reason, "uv.lock has invalid TOML at line 2") ||
		!strings.Contains(got.Reason, "regenerate the lock") {
		t.Fatalf("broken lock did not produce one actionable failure: %+v", got)
	}
}

// Queue the consumer before its producer gets a grant. Both workers have
// the default disk policy, so neither keeps a dedicated second file copy.
func TestAfterReusesProducerOutput(t *testing.T) {
	t.Parallel()
	digest := sha256.Sum256(make([]byte, 1<<20))
	blob := "/api/files/blobs/" + hex.EncodeToString(digest[:])
	gate := make(chan struct{})
	var downloads atomic.Int32
	var first atomic.Bool
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/workers/complete" && first.CompareAndSwap(false, true) {
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
			}
			if r.Method == "GET" && r.URL.Path == blob {
				downloads.Add(1)
			}
			next.ServeHTTP(w, r)
		})
	})
	unlock := sync.OnceFunc(func() { close(gate) })
	defer unlock()
	trigger := command("sh", "-c", "echo ready > ready", l.marker)
	trigger.AllowedMachines = []string{"fake-2"}
	trigger.Outputs = map[string]string{"ready": "ready"}
	start := l.submit(trigger)
	produce := command("sh", "-ec", "test -s ready && head -c 1048576 /dev/zero > result.txt", l.marker)
	produce.AllowedMachines = []string{"fake-2"}
	produce.After = &contract.PieceDependency{Job: start.ID, Outputs: map[string]string{"ready": "ready"}}
	produce.Outputs = map[string]string{"result.txt": "result.txt"}
	parent := l.submit(produce)
	consume := command("sh", "-ec", "wc -c < in.bin > result.txt", l.marker)
	consume.After = &contract.PieceDependency{Job: parent.ID, Outputs: map[string]string{"in.bin": "result.txt"}}
	consume.Outputs = produce.Outputs
	child := l.submit(consume)
	unlock()
	l.finishes(child.ID)
	child = l.job(child.ID)
	parent = l.job(parent.ID)
	if child.State != contract.StateSucceeded || child.Machine != "fake-2" || child.Starts != 1 || parent.Starts != 1 {
		t.Fatalf("parent %s on %s, child %s on %s: %s", parent.State, parent.Machine, child.State, child.Machine, child.Reason)
	}
	if got := downloads.Load(); got != 0 {
		t.Fatalf("downloaded the parent output %d times", got)
	}
	if strings.TrimSpace(l.result(child)) != "1048576" || l.result(parent) != strings.Repeat("\x00", 1<<20) {
		t.Fatal("incorrect published result")
	}
}
