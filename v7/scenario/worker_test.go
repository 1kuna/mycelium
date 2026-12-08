package scenario

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/dev"
	"mycelium/v7/files"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
)

// The test binary is also the runtime's attempt supervisor and launcher.
func TestMain(m *testing.M) {
	runtime.RunChild()
	os.Exit(m.Run())
}

// The worker journeys run real commands on two machines of a dev-style
// fleet: the real queue and API, the real worker, runner and file cache,
// with fake inventory whose owner and sleep signals the test drives. The
// job is the Python checkpoint helper's own save loop.

// helperJob counts to total, one step every 0.2 s, saving a generation
// after each step through the real helper; on SIGTERM it saves and exits.
const helperJob = `
import importlib.util, json, os, signal, sys, time
spec = importlib.util.spec_from_file_location("checkpoint", sys.argv[1])
cp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cp)
stop = []
signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
c = cp.Checkpoint()
folder = c.load_files()
step = json.loads((folder / "state.json").read_text())["step"] if folder else 0
open(os.environ["PIDFILE"], "w").write(str(os.getpid()))
total = int(sys.argv[2])
while step < total:
    time.sleep(0.2)
    step += 1
    with c.save_files(expected_bytes=64) as f:
        (f / "state.json").write_text(json.dumps({"step": step}))
    if stop:
        sys.exit(143)
open("result.txt", "w").write(str(step))
`

type live struct {
	t       *testing.T
	ctx     context.Context
	root    string
	node    *dev.QueueNode
	srv     *httptest.Server
	c       *client.Client
	workers map[string]*liveWorker
	marker  string
}

type liveWorker struct {
	node   contract.NodeConfig
	prober *probe.FakeProber
	stop   context.CancelFunc
	done   chan error
}

func newLive(t *testing.T) *live {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	var b [6]byte
	rand.Read(b[:])
	l := &live{t: t, ctx: t.Context(), root: t.TempDir(), workers: map[string]*liveWorker{}, marker: "myce-scenario-" + hex.EncodeToString(b[:])}
	n, err := dev.NewQueue(dev.QueueConfig{DB: filepath.Join(l.root, "queue", "queue.db"), Clock: contract.SystemClock{}, Retention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	l.node = n
	l.srv = httptest.NewServer(n.HandlerWith(api.Options{Token: "live-token"}))
	if l.c, err = client.New(client.Config{Queue: l.srv.URL, Token: "live-token"}); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	ran := make(chan error, 1)
	go func() { ran <- n.Run(ctx) }()
	t.Cleanup(func() {
		for name := range l.workers {
			l.stopWorker(name)
		}
		stop()
		<-ran
		l.srv.Close()
		n.Close()
		// No process of any attempt outlives its fleet.
		if out, _ := exec.Command("pgrep", "-f", l.marker).Output(); len(strings.TrimSpace(string(out))) > 0 {
			t.Errorf("attempt processes left behind: %s", out)
		}
	})
	l.startWorker("fake-1")
	l.startWorker("fake-2")
	return l
}

func (l *live) startWorker(name string) {
	l.t.Helper()
	w := l.workers[name]
	if w == nil {
		root := filepath.Join(l.root, "workers", name)
		w = &liveWorker{node: contract.NodeConfig{Host: name, Roles: []string{"worker"}, Queue: l.srv.URL, Role: "node",
			StateRoot: filepath.Join(root, "state"), CacheRoot: filepath.Join(root, "cache")},
			prober: probe.Fake(4, 8, []probe.FakeDevice{{Platform: "fake", MemoryGB: 8}}).(*probe.FakeProber)}
		l.workers[name] = w
	}
	ctx, stop := context.WithCancel(context.Background())
	w.stop, w.done = stop, make(chan error, 1)
	go func() {
		w.done <- dev.RunWorker(ctx, dev.WorkerConfig{Node: w.node, API: l.c, Transfer: files.NewTransfer(l.srv.URL, "live-token", nil),
			Prober: w.prober, Clock: contract.SystemClock{}, Version: "v7-scenario"})
	}()
}

// stopWorker ends the worker process; its attempts keep running (MY-55).
func (l *live) stopWorker(name string) {
	if w := l.workers[name]; w != nil && w.stop != nil {
		w.stop()
		<-w.done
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
func (l *live) eventually(what string, limit time.Duration, cond func() bool) {
	l.t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			l.t.Fatalf("never within %s: %s", limit, what)
		}
		time.Sleep(50 * time.Millisecond)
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

// TestScenarioWorker runs the planned stop, owner return, sleep, refused
// launch and restart journeys on real processes.
func TestScenarioWorker(t *testing.T) {
	t.Run("a planned stop moves a saving job, which resumes from its last save", func(t *testing.T) {
		l := newLive(t)
		s, _ := l.counter("moved", 30)
		j := l.submit(s)
		l.eventually("a save is accepted", 20*time.Second, l.saved(j.ID, 3))
		from := l.job(j.ID).Machine
		var st contract.HostState
		if err := l.c.Call(l.ctx, http.MethodPost, "/api/hosts/"+from+"/maintenance", contract.HostOff{Machine: from, Off: true, Stop: true, Reason: "service"}, &st); err != nil {
			t.Fatal(err)
		}
		l.eventually("it moves to the other machine", 30*time.Second, func() bool { m := l.job(j.ID).Machine; return m != "" && m != from })
		l.eventually("it finishes", 30*time.Second, func() bool { return l.job(j.ID).State.Terminal() })
		done := l.job(j.ID)
		if done.State != contract.StateSucceeded || done.InfrastructureRetries != 0 || done.Attempt < 2 || l.result(done) != "30" {
			t.Fatalf("after the move: %s attempt %d retries %d", done.State, done.Attempt, done.InfrastructureRetries)
		}
	})
	t.Run("the owner's return freezes the job at once; their leaving thaws it", func(t *testing.T) {
		l := newLive(t)
		s, pidfile := l.counter("frozen", 200)
		j := l.submit(s)
		l.eventually("it runs", 20*time.Second, func() bool { _, err := os.Stat(pidfile); return err == nil })
		pid, _ := os.ReadFile(pidfile)
		w := l.workers[l.job(j.ID).Machine]
		here := contract.OwnerPresence{Personal: true, OwnerHere: true}
		w.prober.Emit(contract.SignalOwnerReturned, here)
		start := time.Now()
		l.eventually("frozen", 5*time.Second, func() bool { return strings.HasPrefix(processState(string(pid)), "T") })
		if took := time.Since(start); took > 2*time.Second {
			t.Errorf("the owner waited %s for the CPU", took)
		}
		w.prober.Emit(contract.SignalOwnerAway, contract.OwnerPresence{Personal: true})
		l.eventually("thawed", 5*time.Second, func() bool { st := processState(string(pid)); return st != "" && !strings.HasPrefix(st, "T") })
		l.c.Cancel(l.ctx, j.ID)
		l.eventually("released", 20*time.Second, func() bool { c, _ := l.c.Cancel(l.ctx, j.ID); return c.Release != nil && *c.Release == "confirmed" })
	})
	t.Run("a sleep notice resumes the job on the other machine from its last save", func(t *testing.T) {
		l := newLive(t)
		s, _ := l.counter("sleepy", 30)
		j := l.submit(s)
		l.eventually("a save is accepted", 20*time.Second, l.saved(j.ID, 3))
		from := l.job(j.ID).Machine
		l.workers[from].prober.Emit(contract.SignalSleepSoon, contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true})
		l.eventually("it moves", 30*time.Second, func() bool { m := l.job(j.ID).Machine; return m != "" && m != from })
		l.eventually("it finishes", 30*time.Second, func() bool { return l.job(j.ID).State.Terminal() })
		l.workers[from].prober.Emit(contract.SignalWoke, contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true})
		if done := l.job(j.ID); done.State != contract.StateSucceeded || done.InfrastructureRetries != 0 || done.Losses != 0 || l.result(done) != "30" {
			t.Fatalf("after sleep: %s retries %d losses %d", done.State, done.InfrastructureRetries, done.Losses)
		}
	})
	t.Run("a launch only its submitter can fix pauses for them", func(t *testing.T) {
		l := newLive(t)
		s, _ := l.counter("bad-workdir", 3)
		s.Run.Workdir = "../outside"
		j := l.submit(s)
		l.eventually("it waits for its owner", 20*time.Second, func() bool {
			h := l.job(j.ID).Hold
			return h != nil && h.Kind == contract.ReasonNeedsYou
		})
	})
	t.Run("a restarted worker keeps custody of its running job", func(t *testing.T) {
		l := newLive(t)
		s, _ := l.counter("kept", 25)
		j := l.submit(s)
		l.eventually("a save is accepted", 20*time.Second, l.saved(j.ID, 2))
		on := l.job(j.ID).Machine
		l.stopWorker(on)
		l.startWorker(on)
		l.eventually("it finishes", 40*time.Second, func() bool { return l.job(j.ID).State.Terminal() })
		if done := l.job(j.ID); done.State != contract.StateSucceeded || done.Attempt != 1 || done.Machine != on || l.result(done) != "25" {
			t.Fatalf("after the restart: %s attempt %d on %s", done.State, done.Attempt, done.Machine)
		}
	})
}
