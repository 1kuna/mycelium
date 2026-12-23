//go:build darwin || linux

package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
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
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
)

const crashToken = "crash-token"

// crashPoint is where the first worker process is killed.
type crashPoint struct {
	Write   int    // the custody write, counting from 1
	Landed  bool   // after the write took effect, else just before
	Process string // instead, while this process runs: "setup" or "main"
	Old     bool   // and the record is as the release before containers left it
}

func (p crashPoint) String() string {
	switch {
	case p.Process != "" && p.Old:
		return "during old " + p.Process
	case p.Process != "":
		return "during " + p.Process
	case p.Landed:
		return fmt.Sprintf("after write %d", p.Write)
	case p.Write > 0:
		return fmt.Sprintf("before write %d", p.Write)
	}
	return "never"
}

type crashWorker struct {
	Node  contract.NodeConfig
	Root  string
	Crash crashPoint
	XPU   bool // the job uses a card, and its setup leaves a daemon in a session of its own
}

func crashRunner(n contract.NodeConfig) *runtime.Runner {
	return runtime.New(runtime.Config{StateRoot: n.StateRoot, Slice: os.Getenv("RUNTIME_TEST_SLICE"),
		PublicImages: env.PublicImageRoot(filepath.Join(n.CacheRoot, "environments"))}).(*runtime.Runner)
}

// These machines have no isolated builder: setup runs as plain steps.
type plainBuilds struct {
	*runtime.Runner
	xpu bool
}

func (plainBuilds) IsolatesBuilds() bool { return false }

// Every step of an XPU attempt must say so: its devices don't.
func (b plainBuilds) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if s.XPU != b.xpu {
		return nil, fmt.Errorf("step %v started with XPU %v", s.Ref, s.XPU)
	}
	return b.Runner.Start(ctx, s)
}

// run is the worker process. It logs every record it writes.
func (c crashWorker) run() error {
	log, err := os.OpenFile(filepath.Join(c.Root, "records"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	die := func() { syscall.Kill(os.Getpid(), syscall.SIGKILL); select {} }
	var mu sync.Mutex
	writes := 0
	worker.OnRecordWrite(func(path string) {
		mu.Lock()
		defer mu.Unlock()
		data, err := os.ReadFile(path + ".tmp")
		if err != nil {
			panic(err)
		}
		if _, err := log.Write(append(data, '\n')); err != nil {
			panic(err)
		}
		if writes++; writes != c.Crash.Write {
			return
		}
		if !c.Crash.Landed {
			die()
		}
		go func() {
			for {
				if _, err := os.Lstat(path + ".tmp"); errors.Is(err, os.ErrNotExist) {
					die()
				}
			}
		}()
	})
	cl, err := client.New(client.Config{Queue: c.Node.Queue, Token: crashToken})
	if err != nil {
		return err
	}
	var devices []probe.FakeDevice
	if c.XPU {
		devices = []probe.FakeDevice{{Platform: "xpu", MemoryGB: 8}}
	}
	return dev.RunWorker(context.Background(), dev.WorkerConfig{Node: c.Node, API: cl, Transfer: files.NewTransfer(c.Node.Queue, crashToken, nil),
		Runner: plainBuilds{crashRunner(c.Node), c.XPU}, Prober: probe.Fake(4, 8, devices), Clock: contract.SystemClock{}, Version: "v7-crash"})
}

func (c crashWorker) start(t *testing.T) *exec.Cmd {
	t.Helper()
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestWorkerKilledAtEveryStoredStep$")
	cmd.Env = append(os.Environ(), "WORKER_CRASH_TEST="+string(data), "PATH="+filepath.Join(c.Root, "bin")+":"+os.Getenv("PATH"))
	testhost.InheritSlot(cmd)
	out, err := os.OpenFile(filepath.Join(c.Root, "log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd
}

// mark is a shell step that notes its pid and whether an earlier process of
// the same kind is still running beside it.
func mark(root, kind string) string {
	pids := filepath.Join(root, kind)
	return fmt.Sprintf("for p in $(cat '%s' 2>/dev/null); do ! kill -0 $p 2>/dev/null || echo %s >>'%s/overlap'; done; echo $$ >>'%s'; sleep 0.3\n", pids, kind, root, pids)
}

func lines(path string) []string {
	data, _ := os.ReadFile(path)
	return strings.Fields(string(data))
}

// A worker killed with SIGKILL at any stored step, or while setup or the job
// runs, leaves a record its successor can finish from: the command starts
// once, one result is accepted, and nothing of the attempt is left.
func TestWorkerKilledAtEveryStoredStep(t *testing.T) {
	if data := os.Getenv("WORKER_CRASH_TEST"); data != "" {
		var c crashWorker
		if err := json.Unmarshal([]byte(data), &c); err != nil {
			t.Fatal(err)
		}
		t.Fatal(c.run())
	}
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("RUNTIME_TEST_SLICE") == "self" {
		data, err := os.ReadFile("/proc/self/cgroup")
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("RUNTIME_TEST_SLICE", strings.TrimPrefix(strings.TrimSpace(string(data)), "0::"))
		// First use moves this process into a leaf, which its children share.
		if err := crashRunner(contract.NodeConfig{StateRoot: base}).EmptyContainer(t.Context(), contract.Container{Root: base}, false); err != nil {
			t.Fatal(err)
		}
	}
	node, err := dev.NewQueue(dev.QueueConfig{DB: filepath.Join(base, "queue", "queue.db"), Clock: contract.SystemClock{}, Retention: core.DefaultFileRetention})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(node.HandlerWith(api.Options{Token: crashToken}))
	ctx, stop := context.WithCancel(context.Background())
	ran := make(chan error, 1)
	go func() { ran <- node.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		<-ran
		srv.Close()
		node.Close()
	})
	cl, err := client.New(client.Config{Queue: srv.URL, Token: crashToken})
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"kept", "private", "xpu"} {
		private, xpu := kind != "kept", kind == "xpu"
		if xpu && goruntime.GOOS != "linux" {
			continue
		}
		// A run nobody interrupts shows how many writes there are.
		name := kind + "-whole"
		whole := crashWorker{Root: filepath.Join(base, name), Node: contract.NodeConfig{Host: name}, XPU: xpu}
		if !t.Run(name, func(t *testing.T) { whole.check(t, cl, srv.URL, private) }) {
			continue
		}
		data, _ := os.ReadFile(filepath.Join(whole.Root, "records"))
		writes := strings.Count(string(data), "\n")
		t.Logf("%s: %d custody writes", kind, writes)
		points := []crashPoint{{Process: "main"}, {Process: "main", Old: true}}
		if private {
			points = append(points, crashPoint{Process: "setup"}, crashPoint{Process: "setup", Old: true})
		}
		for n := 1; n <= writes && !xpu; n++ { // the card changes nothing about a write
			points = append(points, crashPoint{Write: n}, crashPoint{Write: n, Landed: true})
		}
		t.Run(kind, func(t *testing.T) {
			for _, p := range points {
				t.Run(p.String(), func(t *testing.T) {
					t.Parallel()
					name := kind + "-" + strings.ReplaceAll(p.String(), " ", "-")
					crashWorker{Root: filepath.Join(base, name), Node: contract.NodeConfig{Host: name}, Crash: p, XPU: xpu}.check(t, cl, srv.URL, private)
				})
			}
		})
	}
}

// forgetContainers leaves custody as a release that named no containers did.
func (c crashWorker) forgetContainers(t *testing.T) {
	t.Helper()
	paths, _ := filepath.Glob(filepath.Join(c.Node.StateRoot, "custody", "*-*.json"))
	if len(paths) != 1 {
		t.Fatalf("custody records: %v", paths)
	}
	data, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	var rec map[string]json.RawMessage
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatal(err)
	}
	delete(rec, "container")
	if data, err = json.Marshal(rec); err == nil {
		err = os.WriteFile(paths[0], data, 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func (c crashWorker) check(t *testing.T, cl *client.Client, queue string, private bool) {
	c.Node.Roles, c.Node.Queue, c.Node.Role = []string{"worker"}, queue, "node"
	c.Node.StateRoot, c.Node.CacheRoot = filepath.Join(c.Root, "state"), filepath.Join(c.Root, "cache")
	if err := os.MkdirAll(filepath.Join(c.Root, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	daemon := ""
	if c.XPU {
		daemon = fmt.Sprintf("setsid sleep 300 >/dev/null 2>&1 & echo $! >>'%s'\n", filepath.Join(c.Root, "daemon"))
	}
	uv := "#!/bin/sh\nset -eu\nif [ \"$1 $2\" = 'pip compile' ]; then exit 1; fi\nif [ \"$1\" = pip ]; then\n" + daemon + mark(c.Root, "setup") +
		"else\nmkdir -p venv/bin venv/lib/python3.12/site-packages; touch venv/bin/python\nfi\n"
	if err := os.WriteFile(filepath.Join(c.Root, "bin", "uv"), []byte(uv), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := c.start(t)
	exited := make(chan struct{})
	go func() { cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		cmd.Process.Kill()
		<-exited
		if t.Failed() {
			log, _ := os.ReadFile(filepath.Join(c.Root, "log"))
			records, _ := os.ReadFile(filepath.Join(c.Root, "records"))
			t.Logf("worker log:\n%s\nrecords:\n%s", log, records)
		}
	})
	var job contract.Job
	var err error
	until := func(what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); !cond(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("never: %s; job %s attempt %d %q, last error %v", what, job.State, job.Attempt, job.Reason, err)
			}
		}
	}
	s := contract.Spec{Name: "crash", Project: "proj", AllowedMachines: []string{c.Node.Host},
		Needs:   contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: 1},
		Run:     contract.RunSpec{Command: []string{"sh", "-ec", mark(c.Root, "main") + "echo done >result.txt"}},
		Outputs: map[string]string{"result.txt": "result.txt"}}
	if private {
		s.WorkerData = contract.WorkerDataEphemeral
		s.Environment = contract.Environment{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
			Files: map[string][]byte{"requirements.txt": []byte("packaging==25.0\n")}}
	}
	if c.XPU {
		s.Needs.Platform.Required = []string{"xpu"}
	}
	until("the queue takes the job", func() bool { job, err = cl.Submit(t.Context(), s, ""); return err == nil })
	if c.Crash != (crashPoint{}) {
		if c.Crash.Process != "" {
			until("the "+c.Crash.Process+" process runs", func() bool { return len(lines(filepath.Join(c.Root, c.Crash.Process))) > 0 })
			cmd.Process.Kill()
		}
		select {
		case <-exited:
		case <-time.After(60 * time.Second):
			t.Fatal("the worker was never killed")
		}
		if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || ws.Signal() != syscall.SIGKILL {
			t.Fatalf("the worker ended by itself: %v", cmd.ProcessState)
		}
		if c.Crash.Old {
			c.forgetContainers(t)
		}
		next := c
		next.Crash = crashPoint{}
		cmd, exited = next.start(t), make(chan struct{})
		go func(cmd *exec.Cmd, exited chan struct{}) { cmd.Wait(); close(exited) }(cmd, exited)
	}
	until("the job ends", func() bool {
		if j, err := cl.Job(t.Context(), job.ID, ""); err == nil {
			job = j
		}
		return job.State.Terminal()
	})
	if job.State != contract.StateSucceeded {
		t.Fatalf("job ended %s: %+v", job.State, job.ExecutionCause)
	}
	if n := len(lines(filepath.Join(c.Root, "main"))); n != 1 {
		t.Fatalf("the command started %d times over %d attempts", n, job.Attempt)
	}
	until("custody is settled", func() bool {
		records, _ := filepath.Glob(filepath.Join(c.Node.StateRoot, "custody", "*-*.json"))
		// The queue calls an ordinary attempt it settled under the killed
		// session stale, so its folder can wait for the reclaim pass.
		name := job.ID + "-" + strconv.Itoa(job.Attempt)
		_, folder := os.Lstat(filepath.Join(c.Node.StateRoot, "attempts", name))
		_, receipt := os.Lstat(filepath.Join(c.Node.StateRoot, "preserved", name+".json"))
		return len(records) == 0 && (errors.Is(folder, os.ErrNotExist) || !private && receipt == nil)
	})
	if over := lines(filepath.Join(c.Root, "overlap")); len(over) != 0 {
		t.Fatalf("two of the same process ran at once: %v", over)
	}
	data, readErr := os.ReadFile(filepath.Join(c.Root, "records"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	var seen []string
	for line := range strings.Lines(string(data)) {
		var rec struct {
			Container contract.Container `json:"container"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		if rec.Container.ID == "" || slices.Contains(seen, rec.Container.ID) {
			continue
		}
		seen = append(seen, rec.Container.ID)
		look, cancel := context.WithCancel(t.Context())
		cancel() // look without ending anything
		var err error
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if err = crashRunner(c.Node).EmptyContainer(look, rec.Container, false); err == nil {
				break
			}
		}
		if err != nil {
			t.Errorf("container of %v is not empty: %v", rec.Container.Ref, err)
		}
	}
	if len(seen) == 0 {
		t.Fatal("no record named a container")
	}
	for _, kind := range []string{"setup", "daemon", "main"} {
		for _, p := range lines(filepath.Join(c.Root, kind)) {
			if pid, _ := strconv.Atoi(p); syscall.Kill(pid, 0) == nil {
				t.Errorf("%s process %d is still running", kind, pid)
			}
		}
	}
}
