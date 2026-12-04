package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// The test binary is a real CPU HTTP helper, main command, and grandchild. No
// fake runner or fake HTTP readiness replaces the OS process lifecycle.
func TestNativeCPUHelper(t *testing.T) {
	mode := os.Getenv("NATIVE_TEST_MODE")
	if mode == "" {
		return
	}
	record := func(name string, v any) {
		data, _ := json.Marshal(v)
		file := filepath.Join(os.Getenv("NATIVE_TEST_DIR"), name)
		if err := os.WriteFile(file+".partial", data, 0600); err != nil {
			os.Exit(91)
		}
		if err := os.Rename(file+".partial", file); err != nil {
			os.Exit(91)
		}
	}
	if mode == "child" {
		record("child.pid", os.Getpid())
		for {
			time.Sleep(time.Hour)
		}
	}
	env := map[string]string{}
	for _, entry := range os.Environ() {
		k, v, _ := strings.Cut(entry, "=")
		env[k] = v
	}
	record(mode+".json", struct {
		PID int
		Env map[string]string
	}{os.Getpid(), env})
	fmt.Println("native-helper-output")
	if mode == "main" {
		response, err := http.Get(os.Getenv("MYCE_SIDECAR_HELPER_URL") + "/ready")
		if err != nil || response.StatusCode != 200 {
			os.Exit(92)
		}
		response.Body.Close()
		record("main-ready", true)
		if os.Getenv("NATIVE_TEST_BLOCK") == "1" {
			for {
				if _, err := os.Stat(filepath.Join(os.Getenv("NATIVE_TEST_DIR"), "finish")); err == nil {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
		return
	}
	exe, _ := os.Executable()
	child := exec.Command(exe, nativeCPUHelperArgs(os.Getenv("NATIVE_TEST_DIR"))...)
	child.Env = append(os.Environ(), "NATIVE_TEST_MODE=child")
	if err := child.Start(); err != nil {
		os.Exit(93)
	}
	go func() { _ = child.Wait() }()
	listener, err := net.Listen("tcp4", "127.0.0.1:"+os.Getenv("MYCE_SIDECAR_PORT"))
	if err != nil {
		os.Exit(94)
	}
	http.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		_, allowErr := os.Stat(filepath.Join(os.Getenv("NATIVE_TEST_DIR"), "allow-ready"))
		if os.Getenv("NATIVE_TEST_UNREADY") == "1" || os.Getenv("NATIVE_TEST_UNREADY") == "file" && allowErr != nil {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(200)
		}
	})
	if os.Getenv("NATIVE_TEST_SELF_TERM") == "1" {
		go func() {
			for {
				if _, err := os.Stat(filepath.Join(os.Getenv("NATIVE_TEST_DIR"), "self-term")); err == nil {
					_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
	if err = http.Serve(listener, nil); err != nil {
		os.Exit(95)
	}
}

func nativeCPUHelperArgs(work string) []string {
	return []string{"-test.run=^TestNativeCPUHelper$", "--", "native-test-work=" + work}
}

type nativeTestRun struct {
	p        *process
	w        Worker
	s        *workerStore
	q        *Queue
	j        *Job
	dir      string
	calls    *atomic.Int32
	finished bool
}

func nativeSpec(t *testing.T) Spec {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	s := spec("experiment")
	s.Isolation = "sandboxed"
	s.Resumable = false
	s.Needs.HostMemoryGB = 2
	s.Run.Command = append([]string{exe}, nativeCPUHelperArgs("{work}")...)
	s.Run.Env = map[string]string{"NATIVE_TEST_MODE": "main", "NATIVE_TEST_DIR": "{work}", "NATIVE_TEST_BLOCK": "1", "GORACE": "atexit_sleep_ms=0"}
	zero := 0
	s.Run.Sidecars = []NativeSidecar{{Name: "helper", Command: s.Run.Command, MemoryGB: 1, Port: &zero, Readiness: &NativeReadiness{Path: "/ready", Timeout: "5s"}, Env: map[string]string{"NATIVE_TEST_MODE": "side", "NATIVE_TEST_DIR": s.Run.Env["NATIVE_TEST_DIR"], "GORACE": "atexit_sleep_ms=0"}}}
	return s
}
func nativeStart(t *testing.T, spec Spec, platform string, catalogs ...EnvironmentCatalog) *nativeTestRun {
	t.Helper()
	// Synthetic lifecycle tests own their helper. The listener check uses the
	// host's real socket table in TestNativeGroupForeignReadinessListener.
	return nativeStartWithListener(t, spec, platform, func(string, int) error { return nil }, catalogs...)
}

func nativeStartWithListener(t *testing.T, spec Spec, platform string, probe func(string, int) error, catalogs ...EnvironmentCatalog) *nativeTestRun {
	t.Helper()
	q, _ := fixture(t)
	for _, catalog := range catalogs {
		if err := q.ConfigureEnvironments(catalog); err != nil {
			t.Fatal(err)
		}
	}
	j := submit(t, q, spec)
	m := machine("native", platform, "native-host")
	m.Device = "1"
	// This fixture exercises launch/binding, rather than cold-build placement.
	for _, recipe := range j.EnvironmentRecipes {
		m.Environments = append(m.Environments, recipe.Key)
	}
	m.Capabilities = append(m.Capabilities, "logs_none")
	m.HostMemoryMeasured = true
	m.FreeHostMemoryGB = 64
	m.HostAvailableMemoryGB = 64
	reply := check(t, q, m, nil)
	if reply.Job == nil {
		t.Fatal("no assignment", reply)
	}
	calls := &atomic.Int32{}
	handler := API{Queue: q, Token: "fleet-private-test-token"}.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/workers/launch" {
			calls.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	w := Worker{environmentCache: &EnvironmentCache{Root: t.TempDir(), Limit: 512 << 20, Clock: RealClock{}}, Clock: RealClock{}, StateDir: t.TempDir(), Machine: m, Client: Client{URL: server.URL, Token: "fleet-private-test-token"}, HostMemorySource: func(context.Context) (float64, error) { return 64, nil }}
	w.MemorySource = func(context.Context) (float64, error) { return m.FreeMemoryGB, nil }
	w.nativeListenerProbe = probe
	if platform == "cuda" || platform == "xpu" {
		w.nativeGPUDeviceProbe = syntheticNativeGPUDeviceProbe(MachineDevice{ID: "1", Platform: platform, Selector: "1"})
	}
	store, err := w.openStore()
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	store.state.Session = m.Session
	received := w.Clock.Now()
	reply.Job.LaunchTimings = &LaunchTimings{AssignmentReceivedAt: received, ObservedAt: received, CurrentPhase: launchDispatch}
	store.state.Job = reply.Job
	var p *process
	// Reuse the pending input copy before exercising the native lifecycle.
	await(t, func() bool {
		p, err = w.start(store, *reply.Job)
		return !errors.Is(err, errWorkerCheckpoint) || !strings.Contains(err.Error(), "input copy pending")
	})
	if err != nil {
		store.close()
		server.Close()
		t.Fatal(err)
	}
	run := &nativeTestRun{p: p, w: w, s: store, q: q, j: j, dir: p.job.Spec.Run.Workdir, calls: calls}
	t.Cleanup(func() {
		if !run.finished {
			p.applyMove(w.Clock.Now(), workerMove{kill: true})
			select {
			case <-p.done:
			case <-time.After(testWaitTimeout):
				t.Error("native cleanup timed out")
			}
		}
		store.close()
		server.Close()
		nativeNoSurvivors(t, run)
	})
	return run
}
func nativeNoSurvivors(t *testing.T, run *nativeTestRun) {
	t.Helper()
	members, err := workerGroupMembers(run.p.cmd.Process.Pid)
	if err != nil || len(members) > 0 {
		t.Errorf("surviving group: %v %v", members, err)
	}
	// The helper's self-reported PID may be namespace-local. Independently
	// scan host processes for the attempt-specific argument, including a
	// grandchild that might have escaped the original process group.
	out, err := exec.Command("ps", "-ww", "-eo", "pid=,stat=,args=").Output()
	if err != nil {
		t.Fatal(err)
	}
	tag := "native-test-work=" + run.dir
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		if len(f) >= 4 && !strings.HasPrefix(f[1], "Z") && strings.HasSuffix(line, " "+tag) {
			t.Errorf("surviving helper PID %s", f[0])
		}
	}
}

func nativeFinish(t *testing.T, r *nativeTestRun) Result {
	t.Helper()
	select {
	case f := <-r.p.done:
		r.finished = true
		if f.err != nil {
			t.Fatal(f.err)
		}
		if f.result.ReleasePending {
			t.Fatal("cleanup unconfirmed", f.result)
		}
		if !f.result.Success {
			if data, err := os.ReadFile(filepath.Join(r.s.dir, r.s.state.Log)); err == nil {
				t.Logf("native output: %s", data)
			}
		}
		return f.result
	case <-time.After(testWaitTimeout):
		t.Fatal("native group did not finish")
		return Result{}
	}
}
