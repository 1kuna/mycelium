package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"mycelium/v7/contract"
)

// fakeMPS stands in for NVIDIA's control program: two processes for the daemon
// and its server. What the file MODE holds decides how it fares.
const fakeMPS = `#!/bin/sh
cd "$CUDA_MPS_PIPE_DIRECTORY"
mode=$(cat "MODE" 2>/dev/null)
if [ "$1" = -d ]; then
	if [ "$mode" = broken ]; then echo version mismatch; exit 1; fi
	for i in 1 2; do sleep 61 </dev/null >/dev/null 2>&1 & done
	exit
fi
read command
case $command in
start_server*) if [ "$mode" = full ]; then echo "Failed to start : out of memory" >server.log; else echo "Any text" >server.log; fi ;;
get_server_list)
	if [ "$mode" != late ]; then echo 61
	elif [ -e listed ]; then echo "Failed to start : out of memory" >server.log
	else touch listed; echo 61; fi ;;
"get_server_status 61") if [ -n "$mode" ]; then echo INITIALIZING; else echo ACTIVE; fi ;;
esac
`

// gpuServerRunner keeps servers of fakeMPS and returns the function that sets
// their mode.
func gpuServerRunner(t *testing.T) (*Runner, func(mode string)) {
	t.Helper()
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice: run under systemd-run --user --scope -p Delegate=yes with RUNTIME_TEST_SLICE=self")
	}
	bin, mode := t.TempDir(), filepath.Join(t.TempDir(), "mode")
	if err := os.WriteFile(filepath.Join(bin, gpuServerCommand), []byte(strings.ReplaceAll(fakeMPS, "MODE", mode)), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	r := New(Config{Slice: slice, StateRoot: t.TempDir()}).(*Runner)
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() { defer close(ended); r.KeepGPUServer(ctx, func() {}) }()
	t.Cleanup(func() {
		cancel()
		<-ended
		if left, _ := filepath.Glob(filepath.Join(r.host.(linuxHost).slice, gpuServerGroup+"*")); len(left) != 0 {
			t.Errorf("servers left behind: %q", left)
		}
	})
	waitGPUServer(t, r, true)
	return r, func(to string) {
		if err := os.WriteFile(mode, []byte(to), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func waitGPUServer(t *testing.T, r *Runner, want bool) {
	t.Helper()
	if !r.gpu.await(t.Context(), func() bool { return r.gpu.kept && !r.gpu.trying && (r.gpu.spare != nil) == want }) {
		t.Fatal("no server came up")
	}
}

func gpuJob(t *testing.T, script string) contract.ProcessSpec {
	s := spec(t, script)
	s.GPUServer = true
	return s
}

func TestEachGPUJobHasItsOwnServer(t *testing.T) {
	r, mode := gpuServerRunner(t)
	ready := func(want bool) { t.Helper(); waitGPUServer(t, r, want) }
	launch := func(script string) contract.ProcessSpec { return gpuJob(t, script) }
	a, b := start(t, r, launch("sleep 60")).(*process), start(t, r, launch("sleep 60")).(*process)
	if a.plan.GPUServer == "" || a.plan.GPUServer == b.plan.GPUServer {
		t.Fatalf("servers %q and %q, want one each", a.plan.GPUServer, b.plan.GPUServer)
	}
	holdsServer := func(p *process) {
		t.Helper()
		pids, err := p.g.members()
		n := 0
		for _, pid := range pids {
			if cmd, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid)); string(cmd) == "sleep\x0061\x00" {
				n++
			}
		}
		if err != nil || n != 2 {
			t.Fatalf("%d of the server's 2 processes are in the job's tree, %v", n, err)
		}
	}
	holdsServer(a)
	ready(true)

	// A launch refused before the job runs leaves the server for the next one.
	refused := errors.New("refused")
	s := launch("true")
	s.Record = func(contract.Custody) error { return refused }
	if _, err := r.Start(t.Context(), s); !errors.Is(err, refused) {
		t.Fatalf("start: %v", err)
	}
	ready(true)

	// The server ends with its job, and the other job keeps its own.
	if err := a.Kill(); err != nil {
		t.Fatal(err)
	}
	waitExitOf(t, a)
	if _, err := os.Stat(a.plan.GPUServer); !os.IsNotExist(err) {
		t.Fatalf("the ended job's server left its folder: %v", err)
	}
	holdsServer(b)

	// A server that dies takes its job with it as the machine's fault, whether
	// the job hangs, fails first, or belongs to a worker that adopted it. A job
	// that is done without it is unharmed.
	killServer := func(p *process) {
		t.Helper()
		pids, _ := p.g.members()
		for _, pid := range pids {
			if cmd, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid)); string(cmd) == "sleep\x0061\x00" {
				syscall.Kill(pid, syscall.SIGKILL)
				return
			}
		}
		t.Fatal("no server to kill")
	}
	for name, tc := range map[string]struct {
		script string
		adopt  bool
		lost   bool
	}{
		"hangs":           {"sleep 60", false, true},
		"hangs, adopted":  {"sleep 60", true, true},
		"fails first":     {"sleep 0.3; exit 3", false, true},
		"succeeds anyway": {"sleep 0.3", false, false},
	} {
		p := start(t, r, launch(tc.script)).(*process)
		if tc.adopt {
			// The worker that started it is gone by then. Here it lives on, so
			// only the plan the next one reads leads to the server.
			moved := t.TempDir()
			plan, err := os.ReadFile(planPath(p.plan.Dirs.Root))
			if err = errors.Join(err, os.Rename(filepath.Join(p.plan.GPUServer, gpuServerProcesses), filepath.Join(moved, gpuServerProcesses)),
				os.WriteFile(planPath(p.plan.Dirs.Root), []byte(strings.ReplaceAll(string(plan), p.plan.GPUServer, moved)), 0o600)); err != nil {
				t.Fatal(err)
			}
			q, err := New(Config{Slice: testSlice()}).(*Runner).Adopt(t.Context(), p.Custody(), nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			p = q.(*process)
		}
		killServer(p)
		if exit := waitExitOf(t, p); (exit.Cause != nil && exit.Cause.Code == contract.CauseGPUServerLost && exit.Cause.Class == "host") != tc.lost || !tc.lost && exit.Code != 0 {
			t.Errorf("%s: %+v, cause %+v", name, exit, exit.Cause)
		}
	}
	ready(true)

	// With no block of RAM left the last server still serves a job. The next
	// job is handed back until one starts again, also when the server says why
	// only as it ends.
	for _, full := range []string{"full", "late"} {
		mode(full)
		start(t, r, launch("sleep 60"))
		ready(false)
		if _, err := r.Start(t.Context(), launch("true")); !errors.Is(err, contract.ErrNoGPUServer) || r.GPUServerMissing().IsZero() {
			t.Fatalf("%s: start without a server: %v", full, err)
		}
		mode("")
		ready(true)
	}
	if exit := waitExitOf(t, start(t, r, launch(`[ -e "$CUDA_MPS_PIPE_DIRECTORY/server.log" ]`))); exit.Code != 0 {
		t.Fatalf("the job was not pointed at its server: %+v", exit)
	}
}

// MPS that fails for any reason but a missing block of RAM holds nothing: jobs
// start without a server until it works again.
func TestBrokenGPUServerHoldsNoJob(t *testing.T) {
	r, mode := gpuServerRunner(t)
	mode("broken")
	start(t, r, gpuJob(t, "sleep 60")) // takes the last one
	waitGPUServer(t, r, false)
	p := start(t, r, gpuJob(t, `[ -z "$CUDA_MPS_PIPE_DIRECTORY" ]`)).(*process)
	if exit := waitExitOf(t, p); exit.Code != 0 || !r.GPUServerMissing().IsZero() {
		t.Fatalf("without a server: %+v, missing since %v", exit, r.GPUServerMissing())
	}
	if err := r.gpu.failed; err == nil || !strings.Contains(err.Error(), "version mismatch") {
		t.Fatalf("reported as %v", err)
	}
	mode("")
	waitGPUServer(t, r, true)
	if p := start(t, r, gpuJob(t, "true")).(*process); p.plan.GPUServer == "" {
		t.Fatal("no server once MPS works again")
	}
}

// A machine that loses power takes a job's supervisor and server at once. The
// next worker can't tell which went first, so it blames neither.
func TestGPUServerGoneWithItsMachine(t *testing.T) {
	r, _ := gpuServerRunner(t)
	p := start(t, r, gpuJob(t, "sleep 60")).(*process)
	files := map[string][]byte{}
	for _, f := range []string{filepath.Join(p.plan.GPUServer, gpuServerProcesses), exitPath(p.plan.Dirs.Root)} {
		files[f], _ = os.ReadFile(f)
	}
	if err := p.g.kill(); err != nil {
		t.Fatal(err)
	}
	waitExitOf(t, p)
	os.Mkdir(p.plan.GPUServer, 0o700) // the worker above cleared it; one that died would not have
	for f, data := range files {
		if err := os.WriteFile(f, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	q, err := New(Config{Slice: testSlice()}).(*Runner).Adopt(t.Context(), p.Custody(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, q); exit.Cause == nil || exit.Cause.Code != contract.CauseExitUnknown {
		t.Fatalf("cause %+v", exit.Cause)
	}
}

// Servers a killed worker kept ready are ended by the next one.
func TestLeftGPUServersEnd(t *testing.T) {
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice")
	}
	r := New(Config{Slice: slice}).(*Runner)
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	slice = r.host.(linuxHost).slice
	root := t.TempDir()
	dir := filepath.Join(root, "left")
	group := filepath.Join(slice, gpuServerGroup+"left")
	for _, d := range []string{dir, filepath.Join(root, "in-use"), group} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	endLeftGPUServers(slice, root)
	for path, want := range map[string]bool{dir: false, group: false, filepath.Join(root, "in-use"): true} {
		if _, err := os.Stat(path); (err == nil) != want {
			t.Errorf("%s there: %t, want %t", filepath.Base(path), err == nil, want)
		}
	}
}
