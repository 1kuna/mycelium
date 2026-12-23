package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// fakeMPS stands in for NVIDIA's control program: two processes for the daemon
// and its server, which finds no block of RAM while the file FULL exists.
const fakeMPS = `#!/bin/sh
cd "$CUDA_MPS_PIPE_DIRECTORY"
if [ "$1" = -d ]; then
	for i in 1 2; do sleep 61 </dev/null >/dev/null 2>&1 & done
	exit
fi
read command
case $command in
start_server*) if [ -e "FULL" ]; then echo "Failed to start : out of memory" >server.log; else echo $$ >server; fi ;;
get_server_list) if [ -e server ]; then cat server; fi ;;
esac
`

func TestEachGPUJobHasItsOwnServer(t *testing.T) {
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice: run under systemd-run --user --scope -p Delegate=yes with RUNTIME_TEST_SLICE=self")
	}
	bin, full := t.TempDir(), filepath.Join(t.TempDir(), "full")
	if err := os.WriteFile(filepath.Join(bin, gpuServerCommand), []byte(strings.ReplaceAll(fakeMPS, "FULL", full)), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	r := New(Config{Slice: slice, StateRoot: t.TempDir()}).(*Runner)
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan struct{})
	go func() { defer close(ended); r.KeepGPUServer(ctx, func() {}) }()
	defer func() {
		cancel()
		<-ended
		if left, _ := filepath.Glob(filepath.Join(r.host.(linuxHost).slice, gpuServerGroup+"*")); len(left) != 0 {
			t.Errorf("servers left behind: %q", left)
		}
	}()
	ready := func(want bool) {
		t.Helper()
		if !r.gpu.await(t.Context(), func() bool { return r.gpu.kept && !r.gpu.trying && (r.gpu.spare != nil) == want }) {
			t.Fatal("no server came up")
		}
	}
	launch := func(script string) contract.ProcessSpec {
		s := spec(t, script)
		s.GPUServer = true
		return s
	}
	ready(true)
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

	// With no block of RAM left the last server still serves a job. The next
	// job is handed back until one starts again.
	if err := os.WriteFile(full, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	start(t, r, launch("sleep 60"))
	ready(false)
	if _, err := r.Start(t.Context(), launch("true")); !errors.Is(err, contract.ErrNoGPUServer) || !r.GPUServerMissing() {
		t.Fatalf("start without a server: %v", err)
	}
	if err := os.Remove(full); err != nil {
		t.Fatal(err)
	}
	ready(true)
	if exit := waitExitOf(t, start(t, r, launch(`[ -e "$CUDA_MPS_PIPE_DIRECTORY/server" ]`))); exit.Code != 0 {
		t.Fatalf("the job was not pointed at its server: %+v", exit)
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
