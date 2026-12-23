//go:build darwin || linux

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// inContainer makes s one step of an attempt that owns s's folder.
func inContainer(t *testing.T, s contract.ProcessSpec) contract.ProcessSpec {
	t.Helper()
	attempt := s.Ref
	s.Ref = contract.AttemptRef{Job: "env-step"}
	s.Container = contract.Container{Ref: attempt, ID: "0123456789abcdef0123456789abcdef", Root: s.Dirs.Root}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := New(Config{Slice: testSlice()}).EmptyContainer(ctx, s.Container, true); err != nil {
			t.Errorf("container left behind: %v", err)
		}
	})
	return s
}

// Two processes, one of which ignores every polite signal.
const stubbornTree = `trap "" HUP TERM INT; echo $$ >> pids; (trap "" HUP TERM INT; exec /bin/sh -c 'echo $$ >> pids; sleep 300') & wait`

func treeStarted(t *testing.T, s contract.ProcessSpec) []int {
	t.Helper()
	return setupStarted(t, s, 2)
}

func setupStarted(t *testing.T, s contract.ProcessSpec, n int) []int {
	t.Helper()
	pids := filepath.Join(s.Dirs.Work, "pids")
	waitFor(t, "the step's processes", func() bool { return len(readPids(t, pids)) == n })
	return readPids(t, pids)
}

// startInWorker starts s in a worker process of its own. One that ends with
// its worker keeps that process until the test kills it.
func startInWorker(t *testing.T, s contract.ProcessSpec) (*exec.Cmd, contract.Custody) {
	t.Helper()
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	worker := exec.Command(os.Args[0])
	worker.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data))
	worker.Stderr = os.Stderr
	out, err := worker.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	var custody contract.Custody
	if err := json.NewDecoder(out).Decode(&custody); err != nil {
		t.Fatal(err)
	}
	return worker, custody
}

// A worker killed during setup leaves a container its successor can empty
// from the name alone: no journal of the step, and no process left.
func TestContainerEmptiesAfterWorkerKill(t *testing.T) {
	s := inContainer(t, spec(t, stubbornTree))
	s.WithWorker = true
	worker, _ := startInWorker(t, s)
	pids := treeStarted(t, s)
	if err := worker.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = worker.Wait()
	successor := New(Config{Slice: testSlice()})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for range 2 { // a crash after emptying repeats it
		if err := successor.EmptyContainer(ctx, s.Container, true); err != nil {
			t.Fatal(err)
		}
	}
	// macOS counts a killed process as gone once it is exiting.
	waitFor(t, "the step's processes to exit", func() bool { return !slices.ContainsFunc(pids, alive) })
}

// Losing the supervisor alone must not hide what it started.
func TestContainerFindsATreeWithoutItsSupervisor(t *testing.T) {
	if testSlice() == "" && runtime.GOOS == "linux" {
		t.Skip("without a cgroup, only the supervisor accounts for the tree")
	}
	s := inContainer(t, spec(t, stubbornTree))
	r := New(Config{Slice: testSlice()})
	proc := start(t, r, s)
	pids := treeStarted(t, s)
	if err := syscall.Kill(proc.Custody().Leader, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := r.EmptyContainer(ctx, s.Container, true); err != nil {
		t.Fatal(err)
	}
	// macOS counts a killed process as gone once it is exiting.
	waitFor(t, "the step's processes to exit", func() bool { return !slices.ContainsFunc(pids, alive) })
	// Emptying it under the step's own watcher must not cost the exit.
	waitExitOf(t, proc, 10*time.Second)
}

// The command of an XPU attempt is asked to exit and waited for, never killed.
func TestContainerWaitsForTheCommand(t *testing.T) {
	s := inContainer(t, spec(t, stubbornTree))
	s.Ref = s.Container.Ref
	r := New(Config{Slice: testSlice()})
	start(t, r, s)
	pids := treeStarted(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if err := r.EmptyContainer(ctx, s.Container, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a live container read as empty: %v", err)
	}
	for _, pid := range pids {
		if !alive(pid) {
			t.Fatal("waiting killed the command")
		}
	}
}
