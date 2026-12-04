package myce

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestSupervisorExitsWithExecutionOwner(t *testing.T) {
	if root := os.Getenv("MYCE_TEST_SUPERVISOR_ROOT"); root != "" {
		runSupervisorOwner(t, root, os.Getenv("MYCE_TEST_SUPERVISOR_KIND"))
		return
	}
	for _, kind := range []string{"dev-job", "native-group", "recorded-command"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSupervisorExitsWithExecutionOwner$")
			cmd.Env = append(os.Environ(), "MYCE_TEST_SUPERVISOR_ROOT="+root, "MYCE_TEST_SUPERVISOR_KIND="+kind)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("execution owner did not kill itself: %v\n%s", err, out)
			}
			data, err := os.ReadFile(filepath.Join(root, "test-custody.json"))
			if err != nil {
				t.Fatal(err)
			}
			var custody workerState
			if err := decodeWorkerJSON(data, &custody); err != nil {
				t.Fatal(err)
			}
			for group := range custody.Groups {
				if err := waitWorkerGroup(group, RealClock{}); err != nil {
					members, _ := workerGroupMembers(group)
					t.Errorf("%d live processes remain in supervisor group %d: %v (%v)", len(members), group, members, err)
				}
			}
			if t.Failed() {
				if err := cleanupAttemptGroups(custody, RealClock{}); err != nil {
					t.Errorf("clean up test-owned groups: %v", err)
				}
			}
		})
	}
}

func supervisorTestGroup(t *testing.T, root string) int {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "process-group"))
	if err != nil {
		t.Fatal(err)
	}
	group, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || group <= 1 {
		t.Fatalf("invalid supervisor group: %q", data)
	}
	return group
}

func runSupervisorOwner(t *testing.T, root, kind string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ready, stop := signal.NotifyContext(ctx, syscall.SIGUSR1)
	defer stop()
	// Only the payload can announce readiness. The sleep bounds its lifetime
	// even when running this regression against a broken supervisor. Ignore the
	// orphaned-group SIGHUP so the test requires execution-owner cleanup.
	argv := []string{"/bin/sh", "-ec", `trap '' HUP; ps -o pgid= -p "$$" > "$1"; kill -USR1 "$2"; exec sleep 30`, "payload",
		filepath.Join(root, "process-group"), strconv.Itoa(os.Getpid())}
	failed := make(chan error, 1)
	var freeze func(int)
	if kind != "recorded-command" {
		var ownerActive atomic.Bool
		d, err := startTestDev(t, DevConfig{
			Address: "127.0.0.1:0", Token: "dev-fixture",
			Database: filepath.Join(root, "queue.db"), Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "files"),
			GPU: "fake", MemoryGB: 8, Workers: 1, Interval: 500 * time.Millisecond,
			configureWorker: func(w *Worker) {
				w.DailyUse = true
				w.OwnerSignals = func(context.Context) OwnerSignals {
					s := idleSignals()
					if ownerActive.Load() {
						s.IdleSeconds = 0
					}
					return s
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if err := d.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}
		s := spec("experiment")
		s.Resumable = false
		s.Needs = ResourceNeeds{CPUCores: 1}
		if kind == "native-group" {
			s.Needs.HostMemoryGB = 1
			s.Run.MemoryGB = 1 // Start an anchor and a separate native member.
		}
		s.Run.Command = argv
		j := submit(t, d.Queue, s)
		freeze = func(group int) {
			ownerActive.Store(true)
			await(t, func() bool {
				if ctx.Err() != nil {
					t.Fatal(ctx.Err())
				}
				if !storedTestJob(t, d.Queue, j.ID).OwnerFrozen {
					return false
				}
				members, err := workerGroupMembers(group)
				if err != nil || len(members) < 2 {
					return false
				}
				for _, pid := range members {
					if !stoppedOwnerProcess(pid) {
						return false
					}
				}
				return true
			})
		}
	} else {
		go func() {
			failed <- runRecordedCommand(ctx, argv, root, environmentList(jobBaseEnvironment()), io.Discard, commandScope{StateDir: root}, "build-state.json")
		}()
	}
	select {
	case err := <-failed:
		t.Fatalf("recorded command exited before the owner: %v", err)
	case <-ready.Done():
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		group := supervisorTestGroup(t, root)
		if freeze != nil {
			freeze(group)
		}
		var custody workerState
		if err := recordWorkerGroup(&custody, group); err != nil {
			t.Fatal(err)
		}
		// The watcher can have its own group outside the freeze target. Verify
		// all group leaders started by this owner, including that watcher.
		rows, err := processInventory()
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if row.ppid == os.Getpid() && row.pgid == row.pid && row.pid != group && !row.zombie {
				if err := recordWorkerGroup(&custody, row.pid); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := saveWorkerJSON(root, "test-custody.json", custody); err != nil {
			t.Fatal(err)
		}
		if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
	}
}
