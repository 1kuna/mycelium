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
	"syscall"
	"testing"
	"time"
)

func TestSupervisorExitsWithExecutionOwner(t *testing.T) {
	if root := os.Getenv("MYCE_TEST_SUPERVISOR_ROOT"); root != "" {
		runSupervisorOwner(t, root, os.Getenv("MYCE_TEST_SUPERVISOR_KIND"))
		return
	}
	for _, kind := range []string{"dev-job", "recorded-command"} {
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
			data, err := os.ReadFile(filepath.Join(root, "process-group"))
			if err != nil {
				t.Fatal(err)
			}
			group, err := strconv.Atoi(strings.TrimSpace(string(data)))
			if err != nil || group <= 1 {
				t.Fatalf("invalid supervisor group: %q", data)
			}
			if err := waitWorkerGroup(group, RealClock{}); err != nil {
				members, _ := workerGroupMembers(group)
				t.Fatalf("%d live processes remain in supervisor group %d: %v (%v)", len(members), group, members, err)
			}
		})
	}
}

func runSupervisorOwner(t *testing.T, root, kind string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ready, stop := signal.NotifyContext(ctx, syscall.SIGUSR1)
	defer stop()
	// Only the payload can announce readiness. The sleep bounds its lifetime
	// even when running this regression against a broken supervisor.
	argv := []string{"/bin/sh", "-ec", `ps -o pgid= -p "$$" > "$1"; kill -USR1 "$2"; exec sleep 30`, "payload",
		filepath.Join(root, "process-group"), strconv.Itoa(os.Getpid())}
	failed := make(chan error, 1)
	if kind == "dev-job" {
		d, err := StartDev(DevConfig{
			Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"), Checkpoints: filepath.Join(root, "checkpoints"),
			Token: "dev-fixture", GPU: "fake", MemoryGB: 8, Workers: 1,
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
		s.Needs.MemoryGB = 1
		s.Run.Command = argv
		submit(t, d.Queue, s)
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
		if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
	}
}
