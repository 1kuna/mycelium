package scenario

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"mycelium/v7/contract"
)

func TestWorkerEnforcesAttemptMemoryCapAfterRestart(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	control := t.TempDir()
	const machine = "fake-1"
	l.stopWorker(machine)
	node, err := json.Marshal(l.workers[machine].node)
	if err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(control, "worker.json")
	if err := os.WriteFile(config, node, 0600); err != nil {
		t.Fatal(err)
	}
	worker := exec.Command(os.Args[0], "worker", config)
	worker.Stdout, worker.Stderr = os.Stdout, os.Stderr
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	crash := sync.OnceFunc(func() {
		_ = worker.Process.Kill()
		_ = worker.Wait()
	})
	t.Cleanup(crash)
	s := command("python3", "-I", "-c", `
from pathlib import Path
import os, sys, time
root = Path(sys.argv[1])
(root / "started.tmp").write_text(str(os.getpid()))
(root / "started.tmp").replace(root / "started")
deadline = time.monotonic() + 30
while not (root / "grow").exists():
    if time.monotonic() > deadline:
        sys.exit("fixture never received the growth signal")
    time.sleep(.02)
data = bytearray(160 << 20)
for i in range(0, len(data), 4096):
    data[i] = 1
time.sleep(15)
`, control, l.marker)
	s.Name = "memory-cap-after-restart"
	s.AllowedMachines = []string{machine}
	s.Needs.HostMemoryGB = 1
	limit := 0.125
	s.MemoryLimitGB = &limit
	j := l.submit(s)
	started := filepath.Join(control, "started")
	l.eventually("the worker records a running process", func() bool {
		_, err := os.Stat(started)
		return err == nil && l.job(j.ID).State == contract.StateRunning
	})
	pid, err := os.ReadFile(started)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.WriteFile(filepath.Join(control, "grow"), nil, 0600)
		l.eventually("fixture process exits", func() bool { return processState(string(pid)) == "" })
	})
	crash()
	l.startWorker(machine)
	l.awaitBound(machine)
	if processState(string(pid)) == "" {
		t.Fatal("the original process did not survive the worker restart")
	}
	if err := os.WriteFile(filepath.Join(control, "grow"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	l.finishes(j.ID)
	got := l.job(j.ID)
	if got.State != contract.StateFailed || got.Attempt != 1 || got.Starts != 1 || got.DiagnosticCode != "memory_killed" {
		t.Fatalf("memory cap after rebind: %s attempt %d, %d starts, diagnostic %q", got.State, got.Attempt, got.Starts, got.DiagnosticCode)
	}
}
