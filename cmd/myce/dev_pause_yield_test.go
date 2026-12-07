package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"mycelium/internal/myce"
)

// Runs inside TestDevStandaloneSmoke's owned `myce dev` process. TERM writes a
// second generation; resume must read it through the real checkpoint transport.
func proveDevPauseYield(t *testing.T, ctx context.Context, binary string, client myce.Client, root string, env []string) {
	t.Helper()
	ready, effect := filepath.Join(root, "yield-ready"), filepath.Join(root, "yield-effect")
	spec := myce.Spec{Name: "checkpoint-yield", Project: "probe", Priority: "experiment"}
	spec.Advanced = &myce.Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	spec.RequireTarget = true
	spec.Targets = []myce.ExecutionTarget{{OS: runtime.GOOS, Arch: runtime.GOARCH}}
	spec.Needs.CPUCores, spec.Needs.MemoryGB = 1, 1
	pythonPath, err := filepath.Abs("../../clients/python/src")
	requireNoError(t, err)
	spec.Run.Env = map[string]string{"PYTHONPATH": pythonPath, "PYTHONDONTWRITEBYTECODE": "1"}
	spec.Run.Command = []string{"python3", "-c", `
import os, sys, time
from pathlib import Path
from mycelium import Checkpoint, StopSignal

assert "MYCE_TOKEN" not in os.environ
checkpoint = Checkpoint()
if checkpoint.load() is not None:
    assert checkpoint.load() == 8
    Path(sys.argv[2]).write_text("resumed")
    sys.exit(0)
with StopSignal() as stop:
    checkpoint.save(7)
    Path(sys.argv[1]).write_text("ready")
    while not stop.requested:
        time.sleep(.02)
    checkpoint.save(8)
`, ready, effect}
	var j myce.Job
	requireNoError(t, client.Call(ctx, "POST", "/api/jobs", spec, &j))
	wait := func(condition func() bool) {
		t.Helper()
		for !condition() {
			if err := waitPause(ctx, 10*time.Millisecond); err != nil {
				t.Fatal("yield deadline", err)
			}
		}
	}
	read := func() myce.Job {
		t.Helper()
		current, err := client.GetJob(ctx, j.ID)
		requireNoError(t, err)
		if current.State == "failed" {
			t.Fatalf("yield command failed: %+v", current)
		}
		return *current
	}
	wait(func() bool { _, err := os.Stat(ready); return err == nil && read().StartedAt != nil })
	cli := func(action string, args ...string) myce.Job {
		t.Helper()
		args = append([]string{action, j.ID, "--queue", client.URL}, args...)
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env, cmd.Dir = env, root
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v %s", action, err, sanitizeSmokeEvidence(string(out), root, client.Token))
		}
		var result myce.Job
		requireNoError(t, json.Unmarshal(out, &result))
		return result
	}
	stopped := cli("pause", "--yield", "--project", "probe", "--reason", "free capacity")
	if stopped.State != "stopping" && stopped.State != "paused" {
		t.Fatal("yield not accepted", stopped.State)
	}
	wait(func() bool { return read().State == "paused" })
	paused := read()
	if paused.Progress != 2 || paused.Losses != 0 || !paused.ReleaseConfirmed || paused.ID != j.ID || paused.YieldPause != nil {
		t.Fatalf("yield lost final save/release: %+v", paused)
	}
	if _, err := os.Stat(effect); !os.IsNotExist(err) {
		t.Fatal("paused work resumed early", err)
	}
	cli("resume")
	wait(func() bool { current := read(); return current.State == "succeeded" && current.ReleaseConfirmed })
	if data, err := os.ReadFile(effect); err != nil || string(data) != "resumed" {
		t.Fatal("resume did not consume saved generation", err)
	}
	if current := read(); current.ID != j.ID || current.Attempt != paused.Attempt+1 || current.Losses != 0 {
		t.Fatal("resume changed identity or charged loss", current)
	}
	t.Log("PASS: owner CLI yield, TERM final generation, confirmed release before pause, same-ID resume consumed save")
}
