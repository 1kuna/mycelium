package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/runtime"
)

const probeArg = "__myce_dev_volume_probe"

type volumeProbe struct {
	Runner   runtime.Config
	UV       string
	Deadline time.Time
}

// Pass through a caller deadline when present. Once started, let the child
// finish and detach even if the harness exits during the mount operation.
func probeVolume(ctx context.Context, cfg runtime.Config, uv string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	data, err := json.Marshal(volumeProbe{cfg, uv, deadline})
	if err != nil {
		return err
	}
	cmd := exec.Command(exe, probeArg)
	cmd.Stdin = bytes.NewReader(data)
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		return err
	}
	var failure *contract.Cause
	if err := json.Unmarshal(output, &failure); err != nil {
		return err
	}
	if failure != nil {
		return &contract.CauseError{Cause: *failure}
	}
	return nil
}

// RunProbeChild handles the dev-only storage probe in binaries that run Session.
func RunProbeChild() {
	if len(os.Args) != 2 || os.Args[1] != probeArg {
		return
	}
	var p volumeProbe
	if json.NewDecoder(os.Stdin).Decode(&p) != nil || !p.Runner.Disposable || p.Runner.Installed {
		os.Exit(125)
	}
	ctx := context.Background()
	var cancel context.CancelFunc
	if !p.Deadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, p.Deadline)
	}
	cause := env.ProbeDevVolume(ctx, p.Runner.EnvironmentCache, p.UV, runtime.New(p.Runner))
	if cancel != nil {
		cancel()
	}
	json.NewEncoder(os.Stdout).Encode(cause)
	os.Exit(0)
}
