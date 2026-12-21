package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	View     *env.ViewProbe
	Deadline time.Time
}

type probeResult struct {
	Cause           *contract.Cause
	ViewUnavailable bool
	Failure         string
}

// Pass through a caller deadline when present. Once started, let the child
// finish and detach even if the harness exits during the mount operation.
func probeVolume(ctx context.Context, probe volumeProbe) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	probe.Deadline, _ = ctx.Deadline()
	data, err := json.Marshal(probe)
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
	if err := ctx.Err(); err != nil {
		return err
	}
	var result probeResult
	if err := json.Unmarshal(output, &result); err != nil {
		return err
	}
	var viewErr error
	if result.ViewUnavailable {
		viewErr = contract.ErrPublicViewUnavailable
	}
	if result.Cause != nil {
		return &contract.CauseError{Cause: *result.Cause, Err: viewErr}
	}
	if result.Failure != "" {
		return errors.New(result.Failure)
	}
	return viewErr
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
	root, runner := p.Runner.EnvironmentCache, runtime.New(p.Runner)
	var result probeResult
	if p.View != nil {
		// Own the mode-000 overlay workdir through cleanup even if the
		// harness disappears during inventory or a cold build.
		if err := p.View.Run(ctx, runner); err != nil {
			result.ViewUnavailable = errors.Is(err, contract.ErrPublicViewUnavailable)
			result.Cause = (contract.Cause{Operation: "environment"}).Headroom(err)
			if !result.ViewUnavailable && result.Cause == nil {
				result.Failure = err.Error()
			}
		}
	} else {
		result.Cause = env.ProbeDevVolume(ctx, root, p.UV, runner)
	}
	if cancel != nil {
		cancel()
	}
	json.NewEncoder(os.Stdout).Encode(result)
	os.Exit(0)
}
