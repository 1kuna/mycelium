package env

import (
	"cmp"
	"context"
	"errors"
	"log"
	"os/exec"
	"strings"

	"mycelium/v7/contract"
)

// Keep only a bounded tail for the worker and job logs.
const installerOutputLimit = contract.PreparationLogTailLimit

type installerOutput struct {
	tail    []byte
	private bool // classify the failure without copying its output to worker diagnostics
	limit   int  // bytes kept; installerOutputLimit when zero
}

func (o *installerOutput) Write(p []byte) (int, error) {
	n := len(p)
	if drop := len(o.tail) + n - cmp.Or(o.limit, installerOutputLimit); drop > 0 {
		if drop < len(o.tail) {
			o.tail = o.tail[:copy(o.tail, o.tail[drop:])]
		} else {
			p, o.tail = p[drop-len(o.tail):], o.tail[:0]
		}
	}
	o.tail = append(o.tail, p...)
	return n, nil
}

// InstallerEvidence separates the fixed exit description used in status
// from the installer output, which belongs only in worker and job logs.
func InstallerEvidence(err error) (exit, tail string) {
	var step *buildStepExit
	if !errors.As(err, &step) || !completedInstallerFailure(step.exit) {
		return "", ""
	}
	return step.Error(), step.tail
}

func buildFailure(code, detail string, err error) *contract.CauseError {
	return &contract.CauseError{
		Cause: contract.Cause{Operation: "environment", Class: "host", Code: code,
			DetailCode: detail, Reason: contract.BuildDiagnosticReason(detail)},
		Err: err,
	}
}

func environmentBuildFailure(detail string, err error) error {
	var cause *contract.CauseError
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		preparationHeadroom(err) != nil || errors.As(err, &cause) {
		return err
	}
	failure := buildFailure(contract.CauseEnvironmentBuildFailed, detail, err)
	// The old generic setup diagnostic already requested build repair.
	// Preserve it even when the queue predates the diagnostic codes.
	failure.Cause.BuildRepair = true
	return failure
}

func isolationSetupFailure(detail string, err error) *contract.CauseError {
	if pressure := preparationHeadroom(err); pressure != nil {
		return &contract.CauseError{Cause: *pressure, Err: err}
	}
	var exit *buildStepExit
	if err != nil && !errors.As(err, &exit) {
		log.Printf("worker: isolated build setup %s: %.1024q", detail, err.Error())
	}
	return buildFailure(contract.CauseIsolatedBuildUnavailable, detail, err)
}

func isolatedInstallerFailure(key string, err error, output installerOutput, lock installerLock) error {
	var exit *buildStepExit
	if !hostRefusal(err) && (!errors.As(err, &exit) || exit.exit.Cause != nil) {
		if len(output.tail) > 0 {
			logInstallerFailure(key, err, output)
		}
		return isolationSetupFailure(contract.BuildDiagnosticSandbox, err)
	}
	return installerFailure(key, err, output, lock, func() string { return pinnedUVVersion })
}

func logInstallerFailure(key string, err error, output installerOutput) {
	if output.private {
		return
	}
	log.Printf("worker: environment %q: installer failed: %.1024q; output tail: %q", short(key), err.Error(), output.tail)
}

// hostRefusal reports that the host refused or withdrew the step, which says
// nothing about the installer or this machine's isolation.
func hostRefusal(err error) bool {
	var refused *contract.CauseError
	return preparationHeadroom(err) != nil || errors.As(err, &refused) && refused.Cause.Code == contract.CauseContactLost
}

func installerFailure(key string, err error, output installerOutput, lock installerLock, version func() string) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	logInstallerFailure(key, err, output)
	if hostRefusal(err) {
		// The worker waits for headroom, or hands the job back.
		return err
	}
	detail := installerDiagnostic(output.tail, lock, version)
	if detail == contract.BuildDiagnosticLockVersion {
		return lock.failure(version(), err)
	}
	if lock.tool == "uv" {
		if exit, tail := InstallerEvidence(err); exit != "" {
			if rejection := rejectedUVLock([]byte(tail), err); rejection != nil {
				return rejection
			}
		}
	}
	var exit *buildStepExit
	if IsInstallerExit(err) && errors.As(err, &exit) {
		if verdict := resolverVerdict(exit.exit.Code, output.tail); verdict != nil {
			verdict.err = err
			return buildFailure(contract.CauseEnvironmentBuildFailed, verdict.detail, verdict)
		}
	}
	if errors.Is(err, exec.ErrNotFound) {
		detail = contract.BuildDiagnosticMissingTool
	} else if detail == contract.BuildDiagnosticInstaller {
		switch {
		case !errors.As(err, &exit):
			return environmentBuildFailure(contract.BuildDiagnosticStart, err)
		case !IsInstallerExit(err):
			detail = contract.BuildDiagnosticSetup
		}
	}
	return buildFailure(contract.CauseEnvironmentBuildFailed, detail, err)
}

// Output can select a fixed finding. Only a typed runtime fault can change
// the worker's capability or the job's retry policy.
func installerDiagnostic(output []byte, lock installerLock, version func() string) string {
	// uv wraps nested tool errors at display width, sometimes mid-diagnostic.
	// Match complete phrases while preserving the original tail for evidence.
	text := strings.Join(strings.Fields(strings.ToLower(string(output))), " ")
	switch {
	case lock.rejectedBy(text, version):
		return contract.BuildDiagnosticLockVersion
	case strings.Contains(text, "when waiting for lock on") && strings.Contains(text, "timeout ("):
		return contract.BuildDiagnosticLockTimeout
	case strings.Contains(text, "hash mismatch"), strings.Contains(text, "hashes do not match"),
		strings.Contains(text, "integrity checksum failed"), strings.Contains(text, "code eintegrity"):
		return contract.BuildDiagnosticHashMismatch
	case strings.Contains(text, "no space left on device"), strings.Contains(text, "disk quota exceeded"):
		return contract.BuildDiagnosticDiskLimit
	case strings.Contains(text, "connection refused"), strings.Contains(text, "failed to connect"),
		strings.Contains(text, "could not resolve host"), strings.Contains(text, "name resolution"),
		strings.Contains(text, "error sending request"), strings.Contains(text, "network is unreachable"):
		return contract.BuildDiagnosticNetwork
	case strings.Contains(text, "git operation failed"), strings.Contains(text, "failed to fetch commit"),
		strings.Contains(text, "fatal: fetch-pack:"):
		return contract.BuildDiagnosticGit
	case strings.Contains(text, "command not found"), strings.Contains(text, "executable not found"),
		strings.Contains(text, "no such file or directory") && strings.Contains(text, "error: command"),
		strings.Contains(text, "can't find rust compiler"):
		return contract.BuildDiagnosticMissingTool
	// uv names the tag that ruled out every wheel, or the platform a lock omits.
	case strings.Contains(text, "wheels with a matching platform tag"),
		strings.Contains(text, "doesn't have a source distribution or wheel for the current platform"):
		return contract.BuildDiagnosticPlatform
	case strings.Contains(text, "build backend"), strings.Contains(text, "failed to build"):
		return contract.BuildDiagnosticBackend
	default:
		return contract.BuildDiagnosticInstaller
	}
}
