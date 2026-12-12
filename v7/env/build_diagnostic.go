package env

import (
	"errors"
	"log"
	"strings"

	"mycelium/v7/contract"
)

// The installer may print arbitrary data. Keep a bounded tail in memory for
// classification and discard it once the failure is classified.
const installerOutputLimit = 4096

type installerOutput struct{ tail []byte }

func (o *installerOutput) Write(p []byte) (int, error) {
	n := len(p)
	if drop := len(o.tail) + n - installerOutputLimit; drop > 0 {
		if drop < len(o.tail) {
			o.tail = o.tail[:copy(o.tail, o.tail[drop:])]
		} else {
			p, o.tail = p[drop-len(o.tail):], o.tail[:0]
		}
	}
	o.tail = append(o.tail, p...)
	return n, nil
}

func isolatedBuildFailure(code, detail string, err error) *contract.CauseError {
	return &contract.CauseError{
		Cause: contract.Cause{Operation: "environment", Class: "host", Code: code,
			DetailCode: detail, Reason: contract.BuildDiagnosticReason(detail)},
		Err: err,
	}
}

func isolationSetupFailure(detail string, err error) *contract.CauseError {
	var exit *buildStepExit
	if err != nil && !errors.As(err, &exit) {
		log.Printf("worker: isolated build setup %s: %.1024q", detail, err.Error())
	}
	return isolatedBuildFailure(contract.CauseIsolatedBuildUnavailable, detail, err)
}

func isolatedInstallerFailure(err error, output installerOutput) error {
	var exit *buildStepExit
	if !errors.As(err, &exit) || exit.exit.Cause != nil && !exit.exit.OOM {
		return isolationSetupFailure(contract.BuildDiagnosticSandbox, err)
	}
	return isolatedBuildFailure(contract.CauseEnvironmentBuildFailed, installerDiagnostic(output.tail), err)
}

// Output can select a fixed finding. Only a typed runtime fault can change
// the worker's capability or the job's retry policy.
func installerDiagnostic(output []byte) string {
	text := strings.ToLower(string(output))
	switch {
	case strings.Contains(text, "hash mismatch"), strings.Contains(text, "hashes do not match"):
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
	case strings.Contains(text, "build backend"), strings.Contains(text, "failed to build"):
		return contract.BuildDiagnosticBackend
	default:
		return contract.BuildDiagnosticUnknown
	}
}
