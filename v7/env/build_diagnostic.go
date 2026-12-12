package env

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os/exec"
	"regexp"
	"strings"
	"syscall"
	"unicode"

	"mycelium/v7/contract"
)

// Keep the raw tail local. Only selected error lines can reach job status.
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

var (
	installerErrorLine = regexp.MustCompile(`(?i)^(?:× |[╰├]─(?:▶|>) |(?:[\w.]*error|fatal|caused by): |npm (?:err!|error) |timeout \()|\b(?:failed|cannot|could not|not found|no such file|permission denied|no space left|hash mismatch)\b`)
	installerSecret    = regexp.MustCompile(`(?i)authorization|bearer|password|passwd|credential|secret|token|api[-_ ]?key|private key|cookie|[a-z0-9_-]{32,}`)
	installerLocation  = regexp.MustCompile(`\S*[/\\@=?].*`)
)

// publicTail keeps the last error frames, excluding progress, arbitrary
// command output and credential lines. Stop at a location or assignment:
// even a quoted path or URL can contain whitespace.
func (o *installerOutput) publicTail() string {
	var frames []string
	for line := range strings.SplitSeq(string(o.tail), "\n") {
		line = strings.TrimSpace(line)
		if !installerErrorLine.MatchString(line) || installerSecret.MatchString(line) ||
			strings.IndexFunc(line, func(r rune) bool { return !unicode.IsPrint(r) }) >= 0 {
			continue
		}
		line = installerLocation.ReplaceAllString(line, "[redacted]")
		frames = append(frames, fmt.Sprintf("%.240s", line))
	}
	return strings.Join(frames[max(0, len(frames)-3):], " | ")
}

// InstallerEvidence reports a recorded exit even if the command was silent.
// For setup errors, the system error alone omits any private paths.
func InstallerEvidence(err error) string {
	var step *buildStepExit
	if !errors.As(err, &step) {
		var errno syscall.Errno
		if errors.As(err, &errno) {
			return errno.Error()
		}
		return ""
	}
	if step.tail == "" {
		return step.Error()
	}
	return step.Error() + ": " + step.tail
}

func buildFailure(code, detail string, err error) *contract.CauseError {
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
	return buildFailure(contract.CauseIsolatedBuildUnavailable, detail, err)
}

func isolatedInstallerFailure(key string, err error, output installerOutput, lock installerLock) error {
	var exit *buildStepExit
	if !buildResourceRefusal(err) && (!errors.As(err, &exit) || exit.exit.Cause != nil) {
		if len(output.tail) > 0 {
			logInstallerFailure(key, err, output)
		}
		return isolationSetupFailure(contract.BuildDiagnosticSandbox, err)
	}
	return installerFailure(key, err, output, lock, func() string { return pinnedUVVersion })
}

func logInstallerFailure(key string, err error, output installerOutput) {
	log.Printf("worker: environment %q: installer failed: %.1024q; output tail: %q", short(key), err.Error(), output.tail)
}

func buildResourceRefusal(err error) bool {
	return contract.HeadroomCode(err) != ""
}

func installerFailure(key string, err error, output installerOutput, lock installerLock, version func() string) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	logInstallerFailure(key, err, output)
	if buildResourceRefusal(err) {
		// A typed host allocation failure asks the worker to wait for headroom.
		return err
	}
	detail := installerDiagnostic(output.tail, lock, version)
	if detail == contract.BuildDiagnosticLockVersion {
		return lock.failure(version(), err)
	}
	if errors.Is(err, exec.ErrNotFound) {
		detail = contract.BuildDiagnosticMissingTool
	} else if detail == contract.BuildDiagnosticInstaller && !IsInstallerExit(err) {
		detail = contract.BuildDiagnosticSetup
	}
	return buildFailure(contract.CauseEnvironmentBuildFailed, detail, err)
}

// Output can select a fixed finding. Only a typed runtime fault can change
// the worker's capability or the job's retry policy.
func installerDiagnostic(output []byte, lock installerLock, version func() string) string {
	text := strings.ToLower(string(output))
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
	case strings.Contains(text, "build backend"), strings.Contains(text, "failed to build"):
		return contract.BuildDiagnosticBackend
	default:
		return contract.BuildDiagnosticInstaller
	}
}
