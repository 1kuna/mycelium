package cli

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/internal/myce"
)

// Exit codes under --wait/--out match the Python client's run_entry:
// 0 success, the command's own code on command failure, otherwise 1 for a
// failed/cancelled job. Submission refusals keep 64, 65, 69, 74, 75, 78.
// 125 means the runner failed; 126 means the waiter detached and the job
// continues. This reverses #1341 F: signals never request cancellation.
const RunInfraExit = 125
const RunDetachedExit = 126

// DetachRunJob performs no queue mutation, including after an uncertain submit.
func DetachRunJob(id, project, key string) error {
	if id == "" {
		id = "ID unknown (submission reply interrupted)"
	}
	return failure(RunDetachedExit, fmt.Sprintf("detached; job %s continues; re-attach: rerun the same command with the same --key %q (project %q); cancel explicitly: myce cancel --project %q --key %q", id, key, project, project, key))
}

func RedactRunError(err error, token string) error {
	if err == nil || token == "" {
		return err
	}
	code := 1
	var e interface{ ExitCode() int }
	if errors.As(err, &e) {
		code = e.ExitCode()
	}
	if errors.Is(err, myce.ErrMemoryCeilingsRequired) {
		code = 78
	}
	return failure(code, redact(err.Error(), token))
}

func redact(message, token string) string {
	if token == "" {
		return message
	}
	return strings.ReplaceAll(message, token, "[redacted]")
}

// RunOutputManifest carries inline --output names as the job's one stored
// input. A plain command returns declared outputs through the verified file
// store only when it uses stored files (Spec.Validate refuses plain outputs
// otherwise), so this small manifest is that transport's carrier; it also lists
// the expected files beside the command in its private working folder.
const RunOutputManifest = ".myce-outputs"

// AttachRunOutputs declares outputs on an inline spec and writes the manifest
// to a private temporary file for upload. The caller runs cleanup.
func AttachRunOutputs(s *myce.Spec, outputs []string) (string, func(), error) {
	s.Outputs = map[string]string{}
	for _, name := range outputs {
		if !PortableJobPath(name) || name == RunOutputManifest {
			return "", nil, failure(64, "--output must be a clean relative path")
		}
		s.Outputs[name] = "results"
	}
	dir, err := os.MkdirTemp("", "myce-run-")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	path := filepath.Join(dir, "outputs")
	names := slices.Sorted(maps.Keys(s.Outputs))
	if err = os.WriteFile(path, []byte(strings.Join(names, "\n")+"\n"), 0600); err != nil {
		cleanup()
		return "", nil, err
	}
	ref, err := myce.IdentifyFile(path)
	if err != nil {
		cleanup()
		return "", nil, err
	}
	s.Files = myce.FileManifest{RunOutputManifest: ref}
	return path, cleanup, nil
}

// FollowRunJob waits for an accepted job, streaming logs and state changes. It detaches on interrupt and preserves
// the command's exit code.
func (a CLI) FollowRunJob(ctx context.Context, c myce.Client, j *myce.Job, project, key string, contract bool, outDir string) error {
	id := j.ID
	observerCtx := ctx
	if a.ParentContext != nil {
		var cancel context.CancelFunc
		observerCtx, cancel = a.ParentContext(ctx)
		defer cancel()
	}
	var after int64
	lastStatus := ""
	j, err := c.WaitSubmitted(observerCtx, j, func(j *myce.Job) error {
		line := j.ID + " " + j.State + " " + myce.JobReason(j)
		if line != lastStatus {
			if _, e := fmt.Fprintln(a.Err, redact(line, c.Token)); e != nil {
				return e
			}
			lastStatus = line
		}
		return DrainLogs(observerCtx, c, j.ID, &after, a.Out, false)
	})
	if ctx.Err() != nil || observerCtx.Err() != nil {
		return DetachRunJob(id, project, key)
	}
	if err != nil {
		if contract {
			return failure(RunInfraExit, err.Error())
		}
		return err
	}
	if j.State == "succeeded" {
		if outDir == "" {
			return nil
		}
		if len(j.OutputRefs) == 0 {
			fmt.Fprintf(a.Err, "%s declared no outputs; nothing to fetch\n", j.ID)
			return nil
		}
		if err = RetryResult(ctx, c, j.ID, outDir, 0, "", a.Err); err != nil {
			if ctx.Err() != nil {
				return DetachRunJob(id, project, key)
			}
			return failure(RunInfraExit, err.Error())
		}
		fmt.Fprintf(a.Err, "%s outputs verified: %d file(s) in %s\n", j.ID, len(j.OutputRefs), outDir)
		return nil
	}
	message := fmt.Sprintf("job %s %s: %s", j.ID, j.State, myce.JobReason(j))
	if cause := j.ExecutionCause; j.State == "failed" && cause != nil && cause.Class == "command_exit" && cause.ExitCode != nil && *cause.ExitCode > 0 && *cause.ExitCode <= 255 {
		return failure(*cause.ExitCode, message)
	}
	return failure(1, message)
}

// PortableJobPath checks a portable relative path before staging job files.
func PortableJobPath(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.HasPrefix(name, "../") &&
		!filepath.IsAbs(name) && filepath.Clean(name) == name && !strings.ContainsAny(name, "\\\x00\r\n:")
}
