package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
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
		return c.DrainJobLogs(observerCtx, j.ID, &after, func(chunk myce.Log) error {
			_, err := io.WriteString(a.Out, chunk.Text)
			return err
		})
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
