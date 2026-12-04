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

// detachRunJob performs no queue mutation, including after an uncertain submit.
func detachRunJob(id, project, key string) error {
	if id == "" {
		id = "ID unknown (submission reply interrupted)"
	}
	return failure(RunDetachedExit, fmt.Sprintf("detached; job %s continues; re-attach: rerun the same command with the same --key %q (project %q); cancel explicitly: myce cancel --project %q --key %q", id, key, project, project, key))
}

func redactRunError(err error, token string) error {
	if err == nil || token == "" || !strings.Contains(err.Error(), token) {
		return err
	}
	return failure(ExitStatus(err), redact(err.Error(), token))
}

func redact(message, token string) string {
	if token == "" {
		return message
	}
	return strings.ReplaceAll(message, token, "[redacted]")
}

// followRunJob composes the same wait, log and result operations exposed as
// separate commands. A signal detaches the observer and leaves execution alone.
func (a CLI) followRunJob(ctx context.Context, c myce.Client, receipt *myce.Job, project, key string, contract bool, outDir string) error {
	ctx, cancel := a.parentContext(ctx)
	defer cancel()
	id := receipt.ID
	var state myce.WaitState
	var after int64
	err := c.WaitJobs(ctx, nil, []string{id}, 0, myce.WaitObserver{
		Receipt: receipt,
		State: func(next myce.WaitState, _, detailChanged, _ bool) error {
			state = next
			if detailChanged {
				if _, err := fmt.Fprintln(a.Err, redact(state.ID+" "+state.StatusLine(), c.Token)); err != nil {
					return err
				}
			}
			return c.DrainJobLogs(ctx, next.ID, &after, func(chunk myce.Log) error {
				_, err := io.WriteString(a.Out, chunk.Text)
				return err
			})
		},
	})
	if ctx.Err() != nil {
		return detachRunJob(id, project, key)
	}
	if err != nil && !errors.Is(err, myce.ErrWaitJobsFailed) {
		if contract {
			return failure(RunInfraExit, err.Error())
		}
		return err
	}
	message := state.ID + " " + state.StatusLine()
	switch state.State {
	case "cancelled":
		return failure(1, message)
	case "failed":
		job, err := c.GetJobForWait(ctx, state.ID)
		if err != nil {
			return runReadError(ctx, id, project, key, err)
		}
		return failure(job.CommandExitCode(), message)
	}
	if outDir == "" {
		return nil
	}
	count, err := c.FetchRunOutputs(ctx, id, outDir)
	if err != nil {
		return runReadError(ctx, id, project, key, err)
	}
	fmt.Fprintf(a.Err, "%s outputs verified: %d file(s) in %s\n", id, count, outDir)
	return nil
}

func runReadError(ctx context.Context, id, project, key string, err error) error {
	if ctx.Err() != nil {
		return detachRunJob(id, project, key)
	}
	return failure(RunInfraExit, err.Error())
}
