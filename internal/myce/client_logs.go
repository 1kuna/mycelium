package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// VisitJobLogs resolves the job once and drains the final page after completion.
// next keeps the most recent cursor the visitor successfully consumed.
func (c Client) VisitJobLogs(ctx context.Context, id string, next *int64, follow bool, visit func(Log) error) (resolvedID string, disabled bool, err error) {
	job, err := c.GetJob(ctx, id)
	if err != nil {
		return id, false, err
	}
	id = job.ID
	if job.Spec.Logs == "none" {
		return id, true, nil
	}
	for {
		if err := c.DrainJobLogs(ctx, id, next, visit); err != nil || !follow {
			return id, false, err
		}
		job, err := c.GetJobForWait(ctx, id)
		if err != nil {
			return id, false, err
		}
		if terminal(job.State) {
			return id, false, c.DrainJobLogs(ctx, id, next, visit)
		}
		if err := waitStatusPause(ctx, 300*time.Millisecond); err != nil {
			return id, false, err
		}
	}
}

// DrainJobLogs visits bounded pages, redacting the client's authority from output.
func (c Client) DrainJobLogs(ctx context.Context, id string, next *int64, visit func(Log) error) error {
	for {
		var chunks []Log
		path := fmt.Sprintf("/api/jobs/%s/logs?after=%d", url.PathEscape(id), *next)
		if err := c.retryObservation(ctx, func(ctx context.Context, one Client) error {
			chunks = nil
			return one.Call(ctx, http.MethodGet, path, nil, &chunks)
		}); err != nil {
			return err
		}
		for _, chunk := range chunks {
			if c.Token != "" {
				chunk.Text = strings.ReplaceAll(chunk.Text, c.Token, "[redacted]")
			}
			if err := visit(chunk); err != nil {
				return err
			}
			*next = chunk.Seq
		}
		if len(chunks) < 256 {
			return nil
		}
	}
}

// WatchRun follows an accepted job with the interactive wait observer and drains
// its logs through the terminal revision. Only a failed job needs exit details.
func (c Client) WatchRun(ctx context.Context, receipt *Job, observe func(WaitState) error, visit func(Log) error) (*Job, error) {
	var state WaitState
	var after int64
	err := c.WaitJobs(ctx, nil, []string{receipt.ID}, 0, WaitObserver{
		Receipt: receipt,
		State: func(next WaitState, _, detailChanged, _ bool) error {
			state = next
			if detailChanged {
				if err := observe(state); err != nil {
					return err
				}
			}
			return c.DrainJobLogs(ctx, state.ID, &after, visit)
		},
	})
	if err != nil && !errors.Is(err, ErrWaitJobsFailed) {
		return nil, err
	}
	job := state.Job()
	if state.State == "failed" {
		err := c.retryObservation(ctx, func(ctx context.Context, one Client) error {
			detail, err := one.GetJobForWait(ctx, state.ID)
			if err == nil {
				job.ExecutionCause = detail.ExecutionCause
			}
			return err
		})
		return job, err
	}
	return job, nil
}

// CommandExitCode preserves an observed command exit or reports job failure.
func (j *Job) CommandExitCode() int {
	if cause := j.ExecutionCause; cause != nil && cause.Class == "command_exit" && cause.ExitCode != nil && *cause.ExitCode > 0 && *cause.ExitCode <= 255 {
		return *cause.ExitCode
	}
	return 1
}
