package myce

import (
	"context"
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
		if err := c.Call(ctx, http.MethodGet, path, nil, &chunks); err != nil {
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

// CommandExitCode preserves an observed command exit or reports job failure.
func (j *Job) CommandExitCode() int {
	if cause := j.ExecutionCause; cause != nil && cause.Class == "command_exit" && cause.ExitCode != nil && *cause.ExitCode > 0 && *cause.ExitCode <= 255 {
		return *cause.ExitCode
	}
	return 1
}
