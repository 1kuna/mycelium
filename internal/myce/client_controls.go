package myce

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"time"
)

type CancelTarget struct {
	Job, Project, Key string
}

func (c Client) CancelAndConfirm(ctx context.Context, target CancelTarget, wait bool) (Cancellation, error) {
	send := func() (Cancellation, error) {
		if target.Key != "" {
			return c.CancelSubmission(ctx, target.Project, target.Key)
		}
		return c.Cancel(ctx, target.Job)
	}
	ack, err := send()
	if err != nil {
		return Cancellation{}, err
	}
	for delay := time.Duration(0); wait && ack.Release != nil && !ack.Released(); delay = min(3*time.Second, max(100*time.Millisecond, 2*delay)) {
		if err = ctx.Err(); err != nil {
			break
		}
		if err = waitStatusPause(ctx, delay); err != nil {
			break
		}
		if ack.JobID != nil {
			job, readErr := c.GetJob(ctx, *ack.JobID)
			if readErr == nil && job.Cancellation != nil {
				ack = *job.Cancellation
				continue
			}
		}
		next, sendErr := send()
		if sendErr != nil {
			err = sendErr
			break
		}
		ack = next
	}
	return ack, err
}

func (ack Cancellation) Released() bool {
	return ack.WillNotRun && ack.Release != nil && (*ack.Release == "confirmed" || *ack.Release == "not_applicable")
}

func (c Client) RequestWorkerLeave(ctx context.Context, name string, now bool) (bool, error) {
	path := "/api/workers/" + url.PathEscape(name) + "/leave"
	request := map[string]bool{"now": now}
	if now {
		return false, c.Call(ctx, http.MethodPost, path, request, nil)
	}
	var reply struct {
		Waiting *bool `json:"waiting_for_non_resumable"`
	}
	if err := c.Call(ctx, http.MethodPost, path, request, &reply); err != nil {
		return false, err
	}
	if reply.Waiting != nil {
		return *reply.Waiting, nil
	}
	// The supported previous release replies with an acknowledgement only.
	var snapshot Snapshot
	if err := c.Call(ctx, http.MethodGet, "/api/status?view=snapshot", nil, &snapshot); err != nil {
		return false, fmt.Errorf("worker is leaving but its running jobs could not be checked: %w", err)
	}
	return slices.ContainsFunc(snapshot.Jobs, func(job *Job) bool {
		return job.Machine == name && job.State == "running" && !job.Spec.Resumable
	}), nil
}

// SetJobPause binds yielding and resuming to observed job state.
func (c Client) SetJobPause(ctx context.Context, id string, request *PauseJobRequest, out io.Writer) error {
	action := "pause"
	var body any
	if request == nil || request.Yield {
		job, err := c.GetJob(ctx, id)
		if err != nil {
			return err
		}
		id = job.ID
		if request == nil {
			action = "resume"
			body = ResumeJobRequest{IfRevision: &job.PauseRevision}
		} else {
			exact := *request
			exact.IfAttempt = &job.Attempt
			body = exact
		}
	} else {
		body = request
	}
	return c.Call(ctx, http.MethodPost, "/api/jobs/"+url.PathEscape(id)+"/"+action, body, out)
}
