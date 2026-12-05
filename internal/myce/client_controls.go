package myce

import (
	"context"
	"io"
	"net/http"
	"net/url"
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
	var reply struct {
		Waiting bool `json:"waiting_for_non_resumable"`
	}
	err := c.Call(ctx, http.MethodPost, path, request, &reply)
	return reply.Waiting, err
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
			body = ResumeJobRequest{IfRevision: job.PauseRevision}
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
