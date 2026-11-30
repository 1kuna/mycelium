package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) pause(ctx context.Context, action string, args []string) error {
	f, auth := a.flags(action)
	project := f.String("project", "", "owning project (required for --yield)")
	var request myce.PauseJobRequest
	var until string
	if action == "pause" {
		f.StringVar(&request.Reason, "reason", "", "required pause reason")
		f.StringVar(&until, "until", "", "absolute RFC3339 resume time")
		f.BoolVar(&request.Yield, "yield", false, "pause a running attempt after releasing it")
		f.BoolVar(&request.ConfirmRestart, "confirm-restart", false, "allow --yield to discard non-resumable progress")
	}
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return fmt.Errorf("usage: myce %s JOB [flags]", action)
	}
	if action == "pause" {
		request.Project = *project
		if strings.TrimSpace(request.Reason) == "" {
			return errors.New("pause requires --reason TEXT")
		}
		if request.Yield && strings.TrimSpace(request.Project) == "" {
			return errors.New("pause --yield requires --project NAME")
		}
		if request.ConfirmRestart && !request.Yield {
			return errors.New("--confirm-restart requires --yield")
		}
		if until != "" {
			t, err := time.Parse(time.RFC3339, until)
			if err != nil {
				return fmt.Errorf("--until must be an absolute RFC3339 time: %w", err)
			}
			request.Until = &t
		}
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	id := f.Arg(0)
	var body any = request
	if action == "resume" || request.Yield {
		// Keep the existing pause revision and running-attempt fences.
		j, err := c.GetJob(ctx, id)
		if err != nil {
			return err
		}
		id = j.ID
		if action == "resume" {
			body = myce.ResumeJobRequest{IfRevision: j.PauseRevision}
		} else {
			request.IfAttempt = &j.Attempt
			body = request
		}
	}
	return c.Call(ctx, http.MethodPost, "/api/jobs/"+url.PathEscape(id)+"/"+action, body, a.Out)
}
