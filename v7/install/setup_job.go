package install

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/core"
)

const setupJobTimeout = 2 * time.Minute

// checkSetupJob submits ordinary work pinned to the worker being set up. A
// check-in by itself proves neither that the sandbox starts nor that a job ends.
func (s Setup) checkSetupJob(ctx context.Context, out io.Writer) error {
	return s.checkSetupCommand(ctx, out, []string{"echo", "hello"}, false)
}

const setupJobWrongAccount = 78

func (s Setup) checkSetupCommand(ctx context.Context, out io.Writer, command []string, lockedAccount bool) error {
	c, err := s.joinStatusClient()
	if err != nil {
		return err
	}
	ctx, stop := context.WithTimeout(ctx, setupJobTimeout)
	defer stop()
	deadline, _ := ctx.Deadline()
	var doc contract.PolicyDocument
	if err := c.Call(ctx, http.MethodGet, "/api/policy", nil, &doc); err != nil {
		return fmt.Errorf("read the job policy for the setup check: %w", err)
	}
	project, err := core.SetupJobProject([]byte(doc.YAML), s.Node.Host)
	if err != nil {
		return err
	}
	spec := contract.Spec{
		Name: "Check new worker", Project: project, SubmissionKey: rand.Text(),
		AllowedMachines:    []string{s.Node.Host},
		RequirementReasons: map[string]string{"host": "Verify the computer being set up can run a job"},
		Run:                contract.RunSpec{Command: command},
		Needs:              contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}},
		GiveUpAt:           &deadline,
		WallTime:           "15s",
	}
	var job contract.Job
	defer func() {
		if !job.State.Terminal() {
			// The submit reply may have been lost after the job was accepted.
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), goodbye)
			defer cancel()
			_, _ = c.CancelKey(cleanup, spec.Project, spec.SubmissionKey)
		}
	}()
	fmt.Fprintln(out, "Checking that this computer can run a job...")
	job, err = c.Submit(ctx, spec, "")
	if err != nil {
		return fmt.Errorf("submit the setup job: %w", err)
	}
	id := job.ID
	for {
		if job.State == contract.StateSucceeded {
			if job.Machine != s.Node.Host {
				return fmt.Errorf("setup job %s finished on a different computer", id)
			}
			message := "This computer finished its setup job."
			if lockedAccount {
				message = "This computer finished its setup job using a locked job account."
			}
			_, err := fmt.Fprintln(out, message)
			return err
		}
		if hold := job.Hold; s.OS == "darwin" && hold != nil && hold.Owner != contract.OwnerMycelium {
			var status contract.CompactStatus
			if err := c.Call(ctx, http.MethodGet, "/api/status?sections=machines", nil, &status); err == nil {
				for _, machine := range status.Machines {
					if machine.ID != s.Node.Host {
						continue
					}
					if machine.DarwinPlainJobFailure != "" {
						return fmt.Errorf("setup job %s: %s", id, machine.DarwinPlainJobFailure)
					}
				}
			}
		}
		if job.State.Terminal() || job.Hold != nil && job.Hold.Kind == contract.ReasonLaunchFailure {
			if lockedAccount && job.ExitCode != nil && *job.ExitCode == setupJobWrongAccount {
				return fmt.Errorf("setup job %s ran outside the locked job account pool. Check the worker's protected environment cache and job pool with myce dedicate --status, then run myce dedicate again", id)
			}
			return s.setupJobError(job)
		}
		err := pause(ctx)
		if err == nil {
			var next contract.Job
			next, err = c.Job(ctx, id, "")
			if err == nil {
				job = next
			}
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return s.setupJobError(job)
		}
		if err != nil {
			return fmt.Errorf("check setup job %s: %w", id, err)
		}
	}
}

func (s Setup) setupJobError(job contract.Job) error {
	why := job.Reason
	if hold := job.Hold; hold != nil && hold.Detail != "" && hold.Next != "" {
		return fmt.Errorf("setup job %s did not finish. %s. %s", job.ID, hold.Detail, hold.Next)
	}
	if cause := job.ExecutionCause; cause != nil && cause.Reason != "" {
		why = cause.Reason
	}
	if why == "" {
		why = string(job.State)
	}
	if s.OS == "linux" && !s.Node.Here {
		return fmt.Errorf("setup job %s did not finish (%s). Check journalctl --user -u %s", job.ID, why, filepath.Base(s.Unit()))
	}
	log := filepath.Join(filepath.Dir(s.Config()), "service.log")
	return fmt.Errorf("setup job %s did not finish (%s). Check %s", job.ID, why, log)
}
