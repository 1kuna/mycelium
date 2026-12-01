package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
	"mycelium/internal/submission"
)

func (a CLI) runAuthored(ctx context.Context, req runEntry) (resultErr error) {
	var (
		profile authoring.Profile
		root    string
		recipe  []byte
		err     error
	)
	if req.Profile != "" {
		profile, root, recipe, err = authoring.ReadProfile(req.Profile)
	} else {
		profile, root, recipe, err = authoring.ReadAdapterEntry(req.Adapter, req.Entry, req.Platform)
	}
	authority := myce.ClientAuthority{Config: req.Config, Joining: req.Joining}
	var receipt *submission.Receipt
	if err != nil {
		err = authoredReadError(err)
	} else {
		receipt, err = submission.Run(ctx, submission.Options{
			Root: root, Recipe: recipe, Profile: profile, Args: req.Args, Inputs: req.Inputs,
			Key: req.Key, Authority: authority, Address: req.Address, Token: req.Token,
			Overrides: authoring.SubmissionOverrides{
				Class: req.Class, Deadline: req.Deadline, Platform: req.Platform,
				Supersedes: req.Supersedes, Foreground: req.Wait,
			},
		}, a.Err)
	}
	if !req.Wait {
		if receipt == nil {
			return err
		}
		writeErr := json.NewEncoder(a.Out).Encode(receipt)
		if err != nil || writeErr != nil {
			return errors.Join(err, writeErr)
		}
		switch receipt.Status {
		case "queued", "running", "stopping", "paused":
			fmt.Fprintf(a.Err, "wake: myce wait %s\n", receipt.JobID)
		}
		return nil
	}
	parsed := receipt != nil && receipt.Key != "" && receipt.Project != ""
	if err != nil && (ctx.Err() == nil || parsed && receipt.ImportFailure != nil) {
		if receipt != nil {
			_ = json.NewEncoder(a.Err).Encode(receipt)
		}
		return err
	}
	if ctx.Err() != nil {
		if !parsed {
			return failure(RunDetachedExit, "detached before a receipt was written; submission may have been accepted; rerun the same command with the same key to recover its job ID; cancel explicitly with myce cancel --project PROJECT --key KEY")
		}
		return DetachRunJob(receipt.JobID, receipt.Project, receipt.Key)
	}
	if !parsed || receipt.JobID == "" {
		return failure(RunInfraExit, "submission returned no job receipt")
	}
	if req.Token == "" {
		req.Token = os.Getenv("MYCE_TOKEN")
	}
	c, err := authority.Client(req.Address, req.Token)
	if err != nil {
		return failure(RunInfraExit, "job "+receipt.JobID+" accepted, but its queue authority is unavailable: "+err.Error())
	}
	if c.HTTP != nil {
		defer c.HTTP.CloseIdleConnections()
	}
	defer func() { resultErr = RedactRunError(resultErr, c.Token) }()
	reused := ""
	if receipt.SubmissionReused {
		reused = " (reused)"
	}
	fmt.Fprintf(a.Err, "%s submitted%s: project %s, key %s\n", receipt.JobID, reused, receipt.Project, receipt.Key)
	job := &myce.Job{ID: receipt.JobID, State: receipt.Status, Spec: receipt.Spec}
	return a.FollowRunJob(ctx, c, job, receipt.Project, receipt.Key, true, req.OutDir)
}

func authoredReadError(err error) error {
	var profile *authoring.InvalidProfile
	var platform *authoring.PlatformError
	if errors.As(err, &profile) || errors.As(err, &platform) {
		return &ExitError{64, err}
	}
	return err
}
