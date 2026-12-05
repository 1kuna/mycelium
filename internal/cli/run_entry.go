package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"mycelium/internal/myce"
	"mycelium/internal/submission"
)

func (a CLI) runAuthored(ctx context.Context, req runEntry) (resultErr error) {
	authority := myce.ClientAuthority{Config: req.Config, Joining: req.Joining}
	receipt, err := submission.RunSource(ctx, req.Adapter, req.Entry, submission.Options{
		Args: req.Args, Inputs: req.Inputs, Key: req.Key,
		Authority: authority, Address: req.Address, Token: req.Token,
		Overrides: req.Overrides,
	}, a.Err)
	if !req.Wait {
		if receipt == nil {
			return err
		}
		if err = errors.Join(err, json.NewEncoder(a.Out).Encode(receipt)); err != nil {
			return err
		}
		switch receipt.Status {
		case "queued", "running", "stopping", "paused":
			if myce.CompletionTarget(ctx) == "" {
				fmt.Fprintf(a.Err, "wake: myce wait %s\n", receipt.JobID)
			}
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
		return detachRunJob(receipt.JobID, receipt.Project, receipt.Key)
	}
	if !parsed || receipt.JobID == "" {
		return failure(RunInfraExit, "submission returned no job receipt")
	}
	c, err := a.connect(req.Authority)
	if err != nil {
		return failure(RunInfraExit, "job "+receipt.JobID+" accepted, but its queue authority is unavailable: "+err.Error())
	}
	defer c.close()
	defer func() { resultErr = redactRunError(resultErr, c.Token) }()
	reused := ""
	if receipt.SubmissionReused {
		reused = " (reused)"
	}
	fmt.Fprintf(a.Err, "%s submitted%s: project %s, key %s\n", receipt.JobID, reused, receipt.Project, receipt.Key)
	return a.followRunJob(ctx, c.Client, &myce.Job{ID: receipt.JobID, Spec: receipt.Spec}, receipt.Project, receipt.Key, true, req.OutDir)
}
