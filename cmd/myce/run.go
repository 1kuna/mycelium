package main

import (
	"context"
	"io"
	"os"
	"time"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

func runCommand(ctx context.Context, args []string, out, errOut io.Writer) error {
	command := queueCLI(out, errOut, false)
	parent := os.Getppid()
	command.ParentContext = func(ctx context.Context) (context.Context, context.CancelFunc) {
		return myce.ContextUntilParentExit(ctx, parent, time.Second, os.Getppid)
	}
	command.RunEntry = func(ctx context.Context, req cli.RunEntry) error {
		overrides := profileOverrides{
			Foreground: req.Wait, Platform: req.Platform, Supersedes: req.Supersedes,
			Class: req.Class, Deadline: req.Deadline,
		}
		submit := func(receipt io.Writer) error {
			if req.Profile == "" {
				return runAdapter(ctx, req.Adapter, req.Entry, req.Args, req.Inputs, req.Key, req.Config, req.Joining, req.Address, req.Token, receipt, errOut, overrides)
			}
			return runProfile(ctx, req.Profile, req.Args, req.Inputs, req.Key, req.Config, req.Joining, req.Address, req.Token, receipt, errOut, overrides)
		}
		if req.Wait {
			return runReceiptWait(ctx, submit, parent, req.OutDir, req.Config, req.Joining, req.Address, req.Token, out, errOut)
		}
		return submit(out)
	}
	_, err := command.Dispatch(ctx, "run", args)
	return err
}

// Reuse installed trust even when credentials are supplied explicitly. A queue override
// changes only the endpoint, never removes installed trust.
func runClient(config, joining, address, token string) (myce.Client, error) {
	authority := myce.ClientAuthority{Config: config, Joining: joining}
	return authority.Client(address, token)
}
