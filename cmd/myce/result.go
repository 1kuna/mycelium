package main

import (
	"context"
	"io"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

type ResultError = cli.ResultError

func resultCommand(ctx context.Context, args []string, errOut io.Writer) error {
	if len(args) > 0 && args[0] == "recover" {
		return recoverResultCommand(ctx, args[1:], errOut)
	}
	_, err := queueCLI(io.Discard, errOut, false).Dispatch(ctx, "result", args)
	return err
}

func fetchAcceptedResult(ctx context.Context, c myce.Client, id, out string, errOut io.Writer) error {
	return cli.RetryResult(ctx, c, id, out, 0, "", errOut)
}
