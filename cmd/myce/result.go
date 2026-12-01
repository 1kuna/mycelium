package main

import (
	"context"
	"io"
)

func resultCommand(ctx context.Context, args []string, errOut io.Writer) error {
	if len(args) > 0 && args[0] == "recover" {
		return recoverResultCommand(ctx, args[1:], errOut)
	}
	_, err := queueCLI(io.Discard, errOut, false).Dispatch(ctx, "result", args)
	return err
}
