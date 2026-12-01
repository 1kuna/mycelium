package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) result(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "recover" {
		return recoverResultCommand(ctx, args[1:], a.Err)
	}
	f, auth := a.flags("result")
	out := f.String("out", "", "directory for verified artifacts")
	attempt := f.Int("attempt", 0, "download failed-attempt diagnostics")
	recovered := f.String("recovered", "", "download an explicit recovered result")
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 || *out == "" || (*attempt != 0 && *recovered != "") {
		return errors.New("usage: myce result JOB_ID [--attempt N | --recovered RESULT_ID] --out DIR")
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	return RetryResult(ctx, c.Client, f.Arg(0), *out, *attempt, *recovered, a.Err)
}

func RetryResult(ctx context.Context, c myce.Client, id, out string, attempt int, recovered string, errOut io.Writer) error {
	return c.RetryTransient(ctx, func(attemptCtx context.Context, one myce.Client) error {
		return FetchResult(attemptCtx, one, id, out, attempt, recovered, errOut)
	}, func(cause error, delay time.Duration) {
		fmt.Fprintf(errOut, "result: retrying accepted retrieval %s; next attempt in %s\n", myce.ClientErrorCause(cause), delay)
	})
}

func FetchResult(ctx context.Context, c myce.Client, id, out string, attempt int, recovered string, errOut io.Writer) error {
	return c.FetchJobResult(ctx, id, out, attempt, recovered, func(id, state string) {
		fmt.Fprintf(errOut, "recovered result %s; original job state: %s\n", id, state)
	})
}
