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
	f, auth := a.flags("result")
	out := f.String("out", "", "directory for verified artifacts")
	attempt := f.Int("attempt", 0, "download failed-attempt diagnostics")
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 || *out == "" {
		return errors.New("usage: myce result JOB_ID [--attempt N] --out DIR")
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	return fetchResult(ctx, c.Client, f.Arg(0), *out, *attempt, a.Err)
}

func fetchResult(ctx context.Context, c myce.Client, id, out string, attempt int, errOut io.Writer) error {
	return c.FetchJobResultWithRetry(ctx, id, out, attempt, func(cause error, delay time.Duration) {
		fmt.Fprintf(errOut, "result: retrying accepted retrieval %s; next attempt in %s\n", myce.ClientErrorCause(cause), delay)
	})
}
