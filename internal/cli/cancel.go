package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) cancel(ctx context.Context, args []string) error {
	f, auth := a.flags("cancel")
	project := f.String("project", "", "project owning the submission key")
	key := f.String("key", "", "submission key to cancel")
	wait := f.Bool("wait", false, "wait for release confirmation (exit 75 while unconfirmed)")
	timeout := f.Duration("timeout", 0, "maximum wait for release")
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	timeoutSet := false
	f.Visit(func(option *flag.Flag) { timeoutSet = timeoutSet || option.Name == "timeout" })
	if timeoutSet && (!*wait || *timeout <= 0) {
		return failure(2, "--timeout requires --wait and a positive duration")
	}
	keyed := *project != "" || *key != ""
	if keyed && (*project == "" || *key == "" || f.NArg() != 0) || !keyed && f.NArg() != 1 {
		return failure(2, "usage: myce cancel (JOB_ID | --project PROJECT --key KEY) [--wait [--timeout DURATION]]")
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}
	send := func() (myce.Cancellation, error) {
		if keyed {
			return c.CancelSubmission(ctx, *project, *key)
		}
		return c.Cancel(ctx, f.Arg(0))
	}
	ack, err := send()
	if err != nil {
		return err
	}
	for delay := time.Duration(0); *wait && ack.Release != nil && !released(ack); delay = min(3*time.Second, max(100*time.Millisecond, 2*delay)) {
		if err = ctx.Err(); err != nil {
			break
		}
		if err = sleep(ctx, delay); err != nil {
			break
		}
		if ack.JobID != nil {
			j, readErr := c.GetJob(ctx, *ack.JobID)
			if readErr == nil && j.Cancellation != nil {
				ack = *j.Cancellation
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
	if err != nil && !(ack.WillNotRun && errors.Is(err, ctx.Err())) {
		return err
	}
	if ack.WillNotRun {
		if err := json.NewEncoder(a.Out).Encode(ack); err != nil {
			return err
		}
	}
	if released(ack) {
		return nil
	}
	release := "unknown"
	if ack.Release != nil {
		release = *ack.Release
	}
	message := "release not confirmed"
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		message = "timed out waiting for release"
	}
	return failure(75, fmt.Sprintf("cancel acknowledged but %s (release=%s). Run myce cancel --wait.", message, release))
}

func released(ack myce.Cancellation) bool {
	return ack.WillNotRun && ack.Release != nil && (*ack.Release == "confirmed" || *ack.Release == "not_applicable")
}
