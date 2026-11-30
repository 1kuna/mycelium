package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"mycelium/internal/myce"
)

// cancelUnconfirmedExit is myce cancel's exit code when the cancel is
// acknowledged (will_not_run) but release of every attempt is not yet proven.
// 75 is EX_TEMPFAIL: run again or pass --wait.
const cancelUnconfirmedExit = 75

const (
	cancelInitialPoll = 100 * time.Millisecond
	cancelMaxPoll     = 3 * time.Second
)

// cancelConfirmed is the one resubmission answer: the job will not run and no
// attempt still holds resources.
func cancelConfirmed(a myce.Cancellation) bool {
	return a.WillNotRun && a.Release != nil && (*a.Release == "confirmed" || *a.Release == "not_applicable")
}

// cancelAndConfirm sends one idempotent cancel. With wait it observes the
// stored acknowledgement (job GET, else the cancel retry) until release is
// confirmed. A null release (expired coverage) can never become confirmed.
func cancelAndConfirm(ctx context.Context, c myce.Client, send func(context.Context) (myce.Cancellation, error), wait bool, pause func(context.Context, time.Duration) error) (myce.Cancellation, error) {
	ack, err := send(ctx)
	var delay time.Duration
	for err == nil && wait && !cancelConfirmed(ack) && ack.Release != nil {
		if err = ctx.Err(); err != nil {
			break
		}
		// Read immediately in case release raced the acknowledgement, then
		// back off to the ordinary status cadence for slow releases.
		if delay > 0 {
			if err = pause(ctx, delay); err != nil {
				break
			}
		}
		delay = min(cancelMaxPoll, max(cancelInitialPoll, 2*delay))
		// The read is preferred: a cancel retry is a queue write.
		if ack.JobID != nil {
			if j, getErr := c.GetJob(ctx, *ack.JobID); getErr == nil && j.Cancellation != nil {
				ack = *j.Cancellation
				continue
			}
		}
		var next myce.Cancellation
		if next, err = send(ctx); err == nil {
			ack = next
		}
	}
	if err != nil && !(wait && errors.Is(err, ctx.Err()) && ack.WillNotRun) {
		return ack, err
	}
	if !cancelConfirmed(ack) {
		release := "unknown"
		if ack.Release != nil {
			release = *ack.Release
		}
		if errors.Is(err, context.DeadlineExceeded) && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return ack, &exitError{cancelUnconfirmedExit, fmt.Errorf("cancel acknowledged but timed out waiting for release: release=%s; run myce cancel --wait", release)}
		}
		return ack, &exitError{cancelUnconfirmedExit, fmt.Errorf("cancel acknowledged but not confirmed: release=%s; run myce cancel --wait", release)}
	}
	return ack, nil
}

func printCancelAck(w io.Writer, ack myce.Cancellation, err error) error {
	var exit *exitError
	if ack.WillNotRun && (err == nil || errors.As(err, &exit) && exit.code == cancelUnconfirmedExit) {
		if encodeErr := json.NewEncoder(w).Encode(ack); encodeErr != nil {
			return encodeErr
		}
	}
	return err
}
