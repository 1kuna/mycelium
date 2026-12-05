package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"

	"mycelium/internal/myce"
)

func (a CLI) wait(ctx context.Context, args []string) error {
	f, auth := a.flags("wait")
	timeout := f.Duration("timeout", 0, "maximum wait duration (jobs continue)")
	asJSON := f.Bool("json", false, "print queue observations as JSON")
	detached := f.Bool("detached", false, "continue after parent exit")
	f.Usage = func() {
		fmt.Fprintln(a.Err, "Usage: myce wait JOB_ID [JOB_ID...] [--timeout DURATION]")
		fmt.Fprintln(a.Err, "Exit codes: 0 succeeded, 1 failed or cancelled, 2 usage or API error, 3 timeout, 4 interrupted.")
		f.PrintDefaults()
	}
	if err := ParseFlags(f, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return &ExitError{2, err}
	}
	if f.NArg() == 0 || flagSet(f, "timeout") && *timeout <= 0 {
		return failure(2, "wait requires a job ID and any explicit timeout must be positive")
	}
	if !*detached {
		var cancel context.CancelFunc
		ctx, cancel = a.parentContext(ctx)
		defer cancel()
	}
	c, err := a.connect(*auth)
	if err != nil {
		return &ExitError{2, err}
	}
	encoder := json.NewEncoder(myce.StatusJSONWriter{Writer: a.Out})
	err = c.WaitJobs(ctx, auth.client, f.Args(), *timeout, myce.WaitObserver{
		Connection: func(err error) {
			if err == nil {
				fmt.Fprintln(a.Err, "wait: queue connection restored")
				return
			}
			fmt.Fprintln(a.Err, "wait: queue unavailable; retrying ("+myce.ClientErrorCause(err)+")")
		},
		State: func(state myce.WaitState, _, changed, placement bool) error {
			if !changed {
				return nil
			}
			if *asJSON {
				return encoder.Encode(state.Job())
			}
			out := a.Err
			if state.Terminal() {
				out = a.Out
			}
			if placement {
				fmt.Fprintln(a.Err, state.ID, "placement notice:", state.PlacementNotice.String())
			}
			_, err := fmt.Fprintln(myce.StatusTextWriter{Writer: out}, state.ID, state.StatusLine())
			return err
		},
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, myce.ErrWaitJobsFailed):
		return &ExitError{1, err}
	case errors.Is(err, myce.ErrWaitJobsTimeout):
		return &ExitError{3, err}
	case errors.Is(err, myce.ErrWaitJobsInterrupted):
		return &ExitError{4, err}
	default:
		return &ExitError{2, err}
	}
}
