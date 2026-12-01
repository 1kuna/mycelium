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
	explicitTimeout := false
	f.Visit(func(option *flag.Flag) { explicitTimeout = explicitTimeout || option.Name == "timeout" })
	if explicitTimeout && *timeout <= 0 {
		return failure(2, "timeout must be positive")
	}
	open := func() (Connection, error) { return a.connect(*auth) }
	if f.NArg() == 0 {
		return failure(2, "wait requires at least one job ID")
	}
	if !*detached && a.ParentContext != nil {
		var cancel context.CancelFunc
		ctx, cancel = a.ParentContext(ctx)
		defer cancel()
	}
	c, err := open()
	if err != nil {
		return &ExitError{2, err}
	}
	return a.WaitJobs(ctx, c, open, f.Args(), *timeout, *asJSON)
}

func (a CLI) WaitJobs(ctx context.Context, conn Connection, reopen func() (Connection, error), ids []string, timeout time.Duration, asJSON bool) error {
	var reconnect func() (myce.Client, error)
	if reopen != nil {
		reconnect = func() (myce.Client, error) {
			fresh, err := reopen()
			return fresh.Client, err
		}
	}
	err := conn.Client.WaitJobs(ctx, reconnect, ids, timeout, myce.WaitObserver{
		Connection: func(err error) {
			if err == nil {
				fmt.Fprintln(a.Err, "wait: queue connection restored")
				return
			}
			fmt.Fprintln(a.Err, "wait: queue unavailable; retrying ("+myce.ClientErrorCause(err)+")")
		},
		State: func(state myce.WaitState, stateChanged, detailChanged, newPlacementNotice bool) error {
			if asJSON && detailChanged {
				return json.NewEncoder(a.Out).Encode(state.Job())
			}
			if !asJSON && stateChanged {
				if err := a.printWaitState(state); err != nil {
					return err
				}
			}
			if !asJSON && newPlacementNotice {
				fmt.Fprintf(a.Err, "%s placement notice: %s\n", state.ID, state.PlacementNotice)
			}
			return nil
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

func terminal(state string) bool {
	return state == "succeeded" || state == "failed" || state == "cancelled"
}

func (a CLI) printWaitState(state myce.WaitState) error {
	var line = state.State
	if state.Stall != nil {
		line += " " + state.Stall.String()
	}
	if !terminal(state.State) {
		_, err := fmt.Fprintln(a.Err, state.ID, line)
		return err
	}
	if _, err := fmt.Fprintln(a.Out, state.ID, line); err != nil {
		return err
	}
	if state.Finding != nil {
		_, err := fmt.Fprintln(a.Err, state.ID, state.Finding.Text())
		return err
	}
	return nil
}

func sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
