package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"slices"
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

// WaitJobs observes revisions and asks the queue to collect terminal jobs.
// The same route handles all pending IDs, including on the previous release.
func (a CLI) WaitJobs(ctx context.Context, conn Connection, reopen func() (Connection, error), ids []string, timeout time.Duration, asJSON bool) error {
	defer func() { conn.close() }()
	clock := conn.Clock
	if clock == nil {
		clock = myce.RealClock{}
	}
	pause := conn.Pause
	if pause == nil {
		pause = sleep
	}
	var limit time.Time
	if timeout > 0 {
		limit = clock.Now().Add(timeout)
	}
	pending := make(map[string]myce.WaitState, len(ids))
	for _, id := range ids {
		pending[id] = myce.WaitState{}
	}
	if len(pending) > 256 {
		return failure(2, "wait accepts at most 256 job IDs")
	}

	seen := map[string]myce.WaitState{}
	pace := myce.ClientPace{}
	failed, disconnected := false, false
	for len(pending) != 0 {
		start := clock.Now()
		deadline, event := waitTimes(pending, limit, start)
		if err := waitBound(ctx, start, deadline); err != nil {
			return err
		}
		after := make(map[string]uint64, len(pending))
		ids := slices.Sorted(maps.Keys(pending))
		for _, id := range ids {
			if revision := pending[id].Revision; revision != 0 {
				after[id] = revision
			}
		}
		seconds := pace.Seconds(start, event)
		request := ctx
		cancel := func() {}
		if !deadline.IsZero() {
			request, cancel = context.WithTimeout(ctx, deadline.Sub(start))
		}
		reply, err := conn.WithoutRetries().WaitBatchCollected(request, ids, after, seconds)
		expired := errors.Is(request.Err(), context.DeadlineExceeded)
		cancel()
		if err := waitBound(ctx, clock.Now(), deadline); err != nil {
			return err
		}
		if expired && !deadline.IsZero() {
			return failure(3, "wait timed out; jobs continue")
		}
		if err != nil {
			if !myce.RetryStatusRead(err) {
				return failure(2, "wait: "+myce.ClientErrorCause(err))
			}
			if !disconnected {
				fmt.Fprintln(a.Err, "wait: queue unavailable; retrying ("+myce.ClientErrorCause(err)+")")
				disconnected = true
			}
			if reopen != nil {
				if fresh, e := reopen(); e == nil {
					conn.close()
					conn = fresh
				}
			}
		} else if disconnected {
			fmt.Fprintln(a.Err, "wait: queue connection restored")
			disconnected = false
		}

		changed := false
		for i, state := range reply.Jobs {
			delete(pending, ids[i])
			old := seen[state.ID]
			if terminal(old.State) {
				continue
			}
			stateChanged := state.State != old.State || !sameStall(state, old)
			detailChanged := stateChanged || state.Reason != old.Reason || state.PlacementNotice != nil && old.PlacementNotice == nil
			changed = changed || detailChanged
			if asJSON && detailChanged {
				if err := json.NewEncoder(a.Out).Encode(state.Job()); err != nil {
					return &ExitError{2, err}
				}
			} else if !asJSON && stateChanged {
				if err := a.printWaitState(state); err != nil {
					return &ExitError{2, err}
				}
			}
			if !asJSON && state.PlacementNotice != nil && old.PlacementNotice == nil {
				fmt.Fprintf(a.Err, "%s placement notice: %s\n", state.ID, state.PlacementNotice)
			}
			if state.Spec == nil {
				state.Spec = old.Spec
			}
			seen[state.ID] = state
			if terminal(state.State) {
				failed = failed || state.State != "succeeded"
			} else {
				pending[state.ID] = state
			}
		}
		if len(pending) == 0 {
			break
		}
		now := clock.Now()
		deadline, event = waitTimes(pending, limit, now)
		if err := waitBound(ctx, now, deadline); err != nil {
			return err
		}
		pace.Observe(now.Sub(start), changed && err == nil)
		if err == nil && seconds > 0 && len(after) == len(ids) {
			continue
		}
		delay := pace.Delay(now, event, err, conn.Jitter)
		if !deadline.IsZero() {
			delay = min(delay, deadline.Sub(now))
		}
		if err := pause(ctx, delay); err != nil {
			return failure(4, "wait interrupted; jobs continue")
		}
	}
	if failed {
		return failure(1, "one or more jobs failed or were cancelled")
	}
	return nil
}

func waitBound(ctx context.Context, now, deadline time.Time) error {
	if ctx.Err() != nil {
		return failure(4, "wait interrupted; jobs continue")
	}
	if !deadline.IsZero() && !now.Before(deadline) {
		return failure(3, "wait timed out; jobs continue")
	}
	return nil
}

func waitTimes(pending map[string]myce.WaitState, deadline, now time.Time) (time.Time, time.Time) {
	var event time.Time
	for _, state := range pending {
		if state.Spec == nil {
			continue
		}
		if end := state.Spec.Deadline; end != nil && (deadline.IsZero() || end.Before(deadline)) {
			deadline = *end
		}
		if next := myce.ClientJobEvent(state.Job(), now); !next.IsZero() && (event.IsZero() || next.Before(event)) {
			event = next
		}
	}
	return deadline, event
}

func terminal(state string) bool {
	return state == "succeeded" || state == "failed" || state == "cancelled"
}

func sameStall(a, b myce.WaitState) bool {
	if a.Stall == nil || b.Stall == nil {
		return a.Stall == b.Stall
	}
	return a.Stall.String() == b.Stall.String()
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
