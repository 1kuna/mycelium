package myce

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"
)

var (
	ErrWaitJobsTimeout     = errors.New("wait timed out; jobs continue")
	ErrWaitJobsInterrupted = errors.New("wait interrupted; jobs continue")
	ErrWaitJobsFailed      = errors.New("one or more jobs failed or were cancelled")
)

type WaitObserver struct {
	// Receipt is the successful submission's evidence for a job that may
	// not yet be visible in the queue's wait index.
	Receipt *Job
	// Connection reports the first retryable failure and nil on recovery.
	Connection func(error)
	// State reports revisions and indicates which consumer-visible fields changed.
	State func(state WaitState, stateChanged, detailChanged bool) error
}

// WaitJobs observes revisions until each job is terminal.
// The same route handles all pending IDs, including on the previous release.
func (conn Client) WaitJobs(ctx context.Context, reopen func() (Client, error), ids []string, timeout time.Duration, observe WaitObserver) error {
	defer func() { conn.closeWaitConnection() }()
	clock := conn.clock()
	pause := conn.Pause
	if pause == nil {
		pause = waitStatusPause
	}
	var limit time.Time
	if timeout > 0 {
		limit = clock.Now().Add(timeout)
	}
	hasReceipt := len(ids) == 1 && observe.Receipt != nil && ids[0] == observe.Receipt.ID
	if hasReceipt && observe.Receipt.Spec.Deadline != nil {
		if deadline := *observe.Receipt.Spec.Deadline; limit.IsZero() || deadline.Before(limit) {
			limit = deadline
		}
	}
	pending := make(map[string]WaitState, len(ids))
	for _, id := range ids {
		pending[id] = WaitState{}
	}
	if len(pending) > 256 {
		return errors.New("wait accepts at most 256 job IDs")
	}

	seen := map[string]WaitState{}
	pace := ClientPace{}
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
		reply, err := conn.WithoutRetries().WaitBatch(request, ids, after, seconds)
		expired := errors.Is(request.Err(), context.DeadlineExceeded)
		cancel()
		if err := waitBound(ctx, clock.Now(), deadline); err != nil {
			return err
		}
		if expired && !deadline.IsZero() {
			return ErrWaitJobsTimeout
		}
		if err != nil {
			visibilityPending := hasReceipt && len(seen) == 0 && jobNotVisible(err)
			if !visibilityPending && !RetryStatusRead(err) {
				return errors.New("wait: " + ClientErrorCause(err))
			}
			if !disconnected && observe.Connection != nil {
				observe.Connection(err)
				disconnected = true
			}
			if reopen != nil {
				if fresh, e := reopen(); e == nil {
					conn.closeWaitConnection()
					conn = fresh
				}
			}
		} else if disconnected {
			if observe.Connection != nil {
				observe.Connection(nil)
			}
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
			detailChanged := stateChanged || state.Reason != old.Reason
			changed = changed || detailChanged
			if observe.State != nil {
				if err := observe.State(state, stateChanged, detailChanged); err != nil {
					return err
				}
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
		delay := waitPauseDelay(ctx, now, deadline, pace.Delay(now, event, err, conn.Jitter), err)
		if err := pause(ctx, delay); err != nil {
			return ErrWaitJobsInterrupted
		}
	}
	if failed {
		return ErrWaitJobsFailed
	}
	return nil
}

func waitPauseDelay(ctx context.Context, now, deadline time.Time, delay time.Duration, failure error) time.Duration {
	if failure == nil {
		if end, ok := ctx.Deadline(); ok && (deadline.IsZero() || end.Before(deadline)) {
			deadline = end
		}
	}
	if !deadline.IsZero() {
		remaining := max(0, deadline.Sub(now))
		if failure == nil {
			// Leave time to observe progress that occurred after capture.
			remaining /= 2
		}
		delay = min(delay, remaining)
	}
	return delay
}

func waitBound(ctx context.Context, now, deadline time.Time) error {
	if ctx.Err() != nil {
		return ErrWaitJobsInterrupted
	}
	if !deadline.IsZero() && !now.Before(deadline) {
		return ErrWaitJobsTimeout
	}
	return nil
}

func waitTimes(pending map[string]WaitState, deadline, now time.Time) (time.Time, time.Time) {
	var event time.Time
	for _, state := range pending {
		if state.Spec == nil {
			continue
		}
		if end := state.Spec.Deadline; end != nil && (deadline.IsZero() || end.Before(deadline)) {
			deadline = *end
		}
		if next := ClientJobEvent(state.Job(), now); !next.IsZero() && (event.IsZero() || next.Before(event)) {
			event = next
		}
	}
	return deadline, event
}

func sameStall(a, b WaitState) bool {
	if a.Stall == nil || b.Stall == nil {
		return a.Stall == b.Stall
	}
	return a.Stall.String() == b.Stall.String()
}

func (c Client) closeWaitConnection() {
	if c.HTTP != nil {
		c.HTTP.CloseIdleConnections()
	}
}
