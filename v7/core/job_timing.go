package core

import (
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// jobTiming collects retained attempt evidence for one job snapshot.
type jobTiming struct {
	timing      contract.JobTiming
	attempt     int
	lastGranted int
	end         time.Time
	terminal    bool
	starts      int
	interrupted time.Duration
	preemptions int
}

func newJobTiming(j *store.Job, now time.Time) jobTiming {
	if j.FinishedAt != nil {
		now = *j.FinishedAt
	}
	var elapsed time.Duration
	if !j.Queued.IsZero() {
		elapsed = max(0, now.Sub(j.Queued))
	}
	return jobTiming{
		timing: contract.JobTiming{
			ElapsedSeconds: elapsed.Seconds(),
			CommandStarts:  j.Starts,
			Preemptions:    j.Preemptions,
		},
		attempt: j.Attempt, lastGranted: max(j.Attempt, j.LastGranted), end: now, terminal: j.State.Terminal(),
	}
}

func (t *jobTiming) add(a *store.Attempt) {
	if a.Ref.Attempt > t.lastGranted || a.StartedAt == nil || a.StartedAt.After(t.end) {
		return
	}
	t.starts++
	start := a.StartedAt.Add(-a.RunBeforeReport)
	end := t.end
	ended := a.EndedAt != nil && !a.EndedAt.After(end)
	if ended {
		end = *a.EndedAt
	}
	if !a.ExitedAt.IsZero() && a.ExitedAt.Before(end) && !a.ExitedAt.Before(start) {
		end = a.ExitedAt
	}
	if a.Ref.Attempt == t.attempt {
		seconds := max(0, end.Sub(start)).Seconds()
		t.timing.LastRunSeconds = &seconds
	}
	if !ended {
		return
	}
	if a.Outcome == contract.OutcomePlanned && a.Stop != nil &&
		(a.Stop.Cause == contract.StopRank || a.Stop.Cause == contract.StopPreempt) {
		t.preemptions++
	}
	// The terminal command's own exit is its result, even if it failed.
	// Count earlier discarded runs, or an interruption before the next start.
	if a.Outcome != contract.OutcomeAccepted &&
		(a.Ref.Attempt != t.attempt || !t.terminal || a.Outcome == contract.OutcomePlanned ||
			a.Outcome == contract.OutcomeHostFault || a.Outcome == contract.OutcomeCancelled) {
		if a.LastSave.After(start) {
			start = a.LastSave
		}
		t.interrupted += max(0, end.Sub(start))
	}
}

func (t *jobTiming) result() *contract.JobTiming {
	t.timing.CommandStarts = max(t.timing.CommandStarts, t.starts)
	if t.starts >= t.timing.CommandStarts {
		seconds := t.interrupted.Seconds()
		t.timing.InterruptedSeconds = &seconds
		t.timing.Preemptions = t.preemptions
	} else {
		t.timing.Preemptions = max(t.timing.Preemptions, t.preemptions)
	}
	return &t.timing
}
