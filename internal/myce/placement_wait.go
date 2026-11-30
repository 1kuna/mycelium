package myce

import (
	"fmt"
)

// A fully dispatched parent is an aggregate. Its pieces own any remaining
// placement waits, including when one of them holds an accelerator card.
func fanOutDispatchedHold(j *Job) *Hold {
	if !j.Spec.childFanOut() || j.FanOut == nil || len(j.FanOut.Children) == 0 || j.FanOut.Next < len(j.Spec.FanOut.Pieces) {
		return nil
	}
	detail := fmt.Sprintf("%d/%d pieces accepted", len(j.FanOut.Results), len(j.Spec.FanOut.Pieces))
	if len(j.FanOut.Children) == 1 {
		detail += "; dispatched job " + j.FanOut.Children[0]
	}
	return newHold("fan_out_dispatched", detail)
}

// A dead end is a wait the queue itself judges waiting cannot clear. It fails
// the job at once with one sentence and one action instead of leaving it
// queued for days. Capacity, preparation, qualification the queue runs itself,
// dependencies and holds all stay waits. Runs once per queue tick.
func (q *Queue) maintainDeadEndWaits() {
	now := q.clock.Now()
	for _, j := range q.liveJobs() {
		// A fan-out parent is the placement unit until its first piece exists.
		started := j.Spec.childFanOut() && j.FanOut != nil && len(j.FanOut.Children) > 0
		if j.State != "queued" || cancelled(j) || started || j.Batch != nil || !dependencyReady(j) || j.Attempt > 0 && !j.ReleaseConfirmed {
			continue
		}
		reason, failures := q.deadEndReason(j)
		if reason == "" {
			continue
		}
		q.touchJob(j.ID)
		j.State, j.Reason, j.DiagnosticCode, j.FinishedAt = "failed", reason, deadEndWait, &now
		j.NativeCheckFailures = failures
		for i := range j.Copies {
			j.Copies[i].Recoverable = false
		}
	}
}

const deadEndWait = "dead_end_wait"

func (q *Queue) deadEndReason(j *Job) (string, []NativeCheckFailure) {
	if why, failures := q.extensionDeadEnd(j); why != "" {
		return why, failures
	}
	if why := q.environmentDeadEnd(j); why != "" {
		return why, nil
	}
	return "", nil
}
