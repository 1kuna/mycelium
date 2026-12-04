package myce

import "strings"

func (q *Queue) chargeLoss(j *Job) {
	if j != nil && q.s.Jobs[j.ID] == j {
		q.touchJob(j.ID)
	}
	for i := range j.Copies {
		if j.Copies[i].Attempt == j.Attempt {
			j.Copies[i].LossCharged = true
		}
	}
}

// Operator intent refunds only the saved execution, never a sibling/new attempt.
func (q *Queue) refundOperatorStop(r Result) bool {
	if !r.OperatorStop {
		return false
	}
	// A delayed exact-attempt stop can refund an already released terminal job.
	// Capture it before changing loss/history fields, including pending releases.
	j := q.touchJob(r.ID)
	if j == nil {
		return false
	}
	matched := false
	for i := range j.Copies {
		c := &j.Copies[i]
		if c.Machine != r.Machine || c.Session != r.Session || c.Attempt != r.Attempt {
			continue
		}
		matched = true
		if !r.ReleasePending {
			c.Recoverable = false
		}
		if c.LossCharged {
			j.Losses = max(0, j.Losses-1)
			c.LossCharged = false
		}
		for i := range j.AttemptHistory {
			history := &j.AttemptHistory[i]
			if history.Attempt == r.Attempt && history.Machine == r.Machine && history.Session == r.Session {
				history.OperatorStop = true
			}
		}
	}
	if matched && j.State == "failed" && j.Losses < 3 && strings.HasPrefix(j.Reason, "failed after 3 infrastructure losses:") {
		q.finishMove(j, moveOutcome{detail: "requeued: stopped by operator", retry: retryIfUnplanned})
		j.RequeuedByOperator = true
		// Refine only the refunded execution's decision; keep its original end
		// time and execution facts, and never rewrite a sibling/newer attempt.
		for i := range j.AttemptHistory {
			h := &j.AttemptHistory[i]
			if h.Attempt == r.Attempt && h.Machine == r.Machine && h.Session == r.Session {
				h.State, h.Reason = j.State, j.Reason
			}
		}
	}
	return matched
}
