package core

import (
	"sync/atomic"

	"mycelium/v7/contract"
)

// retentionHealth is the current or most recent retention pass.
type retentionHealth struct {
	status atomic.Pointer[contract.RecordRetentionHealth]
}

func (q *Queue) RecordRetentionHealth() contract.RecordRetentionHealth {
	out := contract.RecordRetentionHealth{State: "waiting"}
	if status := q.retentionHealth.status.Load(); status != nil {
		out = *status
	}
	last := out.LastPass
	if last.IsZero() {
		q.mu.RLock()
		last = q.openedAt
		q.mu.RUnlock()
	}
	// A new pass is due one interval after the last ends. Allow it one
	// more interval to complete before reporting an overdue pass.
	if q.clock.Now().Sub(last) >= 2*PruneEvery {
		out.State = "overdue"
	}
	return out
}

func (h *retentionHealth) publishRetentionStatus(status contract.RecordRetentionHealth) {
	h.status.Store(&status)
}
