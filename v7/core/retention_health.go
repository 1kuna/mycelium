package core

import (
	"sync/atomic"

	"mycelium/v7/contract"
)

// retentionHealth is the current or most recent retention pass. Reading it
// takes no queue lock.
type retentionHealth struct {
	status atomic.Pointer[contract.RecordRetentionHealth]
}

func (h *retentionHealth) RecordRetentionHealth() contract.RecordRetentionHealth {
	if status := h.status.Load(); status != nil {
		return *status
	}
	return contract.RecordRetentionHealth{State: "waiting"}
}

func (h *retentionHealth) publishRetentionStatus(status contract.RecordRetentionHealth) {
	h.status.Store(&status)
}
