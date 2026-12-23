package core

import "mycelium/v7/contract"

func (m *Member) RecordRetentionHealth() contract.RecordRetentionHealth {
	if status := m.retentionStatus.Load(); status != nil {
		return *status
	}
	return contract.RecordRetentionHealth{State: "waiting"}
}

func (m *Member) publishRetentionStatus(status contract.RecordRetentionHealth) {
	m.retentionStatus.Store(&status)
}
