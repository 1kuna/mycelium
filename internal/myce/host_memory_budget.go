package myce

import (
	"errors"
	"fmt"
)

// HostMemoryBudget is the one host allowance, always UNQUALIFIED until a
// separately authorized native measurement. GiB is a configuration convenience;
// Bytes is the validated effective limit used at launch and in status.
type HostMemoryBudget struct {
	ManualOverride bool    `json:"manual_override,omitempty"`
	GiB            float64 `json:"gib"`
	Bytes          int64   `json:"memory_allowance_bytes"`
	Qualification  string  `json:"qualification"`
}

// migrateDedicatedMemoryBudgets runs in the startup commit. Keep an explicit
// zero policy so check-ins from older workers cannot seed the old cap again.
func (q *Queue) migrateDedicatedMemoryBudgets() []string {
	var migrated []string
	for host, policy := range q.s.HostMaintenance {
		budget := policy.MemoryBudget
		if policy.SharedHost != nil || budget == nil || budget.ManualOverride || budget.GiB == 0 {
			continue
		}
		live, _ := hostMemoryAllowance(0)
		policy.MemoryBudget = &live
		q.s.HostMaintenance[host] = policy
		migrated = append(migrated, host)
	}
	return migrated
}

func hostMemoryAllowance(gib float64) (HostMemoryBudget, error) {
	n, err := MemoryCeilingConfig(gib, 0, 0)
	if err != nil {
		return HostMemoryBudget{}, err
	}
	if gib > 0 && n == 0 {
		return HostMemoryBudget{}, errors.New("host allowance is smaller than one byte")
	}
	return HostMemoryBudget{GiB: float64(n) / (1 << 30), Bytes: n, Qualification: "UNQUALIFIED"}, nil
}

func (m Machine) HostMemoryBudgetStatus() string {
	if (m.hostMemoryAllowanceActive || m.EffectiveHostMemoryBudgetGB > 0) && m.HostMemoryInUseGB > m.EffectiveHostMemoryBudgetGB {
		return fmt.Sprintf("over budget: %g GiB in use > %g GiB", m.HostMemoryInUseGB, m.EffectiveHostMemoryBudgetGB)
	}
	return ""
}
