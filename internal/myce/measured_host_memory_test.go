package myce

import (
	"errors"
	"testing"
)

func measuredMemoryMachine() Machine {
	m := machine("measured-worker", "cpu", "host")
	m.HostMemoryBudgetGB, m.HostMemoryBudgetMeasured = 20, true
	m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, 26
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 32, UsedGB: 4, MyceliumGB: 1, ReserveGB: 2, BaselineVersion: 1}
	return m
}

func TestMeasuredHostMemoryZeroIsExhaustedNotUncapped(t *testing.T) {
	q, _ := fixture(t)
	m := measuredMemoryMachine()
	m.MemoryObservation.Quiescent, m.MemoryObservation.UsedGB = true, 31
	q.recordExternalMemory(&m)
	budget, d := q.measuredHostMemoryBudget(&m, HostMemoryBudget{GiB: 20, Measured: true})
	if budget.GiB != 0 || d.Source != "quiescent_v1" {
		t.Fatal(budget, d)
	}
	m.HostMemoryBudgetGB = budget.GiB
	if err := (Worker{Machine: m}).checkHostMemoryBudget(0, 1); !errors.Is(err, errWorkerMemory) {
		t.Fatal("worker bypassed zero derived allowance", err)
	}
	q.s.Machines[m.ID] = &m
	q.s.HostMaintenance = map[string]HostMaintenance{m.HostID: {MemoryBudget: &HostMemoryBudget{GiB: 20, Measured: true}}}
	q.refreshHostMemory()
	if m.FreeHostMemoryGB != 0 || hostFitFailure(&m, 0, 1) == "" {
		t.Fatal("queue bypassed exhausted allowance", m)
	}
}
