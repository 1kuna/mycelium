package myce

import (
	"testing"
)

func memoryAdmissionFixture(t *testing.T) (*Queue, *fakeClock, Machine) {
	t.Helper()
	q, clock := fixture(t)
	m := guardedCPUMachine("worker", "host", "cpu", 8, 21.3)
	m.HostMemoryBudgetGB = 24
	m.CapabilityProfile.SystemMemoryBytes = 31 << 30
	m.Devices = []MachineDevice{}
	machineCheck(t, q, m)
	return q, clock, m
}

func TestMemoryAdmissionNamesOrphanReleaseAndModelCustody(t *testing.T) {
	q, _, m := memoryAdmissionFixture(t)
	q.s.HostReleases = map[string]HostRelease{"orphan": {Host: m.HostID, Job: "previous", Attempt: 3, Machine: m.ID, Session: "old-session", HostChargeGB: 4}}
	ledger := q.hostMemoryLedger(&m)
	if ledger.ReservedGB != 4 || ledger.GrowthGB != 4 || len(ledger.Owners) != 1 {
		t.Fatal("lost retained custody", ledger)
	}
	release := ledger.Owners[0]
	if release.Kind != "release" || release.Execution.ID != "previous" || release.Execution.Attempt != 3 || release.Session != "old-session" || release.ChargeGB != 4 {
		t.Fatal("lost orphan release owner", release)
	}
}
