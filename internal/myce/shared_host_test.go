package myce

import (
	"testing"
	"time"
)

func sharedHostFixture(t *testing.T, q *Queue) Machine {
	t.Helper()
	m := cpuMachine("interactive", "interactive", "cpu", 8, 12)
	m.CapabilityProfile.SystemMemoryBytes = 24 << 30
	m.HostMemoryBudgetGB, m.CPUBudgetCores = 8, 2
	m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, Probe: &ProbeObservation{PeriodSeconds: 5, CostSeconds: 0.1, ValidSeconds: 15}}
	m.SharedCPUEnforcement = "cgroup v2 cpu.weight=10 cpu.max=200000/100000"
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 24, UsedGB: 14, MyceliumGB: 0}
	check(t, q, m, nil)
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "drain", DrainOwner: "operator"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "profile", SharedHost: &SharedHostProfile{InteractiveReserveGB: 4}}); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestSharedHostAdmissionUsesHistoryLiveReserveAndAcknowledgement(t *testing.T) {
	q, clock := fixture(t)
	m := sharedHostFixture(t, q)
	// A quieter live reading must not erase the observed external peak: 24-14-4=6.
	m.MemoryObservation.UsedGB = 8
	m.HostAvailableMemoryGB = 12
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	largeSpec := cpuSpec(1, 0)
	largeSpec.Needs.MinHostMemoryGB = 6.5
	large := submit(t, q, largeSpec)
	small := submit(t, q, cpuSpec(1, 2))
	reply := check(t, q, m, nil)
	if reply.Job != nil || reply.SharedHost == nil {
		t.Fatal("unacknowledged profile admitted work", reply)
	}
	m.SharedHost = &SharedHostProfile{InteractiveReserveGB: 3}
	if r := check(t, q, m, nil); r.Job != nil {
		t.Fatal("inexact profile acknowledgement admitted work", r.Job.ID)
	}
	m.SharedHost = cloneSharedHost(reply.SharedHost)
	reply = check(t, q, m, nil)
	got := reply.Job
	if got == nil || got.ID != small.ID {
		t.Fatalf("fitting light work not admitted: %+v", reply)
	}
	requireState(t, q, large.ID, "queued")
	if err := q.Started(result(got, false)); err != nil {
		t.Fatal(err)
	}
	// New pressure withholds further work, but phase one does not stop a Started job.
	clock.Advance(time.Second)
	m.MemoryObservation.UsedGB = 21
	m.HostAvailableMemoryGB = 0
	reply = check(t, q, m, got)
	for _, d := range reply.Attempts {
		if d.Stop || d.Kill {
			t.Fatal("phase one unexpectedly stopped work")
		}
	}
	if reply.Stop || reply.Kill {
		t.Fatal("phase one unexpectedly stopped work")
	}
	finish(t, q, got, true)
	requireState(t, q, large.ID, "queued")
	// Missing live evidence is unknown, even with retained history.
	m.MemoryObservation = nil
	check(t, q, m, nil)
	status, err := q.HostMaintenanceStatus(m.ID)
	if err != nil || status.Workers[0].Machine.SharedHostReason == "" || status.Workers[0].Machine.FreeHostMemoryGB != 0 {
		t.Fatal(status, err)
	}
}

func TestSharedHostHistoryExpiresAndReserveIsNotDoubleCounted(t *testing.T) {
	q, clock := fixture(t)
	m := sharedHostFixture(t, q)
	m.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
	// Existing 4-GiB reserve is already removed: use min(12, raw 16 - 4), not 12-4.
	m.MemoryObservation.UsedGB = 8
	check(t, q, m, nil)
	q.mu.Lock()
	q.refreshHostMemory()
	got := q.s.Machines[m.ID].FreeHostMemoryGB
	// History, rather than live RAM, limits this to 6 GiB.
	if got != 6 {
		t.Errorf("headroom=%g want 6", got)
	}
	// Isolate a representative quieter history to prove the live reserve is not
	// deducted again from already-reserved availability.
	q.s.ExternalMemory = nil
	q.recordExternalMemory(&m)
	budget, _ := hostMemoryAllowance(20)
	policy := q.s.HostMaintenance[m.ID]
	policy.MemoryBudget = &budget
	q.s.HostMaintenance[m.ID] = policy
	q.s.Machines[m.ID].HostMemoryBudgetGB = 20
	q.refreshHostMemory()
	if free := q.s.Machines[m.ID].FreeHostMemoryGB; free != 12 {
		t.Errorf("reserve double counted: %g want 12", free)
	}
	clock.Advance(8 * 24 * time.Hour)
	q.refreshHostMemory()
	if q.s.Machines[m.ID].FreeHostMemoryGB != 0 || q.s.Machines[m.ID].SharedHostReason == "" {
		t.Error("expired history treated as zero external use")
	}
	q.mu.Unlock()
}
