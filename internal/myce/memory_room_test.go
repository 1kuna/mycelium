package myce

import (
	"testing"
	"time"

	"mycelium/internal/placement"
)

// A measured allowance moves with idle history. Until the worker acknowledges
// the new value, admission uses the lower of new and acknowledged: a rise
// waits for the acknowledgement, a fall binds at once, and neither pauses the
// host or drops its readiness.
func TestHostMemoryLedgerMeasuredShiftNeverPauses(t *testing.T) {
	q, clock := fixture(t)
	m := measuredMemoryMachine() // 32 GiB, reserve 2, authored fallback 20.
	m.CapabilityProfile.Availability = &Availability{Mode: "dedicated", Available: true}
	m.MemoryObservation.Quiescent = true
	idle := func(used float64, n int) {
		for range n {
			m.MemoryObservation.UsedGB, m.HostAvailableMemoryGB = used, 32-used-2
			q.recordExternalMemory(&m)
			clock.Advance(time.Minute)
		}
	}
	idle(4, 10)
	q.s.HostMaintenance = map[string]HostMaintenance{m.HostID: {MemoryBudget: &HostMemoryBudget{GiB: 20, Measured: true}}}
	reply := check(t, q, m, nil)
	ack := func(gib float64) {
		m.HostMemoryBudgetGB = gib
		check(t, q, m, nil)
	}
	ack(reply.HostMemoryBudget.GiB)
	stored := func() *Machine { return q.s.Machines[m.ID] }
	if got := stored().EffectiveHostMemoryBudgetGB; got != 26 || stored().HostMemoryPolicyMismatch {
		t.Fatal("measured allowance not applied", got)
	}
	healthy, err := q.HostMaintenanceStatus(m.HostID)
	if err != nil {
		t.Fatal(err)
	}

	// Idle use falls: the derived allowance rises to 28 before acknowledgement.
	idle(2, 40)
	reply = check(t, q, m, nil)
	if reply.AdmissionBlocked || reply.HostMemoryBudget.GiB != 28 {
		t.Fatal("rising allowance paused admission", reply.AdmissionBlocked, reply.HostMemoryBudget)
	}
	if got := stored().EffectiveHostMemoryBudgetGB; got != 26 || stored().HostMemoryPolicyMismatch || stored().FreeHostMemoryGB != 26 {
		t.Fatal("unacknowledged rise was spent or reported as pending", got, stored().FreeHostMemoryGB)
	}
	j := submit(t, q, cpuSpec(1, 1))
	if got := check(t, q, m, nil).Job; got == nil || got.ID != j.ID {
		t.Fatal("pending acknowledgement held admission", job(t, q, j.ID).Reason)
	}
	if status, err := q.HostMaintenanceStatus(m.HostID); err != nil || status.Healthy != healthy.Healthy {
		t.Fatal("a measured shift changed readiness", status.Healthy, healthy.Healthy, err)
	}
	ack(28)
	if got := stored().EffectiveHostMemoryBudgetGB; got != 28 {
		t.Fatal("acknowledged rise not applied", got)
	}

	// Idle use rises: the lower derived allowance binds before acknowledgement.
	finish(t, q, q.s.Jobs[j.ID], true)
	idle(10, 200)
	check(t, q, m, nil)
	if got := stored().EffectiveHostMemoryBudgetGB; got >= 28 || got != stored().HostMemoryDerivation.AllowanceGB {
		t.Fatal("falling allowance waited for acknowledgement", got, stored().HostMemoryDerivation)
	}
}

func TestHostMemoryAllowanceCountsResidentAttempt(t *testing.T) {
	q, clock := fixture(t)
	left, right := machine("left", "fake", "shared"), machine("right", "fake", "shared")
	for _, worker := range []*Machine{&left, &right} {
		worker.HostMemoryBudgetGB = 12
		worker.HostAvailableMemoryGB = 24
		machineCheck(t, q, *worker)
	}
	submitTo := func(worker Machine, gib float64) *Job {
		t.Helper()
		s := spec("experiment")
		s.Resumable = false
		s.Needs.MinHostMemoryGB = gib
		s.AllowedMachines = []string{worker.ID}
		s.RequirementReasons = map[string]string{"host": "data_residency: this fixture checks custody across workers"}
		return submit(t, q, s)
	}
	holder := submitTo(left, 8)
	run := assignedJob(machineCheck(t, q, left))
	if run == nil || run.ID != holder.ID {
		t.Fatal("missing holder")
	}
	if err := q.Started(result(run, false)); err != nil {
		t.Fatal(err)
	}

	// Live RAM already accounts for the resident 8 GiB, but the host
	// allowance must still count it when admitting work on the sibling.
	clock.Advance(time.Second)
	left.HostAvailableMemoryGB, right.HostAvailableMemoryGB = 16, 16
	resident := AttemptReport{
		Execution: runExecution(run), Session: run.Session, Started: true,
		CurrentHostMemory: &CurrentHostMemory{NonreclaimableGB: 8, FootprintGB: shadowGB(8)},
	}
	if _, err := q.Checkin(Checkin{Machine: left, period: time.Second, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{resident}}); err != nil {
		t.Fatal(err)
	}
	key := placement.AttemptKey{Job: run.ID, Attempt: run.Attempt}
	worker := q.s.Machines[left.ID]
	if fresh := q.placementRAM(worker, clock.Now()).Usage[key]; fresh.Footprint != 8 || fresh.HighWater != 8 {
		t.Fatalf("fresh sample did not account for resident RAM: %+v", fresh)
	}
	if stale := q.placementRAM(worker, clock.Now().Add(hostMemorySampleFreshFor)).Usage[key]; stale.Footprint != 0 || stale.HighWater != 8 {
		t.Fatalf("an expired sample must retain peak custody and lose resident credit: %+v", stale)
	}
	waiting := submitTo(right, 6)
	if got := assignedJob(machineCheck(t, q, right)); got != nil {
		t.Fatalf("sibling spent the resident attempt's allowance: %s", got.ID)
	}
	finish(t, q, run, true)
	if got := assignedJob(machineCheck(t, q, right)); got == nil || got.ID != waiting.ID {
		t.Fatalf("sibling did not receive the waiting job after release: %v", got)
	}
}
