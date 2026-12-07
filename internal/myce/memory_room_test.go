package myce

import (
	"testing"
	"time"

	"mycelium/internal/placement"
)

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
