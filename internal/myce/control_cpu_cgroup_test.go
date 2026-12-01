package myce

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeControlCPUCounter(t *testing.T, path string, usecs uint64) {
	t.Helper()
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "cpu.stat"), fmt.Appendf(nil, "usage_usec %d\n", usecs), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestControlCPUReserveAfterDelayedTick(t *testing.T) {
	t.Parallel()
	q, clock, m, s := cpuDemandFixture(t)
	q.diskHost = m.HostID
	root := t.TempDir()
	queue := filepath.Join(root, "app.slice", "myce-queue.service")
	writeControlCPUCounter(t, queue, 0)
	q.controlCPUSampler = &controlCPUSampler{read: func() (map[string]controlCPUCounter, error) {
		return readControlCPUCounters(root, queue)
	}}
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if host := q.s.Machines[m.ID]; host.EffectiveCPUCores != 4 {
		t.Fatalf("single counter read changed the configured capacity: %d", host.EffectiveCPUCores)
	}

	clock.Advance(2 * controlCPUWindow)
	writeControlCPUCounter(t, queue, 25_000_000) // 1.25 cores over the delayed interval.
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	var running []*Job
	for range 2 {
		running = append(running, startCPUDemand(t, q, m, s, running...))
	}
	waiting := submit(t, q, s)
	if got := assignedJob(machineCheck(t, q, m, running...)); got != nil {
		t.Fatalf("admitted %s with two payload cores already charged and 1.25 control cores in use", got.ID)
	}
	requireState(t, q, waiting.ID, "queued")
	status, err := q.statusSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if host := status.Machines[0]; host.ControlPlaneCPUCores != 1.25 || host.EffectiveCPUCores != 2 || host.CPUInUseCores != 2 || host.FreeCPUCores != 0 {
		t.Fatalf("status after the delayed tick: control=%g, admitted=%d, charged=%d, free=%d", host.ControlPlaneCPUCores, host.EffectiveCPUCores, host.CPUInUseCores, host.FreeCPUCores)
	}

	if err := os.Remove(filepath.Join(queue, "cpu.stat")); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if got := assignedJob(machineCheck(t, q, m, running...)); got != nil {
		t.Fatalf("a missing read discarded fresh control CPU evidence: %s", got.ID)
	}
	clock.Advance(controlCPUWindow)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if got := assignedJob(machineCheck(t, q, m, running...)); got == nil || got.ID != waiting.ID {
		t.Fatalf("expired control CPU evidence did not restore admission of %s: %+v", waiting.ID, got)
	}
}

func TestControlCPUReserveConstrainsCheckinAdmission(t *testing.T) {
	t.Parallel()
	q, clock := fixture(t)
	local := cpuMachine("cpu-local", "queue-host", "cpu", 4, 16)
	remote := cpuMachine("cpu-remote", "other-host", "cpu", 4, 16)
	q.diskHost = local.HostID
	root := t.TempDir()
	queue := filepath.Join(root, "app.slice", "myce-queue.service")
	worker := filepath.Join(root, "myce.slice", "myce-worker.service")
	attempt := filepath.Join(root, "myce.slice", "myce-jobs.slice", custodianUnit("00000000000000000000000000000001"))
	// Parent counters include their payload. Only the isolated worker
	// leaves and the queue's own group belong in control overhead.
	writeControlCPUCounter(t, worker, 10_000_000)
	writeControlCPUCounter(t, attempt, 10_000_000)
	writeControlCPUCounter(t, filepath.Join(attempt, "payload"), 10_000_000)
	leaves := []string{queue, filepath.Join(worker, "worker"), filepath.Join(attempt, "worker")}
	for _, path := range leaves {
		writeControlCPUCounter(t, path, 0)
	}
	q.controlCPUSampler = &controlCPUSampler{read: func() (map[string]controlCPUCounter, error) {
		if !q.mu.TryLock() {
			t.Fatal("CPU cgroup discovery ran under the queue lock")
		}
		q.mu.Unlock()
		return readControlCPUCounters(root, queue)
	}}
	check(t, q, local, nil)
	check(t, q, remote, nil)
	allowance := observationAllowance(q.s.Machines[local.ID])
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	clock.Advance(controlCPUWindow)
	for i, usecs := range []uint64{4_000_000, 6_000_000, 2_500_000} {
		writeControlCPUCounter(t, leaves[i], usecs)
	}
	writeControlCPUCounter(t, filepath.Join(attempt, "payload"), 40_000_000)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	status, err := q.statusSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]*Machine)
	for _, m := range status.Machines {
		got[m.ID] = m
	}
	if m := got[local.ID]; m == nil || m.ControlPlaneCPUCores != 1.25 || m.EffectiveCPUCores != 2 {
		t.Fatalf("status did not report measured local capacity: %+v", m)
	}
	if m := got[remote.ID]; m == nil || m.ControlPlaneCPUCores != 0 || m.EffectiveCPUCores != 4 {
		t.Fatalf("queue overhead changed another host's allowance: %+v", m)
	}
	if got := observationAllowance(q.s.Machines[local.ID]); got != allowance {
		t.Fatal("control CPU observation changed the historical allowance identity")
	}
	s := cpuSpec(3, 1)
	s.AllowedMachines = []string{local.ID}
	job := submit(t, q, s)
	if r := check(t, q, local, nil); r.Job != nil {
		t.Fatalf("check-in assigned %s over the measured allowance", r.Job.ID)
	}
	// With no further control CPU consumption, the same request becomes
	// eligible. Qualification and the submission stayed intact.
	clock.Advance(controlCPUWindow)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	assigned := check(t, q, local, nil).Job
	if assigned == nil || assigned.ID != job.ID {
		t.Fatalf("check-in did not admit %s when measured CPU fell: %+v", job.ID, assigned)
	}

	clock.Advance(controlCPUWindow)
	writeControlCPUCounter(t, queue, 20_000_000)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	ledger := q.s.Machines[local.ID]
	if ledger.CPUInUseCores != 3 || ledger.EffectiveCPUCores != 2 {
		t.Fatalf("subsequent measured control use did not explain the excess: %d charged, %d admitted", ledger.CPUInUseCores, ledger.EffectiveCPUCores)
	}
	pinned := cpuSpec(1, 1)
	pinned.AllowedMachines = []string{local.ID}
	pinned.RequirementReasons = map[string]string{"host": "data_residency: only the local queue host has the inputs"}
	next := submit(t, q, pinned)
	if got := check(t, q, local, assigned); got.Job != nil {
		t.Fatalf("over-budget ledger admitted another job: %s", got.Job.ID)
	}
	waiting, err := q.jobSnapshot(next.ID)
	if err != nil {
		t.Fatal(err)
	}
	if waiting.DiagnosticCode != "cpu_allowance" || waiting.Hold == nil ||
		!strings.Contains(waiting.Hold.Detail, "0 cores unreserved of 2 admitted") {
		t.Fatalf("queued status did not explain the measured CPU allowance: %+v", waiting.Hold)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if why := q.startPlacementPolicyRejection(q.s.Jobs[job.ID]); why != "" {
		t.Fatalf("a later measurement revoked an existing reservation: %s", why)
	}
}
