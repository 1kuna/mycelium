package myce

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"testing"
	"time"
)

// #2625 review 4: a macOS host takes one unmeasured job at a time. The next
// starts once the previous one has a memory sample; measured work co-runs on
// free memory. The worker's launch check still keeps the stop reserve.
func TestMeasuredDarwinColdAttemptsStartOneAtATime(t *testing.T) {
	q, clock := fixture(t)
	m := darwinRAMFixture(24)
	m.GPU = "metal"
	m.CapabilityProfile.MemoryLayout = "unified"
	m.CapabilityProfile.Accelerators = []AcceleratorProfile{{Type: "metal", MemoryBytes: 24 << 30}}
	m.Devices = []MachineDevice{{ID: "0", Platform: "metal", Identity: "fixture", Selector: "0", UnifiedMemory: true,
		MemoryMeasured: true, MemoryMode: "unified", TotalMemoryGB: 24, BudgetGB: 18, FreeMemoryGB: 18}}
	keep := darwinStopKeep(&m)
	m.HostAvailableMemoryGB = 18
	pool := r5RAM(24-keep, m.HostAvailableMemoryGB-keep)
	pool.KeepGB = keep
	r5Check(t, q, m, pool)
	metal := func(name string) Spec {
		s := cpuSpec(1, 0)
		s.Name, s.Needs.Memory = name, "auto"
		s.Needs.Platform = Platform{Required: []string{"metal"}}
		return s
	}
	for i := range 3 {
		submit(t, q, metal(fmt.Sprintf("cold-%d", i)))
		clock.Advance(time.Millisecond)
	}
	reply := r5Check(t, q, m, pool)
	if len(reply.Attempts) != 1 {
		t.Fatalf("expected one unmeasured start per pull: %+v", reply.Attempts)
	}
	first := *reply.Attempts[0].Job
	if first.Memory.RAM.ChargeGB != minimumHostMemoryGB {
		t.Fatalf("cold attempt was not sized at its floor: %+v", first.Memory.RAM)
	}
	if err := q.Started(result(&first, false)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	if got := assignedJob(r5Check(t, q, m, pool, &first)); got != nil {
		t.Fatalf("second unmeasured job %s started before the first had a sample", got.ID)
	}
	sampled := pool
	sampled.Attempts = []MemoryShadowAttempt{{ID: first.ID, Attempt: first.Attempt, ExpectedGB: minimumHostMemoryGB, FootprintGB: shadowGB(2), HighWaterGB: 2}}
	clock.Advance(time.Second)
	second := assignedJob(r5Check(t, q, m, sampled, &first))
	if second == nil || second.ID == first.ID {
		t.Fatalf("the next unmeasured job did not start after a sample: %+v", second)
	}

	// Measured work isn't limited: two runs with comparable peaks start together.
	q2, clock2 := fixture(t)
	r5Check(t, q2, m, pool)
	for i := range 2 {
		s := metal(fmt.Sprintf("measured-%d", i))
		target := m.Devices[0].machine(m)
		q2.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: s}, &target), 1)
		submit(t, q2, s)
		clock2.Advance(time.Millisecond)
	}
	if got := r5Check(t, q2, m, pool).Attempts; len(got) != 2 {
		t.Fatalf("measured jobs did not co-run: %d offers, first %+v", len(got), got[0].Job.Memory.RAM)
	}

	free := m.HostAvailableMemoryGB
	rt := &modelRuntime{machine: m.ID, memoryMachine: m, poolHostMemorySource: func(context.Context) (float64, error) {
		return free, nil
	}, batchSupervisors: map[attemptKey]*attemptSupervisor{jobKey(first): {job: first}, jobKey(*second): {job: *second}}}
	launch := HostLaunch{Machine: m.ID, Session: m.Session, Kind: "batch", Key: second.ID, Attempt: fmt.Sprint(second.Attempt)}
	if err := rt.checkBatchLaunchMemory(t.Context(), launch); err != nil {
		t.Fatal(err)
	}
	free = second.Memory.KeepGB
	if err := rt.checkBatchLaunchMemory(t.Context(), launch); err == nil {
		t.Fatal("launch bypassed the stop reserve")
	}
}

func TestMeasuredDarwinDedicatedSolitaryMemoryScenario(t *testing.T) {
	q, clock := fixture(t)
	m := darwinRAMFixture(16)
	const idleMedian, idlePeak = 4.423248291015625, 7.73687744140625
	m.hostMemoryIdleBurstGB = idleMemoryBurst(ExternalMemoryWindow{P50GB: idleMedian, MaxGB: idlePeak}, hostRoleNode)
	const stopTerm = 5.40 * (0.200 + 0.918)
	oldKeep := stopTerm + m.hostMemoryIdleBurstGB
	keep := q.pooledKeep(&m)
	if math.Abs(keep-stopTerm) > 1e-9 || math.Abs(oldKeep-9.350829150390624) > 1e-9 {
		t.Fatalf("measured reserve = %.6f, old padded reserve = %.6f", keep, oldKeep)
	}
	m.hostMemoryIdleBurstGB = 7
	if got := q.pooledKeep(&m); got != 7 {
		t.Fatalf("larger measured idle burst should set the single margin: %.6f", got)
	}
	m.hostMemoryIdleBurstGB = oldKeep - stopTerm
	m.HostAvailableMemoryGB = 16 - idlePeak
	pool := r5RAM(16-keep, m.HostAvailableMemoryGB-keep)
	pool.KeepGB = keep
	j := submit(t, q, cpuSpec(1, 0))
	run := r5Start(t, q, r5Check(t, q, m, pool), j.ID)

	for _, tc := range []struct{ raw, footprint, projectedLoss float64 }{
		{11.486297607421875, 0.3910866975784302, 4.62418992958389},
		{9.636962890625, 0.9884218871593475, 1.284952797481555},
		{16 - idlePeak - 1.5, 1.5, 1.284952797481555},
	} {
		clock.Advance(time.Second)
		m.HostAvailableMemoryGB = tc.raw
		pool.FreeGB = shadowGB(tc.raw - keep)
		pool.ForecastFreeGB = shadowGB(tc.raw - keep - tc.projectedLoss)
		pool.Attempts = []MemoryShadowAttempt{{ID: run.ID, Attempt: run.Attempt, ExpectedGB: minimumHostMemoryGB,
			FootprintGB: shadowGB(tc.footprint), HighWaterGB: tc.footprint}}
		r5Check(t, q, m, pool, run)
		requireState(t, q, run.ID, "running")
	}
	if runtime.GOOS == "darwin" {
		w := Worker{Machine: m, custodianMemoryStop: true, hostRawMemorySource: func(context.Context) (float64, error) {
			return m.HostAvailableMemoryGB, nil
		}}
		stop := w.immediateRAMStop(*run)
		if stop.free == nil || math.Abs(stop.keep-keep) > 1e-9 || stop.expected != minimumHostMemoryGB ||
			m.HostAvailableMemoryGB <= stop.keep || m.HostAvailableMemoryGB >= oldKeep {
			t.Fatalf("last physical sample %.6f: old keep %.6f, native guard %+v", m.HostAvailableMemoryGB, oldKeep, stop)
		}
	}
	r5Clean(t, q, run, memoryRunPool{PeakGB: 1.5, Complete: true}, memoryRunPool{})
	requireState(t, q, run.ID, "succeeded")

	// A fresh physical shortage must still stop a solitary job.
	s := cpuSpec(1, 0)
	s.Name = "physical-shortage"
	j = submit(t, q, s)
	pool.Attempts, pool.ForecastFreeGB = nil, nil
	clock.Advance(time.Second)
	run = r5Start(t, q, r5Check(t, q, m, pool), j.ID)
	clock.Advance(time.Second)
	pool.FreeGB = shadowGB(-0.25)
	pool.Attempts = []MemoryShadowAttempt{{ID: run.ID, Attempt: run.Attempt, ExpectedGB: minimumHostMemoryGB,
		FootprintGB: shadowGB(2), HighWaterGB: 2}}
	r5Check(t, q, m, pool, run)
	got := job(t, q, run.ID)
	stop := priorityStop(got)
	if got.State != "stopping" || stop == nil || stop.MemoryPool == nil || stop.MemoryPool.Trigger != "below_reserve" {
		t.Fatalf("physical shortage was ignored: %s, %+v", got.State, stop)
	}
}

func darwinRAMFixture(gib uint64) Machine {
	m := r5Machine(0)
	m.HostMemoryBudgetMeasured = false
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "darwin", "arm64"
	m.CapabilityProfile.SystemMemoryBytes = gib << 30
	m.Capabilities = append(m.Capabilities, measuredDarwinMemoryCapability)
	return m
}
