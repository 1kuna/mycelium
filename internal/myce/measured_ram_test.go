package myce

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"testing"
	"time"
)

func TestMeasuredDarwinColdAttemptsKeepExactRAMCustody(t *testing.T) {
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
	jobs := make(map[string]*Job)
	for i := range 3 {
		s := cpuSpec(1, 0)
		s.Name, s.Needs.Memory = fmt.Sprintf("cold-%d", i), "auto"
		s.Needs.Platform = Platform{Required: []string{"metal"}}
		j := submit(t, q, s)
		jobs[j.ID] = j
		clock.Advance(time.Millisecond)
	}
	reply := r5Check(t, q, m, pool)
	first := assignedJob(reply)
	if len(reply.Attempts) != 1 || first == nil || len(first.AllocatedDevices) != 1 || !first.Memory.RAM.Alone ||
		first.Memory.RAM.ChargeGB != minimumHostMemoryGB {
		t.Fatalf("expected one exclusive floor-sized offer among three: %+v", reply.Attempts)
	}
	if err := q.Started(result(first, false)); err != nil {
		t.Fatal(err)
	}
	delete(jobs, first.ID)
	pool.FreeGB = shadowGB(m.HostAvailableMemoryGB - keep - 4.34)
	pool.Attempts = []MemoryShadowAttempt{{ID: first.ID, Attempt: first.Attempt, FootprintGB: shadowGB(4.34), ExpectedGB: minimumHostMemoryGB}}
	clock.Advance(time.Second)
	if got := assignedJob(r5Check(t, q, m, pool, first)); got != nil {
		t.Fatalf("offered a second cold attempt beside a running peer: %s", got.ID)
	}
	pending := result(first, true)
	pending.ReleasePending = true
	if err := q.Complete(pending); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	if got := assignedJob(r5Check(t, q, m, pool)); got != nil {
		t.Fatalf("a sampled but unreleased peer lost custody: %s", got.ID)
	}
	pending.ReleaseOnly, pending.ReleasePending = true, false
	if err := q.Complete(pending); err != nil {
		t.Fatal(err)
	}
	pool.Attempts, pool.FreeGB = nil, shadowGB(m.HostAvailableMemoryGB-keep)
	clock.Advance(time.Second)
	second := assignedJob(r5Check(t, q, m, pool))
	if second == nil || jobs[second.ID] == nil {
		t.Fatalf("exact release did not allow the next probe: %+v", second)
	}

	// Use pre-upgrade floor offers to exercise the worker's final launch
	// gate independently of the queue refusing co-admission.
	legacy := *first
	legacyPools := *first.Memory
	legacyPools.RAM.Alone = false
	legacy.Memory = &legacyPools
	legacy.State = "stopping"
	older := &attemptSupervisor{job: legacy}
	older.stopping.Store(true)
	third := *second
	third.ID = "third-fixture"
	thirdPeer := &attemptSupervisor{job: third}
	free := m.HostAvailableMemoryGB
	rt := &modelRuntime{machine: m.ID, memoryMachine: m, poolHostMemorySource: func(context.Context) (float64, error) {
		return free, nil
	}, batchSupervisors: map[attemptKey]*attemptSupervisor{
		jobKey(legacy): older, jobKey(*second): {job: *second}, jobKey(third): thirdPeer,
	}}
	launch := HostLaunch{Machine: m.ID, Session: m.Session, Kind: "batch", Key: second.ID, Attempt: fmt.Sprint(second.Attempt)}
	if err := rt.checkBatchLaunchMemory(t.Context(), launch); err == nil {
		t.Fatal("launch admitted three overlapping probes")
	}
	thirdPeer.admissionReleased.Store(true)
	if err := rt.checkBatchLaunchMemory(t.Context(), launch); err == nil {
		t.Fatal("launch ignored an unreleased old floor attempt")
	}
	older.admissionReleased.Store(true)
	if err := rt.checkBatchLaunchMemory(t.Context(), launch); err != nil {
		t.Fatal(err)
	}
	free = second.Memory.KeepGB
	if err := rt.checkBatchLaunchMemory(t.Context(), launch); err == nil {
		t.Fatal("exclusive launch bypassed physical headroom")
	}

	if err := q.Started(result(second, false)); err != nil {
		t.Fatal(err)
	}
	r5Clean(t, q, second, memoryRunPool{PeakGB: 4.64, Complete: true}, memoryRunPool{})
	delete(jobs, second.ID)
	clock.Advance(time.Second)
	last := assignedJob(r5Check(t, q, m, pool))
	if last == nil || jobs[last.ID] == nil || !last.Memory.RAM.Alone {
		t.Fatalf("expected the last cold probe: %+v", last)
	}
	if err := q.Started(result(last, false)); err != nil {
		t.Fatal(err)
	}
	r5Clean(t, q, last, memoryRunPool{PeakGB: 5.72, Complete: true}, memoryRunPool{})
	for _, run := range []*Job{second, last} {
		s := cpuSpec(1, 0)
		s.Name, s.Needs.Memory = run.Spec.Name, "auto"
		s.Needs.Platform = Platform{Required: []string{"metal"}}
		submit(t, q, s)
	}
	clock.Advance(time.Second)
	if got := r5Check(t, q, m, pool).Attempts; len(got) != 2 {
		t.Fatalf("comparable measurements did not let both attempts share: %+v", got)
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
