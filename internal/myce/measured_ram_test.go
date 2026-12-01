package myce

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"testing"
	"time"

	"mycelium/internal/planner"
)

func darwinRAMFixture(gib uint64) Machine {
	m := r5Machine(0)
	m.HostMemoryBudgetMeasured = false
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "darwin", "arm64"
	m.CapabilityProfile.SystemMemoryBytes = gib << 30
	m.Capabilities = append(m.Capabilities, measuredDarwinMemoryCapability)
	return m
}

func TestMeasuredDarwinAdmissionUsesWorkerSlackAndStartsAtFloor(t *testing.T) {
	q, clock := fixture(t)
	m := darwinRAMFixture(16)
	m.HostAvailableMemoryGB = 12
	j := submit(t, q, cpuSpec(1, 20))
	pool := r5RAM(16, 8)
	pool.KeepGB = 4 // A worker that has not received the updated reserve.
	pool.sum()
	m.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{pool}, stopForecast: true, sampleAge: 3 * time.Second}
	r, err := q.Checkin(Checkin{Machine: m, period: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if assignedJob(r) != nil {
		t.Fatal("an expired sample admitted work")
	}

	clock.Advance(time.Second)
	m.MemoryShadow.sampleAge = 0
	r, err = q.Checkin(Checkin{Machine: m, period: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	first := assignedJob(r)
	if first == nil || first.ID != j.ID || first.Memory == nil || !first.Memory.MeasuredRAM || first.Memory.RAM.ChargeGB != minimumHostMemoryGB {
		t.Fatalf("expected a floor-sized offer despite the authored hint: %+v", first)
	}
	owner := q.s.Machines[m.ID]
	if q.hostMemoryLedgers[m.ID] != nil || owner.HostMemory == nil || owner.HostMemory.MarginGB != darwinStopKeep(&m) {
		t.Fatalf("expected measured terms with one reserve and no charge ledger: %+v", owner.HostMemory)
	}
	q.refreshHostMemory()
	want := 12 - darwinStopKeep(&m) - minimumHostMemoryGB
	if math.Abs(owner.FreeHostMemoryGB-want) > 1e-9 {
		t.Fatalf("room after unreported offer = %.6f, want %.6f", owner.FreeHostMemoryGB, want)
	}
}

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

func TestMeasuredDarwinHoldUsesFreshFootprint(t *testing.T) {
	j := Job{Memory: &MemoryPools{RAM: memoryPoolEstimate{TypicalGB: 3, ChargeGB: 9}}}
	at := time.Unix(20, 0)
	sample := hostMemorySample{at: at, gb: 2, footprintGB: 2, peakGB: 4}
	commitment, hold := measuredRAMCommitment(&j, nil, sample, at)
	if commitment != 4 || hold != 2 {
		t.Fatalf("fresh footprint: commitment %.1f, hold %.1f", commitment, hold)
	}
	commitment, hold = measuredRAMCommitment(&j, nil, sample, at.Add(hostMemorySampleFreshFor))
	if commitment != 4 || hold != 4 {
		t.Fatalf("expired footprint: commitment %.1f, hold %.1f", commitment, hold)
	}
}

func TestMeasuredLinuxCPUUsesSharedLiveRAM(t *testing.T) {
	q, clock := fixture(t)
	m := r5Machine(0)
	m.HostMemoryBudgetMeasured = false
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "linux", "amd64"
	m.Capabilities = append(m.Capabilities, measuredLinuxRAMCapability)
	m.MemoryContainment = &MemoryContainment{State: "available"}
	m.GPU = "xpu"
	m.CapabilityProfile.Accelerators = []AcceleratorProfile{{Type: "xpu", MemoryBytes: 16 << 30}}
	m.Devices = []MachineDevice{{ID: "0", Platform: "xpu", Identity: "card", Selector: "0", TotalMemoryGB: 16, BudgetGB: 16, FreeMemoryGB: 16, MemoryMeasured: true}}
	keep := linuxCPUStopKeep(&m)
	m.HostAvailableMemoryGB = 10 + keep
	cpu := submit(t, q, cpuSpec(1, 20))
	worker := Worker{Machine: m, HostMemoryReserveGB: 2}
	var sampler workerMemoryShadow
	heartbeat := Checkin{Machine: m, period: time.Second}
	heartbeat.Machine.MemoryShadow = sampler.sample(worker, &m, m.HostAvailableMemoryGB, nil, nil, clock.Now())
	heartbeat.Machine.MemoryShadow.stopForecast = true
	reply, err := q.Checkin(heartbeat)
	if err != nil {
		t.Fatal(err)
	}
	first := assignedJob(reply)
	if first == nil || first.ID != cpu.ID || first.Memory == nil || !first.Memory.MeasuredRAM || first.Memory.RAM.ChargeGB != minimumHostMemoryGB {
		t.Fatalf("expected the CPU offer at its floor: offer=%+v, CPU hold=%+v", first, job(t, q, cpu.ID).Hold)
	}
	owner := q.s.Machines[m.ID]
	if q.hostMemoryLedgers[m.ID] != nil || owner.HostMemory == nil || owner.HostMemory.MarginGB != keep {
		t.Fatalf("expected measured RAM without the queue ledger: %+v", owner.HostMemory)
	}
	// Test the effect of an issued CPU offer, independent of placement order.
	clock.Advance(time.Millisecond)
	gpu := submit(t, q, Spec{Name: "gpu", Project: "cpu-project", Run: RunSpec{Command: []string{"echo", "done"}}, Needs: ResourceNeeds{
		Platform: Platform{Required: []string{"xpu"}}, MinHostMemoryGB: 10,
	}})
	q.refreshHostMemory()
	if got := owner.FreeHostMemoryGB; math.Abs(got-(10-minimumHostMemoryGB)) > 1e-9 {
		t.Fatalf("unreported CPU floor was not deducted from shared room: %.6f", got)
	}
	snapshot, _ := q.buildPlacement([]*Machine{owner}, make(map[plannerRoute]plannerOffer))
	plan := planner.Place(snapshot, clock)
	if wait := plan.Waiting[gpu.ID]; len(plan.Starts) != 0 || wait.Kind != planner.WaitingForMemory || wait.Pool != "ram" {
		t.Fatalf("expected the pending CPU offer to fence the accelerator's RAM: %+v", plan)
	}
}

func TestMeasuredLinuxRAMKeepsLegacyAcceleratorCommitment(t *testing.T) {
	m := r5Machine(32)
	m.CapabilityProfile.OS = "linux"
	m.Capabilities = append(m.Capabilities, measuredLinuxRAMCapability)
	m.MemoryContainment = &MemoryContainment{State: "available"}
	m.GPU = "xpu"
	m.Devices = []MachineDevice{{ID: "0", Platform: "xpu", Identity: "card", Selector: "0", TotalMemoryGB: 16, BudgetGB: 16, FreeMemoryGB: 16}}
	at := time.Unix(20, 0)
	cpu := Job{ID: "cpu", Spec: cpuSpec(1, 20), Memory: &MemoryPools{MeasuredRAM: true, RAM: memoryPoolEstimate{TypicalGB: 2, ChargeGB: 2}}}
	gpu := Job{ID: "gpu", AllocatedDevices: []string{"0"}, Memory: &MemoryPools{RAM: memoryPoolEstimate{TypicalGB: 1, ChargeGB: 6}}}
	worker := Worker{
		Machine: m, HostMemoryReserveGB: 2,
		hostMemorySamples: map[attemptKey]hostMemorySample{jobKey(cpu): {at: at, gb: 1, footprintGB: 1, peakGB: 1}},
	}
	var sampler workerMemoryShadow
	sampler.sample(worker, &m, 10, []Job{cpu, gpu}, nil, at)
	pool := sampler.sample(worker, &m, 10, []Job{cpu, gpu}, nil, at.Add(time.Millisecond)).Pools[0]
	if pool.SlackGB == nil || *pool.SlackGB != 1 || pool.HeldGB != 7 || pool.CommitmentGB != 8 {
		t.Fatalf("expected one live pool with both holds: %+v", pool)
	}
	if pool.Attempts[1].FootprintGB != nil || *pool.Attempts[1].HoldGB != 6 {
		t.Fatalf("missing GPU telemetry must keep its full legacy hold: %+v", pool.Attempts[1])
	}
	if pool.ForecastFreeGB != nil {
		t.Fatal("missing GPU telemetry cannot establish a RAM growth forecast")
	}
}
