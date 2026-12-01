package myce

import (
	"math"
	"testing"
	"time"

	"mycelium/internal/planner"
)

func TestMeasuredDarwinAdmissionUsesWorkerSlackAndStartsAtFloor(t *testing.T) {
	q, clock := fixture(t)
	m := r5Machine(0)
	m.HostMemoryBudgetMeasured = false
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "darwin", "arm64"
	m.CapabilityProfile.SystemMemoryBytes = 16 << 30
	m.Capabilities = append(m.Capabilities, measuredDarwinMemoryCapability)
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
	snapshot, _ := q.projectPlacement([]*Machine{owner}, make(map[plannerRoute]plannerOffer))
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
