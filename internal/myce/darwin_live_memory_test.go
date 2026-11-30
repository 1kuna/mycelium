package myce

import (
	"math"
	"testing"
	"time"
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
