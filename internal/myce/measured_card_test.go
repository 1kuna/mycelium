package myce

import (
	"math"
	"testing"
	"time"
)

func TestMeasuredCardOfferRequiresXPU(t *testing.T) {
	p := MemoryPools{MeasuredRAM: true, Card: &memoryPoolEstimate{TypicalGB: 1}}
	if measuredCardOffer(p, "fake") || !measuredCardOffer(p, "xpu") {
		t.Fatal("measured host RAM must use the live card probe only on XPU")
	}
}

func TestMeasuredXPUOfferUsesLiveCardSlackAndStartsAtFloor(t *testing.T) {
	q, clock := fixture(t)
	m := r5Machine(0)
	m.HostMemoryBudgetMeasured = false
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "linux", "amd64"
	m.Capabilities = append(m.Capabilities, measuredLinuxRAMCapability, measuredXPUCardCapability)
	m.MemoryContainment = &MemoryContainment{State: "available"}
	m.GPU = "xpu"
	m.CapabilityProfile.Accelerators = []AcceleratorProfile{{Type: "xpu", MemoryBytes: 32 << 30}}
	m.Devices = []MachineDevice{{ID: "0", Platform: "xpu", Identity: "card", Selector: "0",
		TotalMemoryGB: 32, BudgetGB: 32, FreeMemoryGB: 12, MemoryMeasured: true}}
	keep, cardKeep := linuxCPUStopKeep(&m), cardStopKeep("xpu")
	m.HostAvailableMemoryGB = 10 + keep
	ram := r5RAM(32, 10)
	ram.KeepGB = keep
	ram.sum()
	cardFree := 12 - cardKeep
	card := MemoryShadowPool{Name: "card/0", CapacityGB: 32, KeepGB: cardKeep, FreeGB: &cardFree}
	card.sum()
	m.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{ram, card}, stopForecast: true, sampleAge: 3 * time.Second}
	n := ResourceNeeds{
		Platform: Platform{Required: []string{"xpu"}}, HostMemoryGB: 25, MemoryGB: 30,
		MinHostMemoryGB: 0.25, MinDeviceMemoryGB: 0.5,
	}
	j := submit(t, q, Spec{Name: "cold-xpu", Project: "xpu-project", Run: RunSpec{Command: []string{"echo", "done"}}, Needs: n})
	r, err := q.Checkin(Checkin{Machine: m, period: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if assignedJob(r) != nil {
		t.Fatal("expired card sample admitted work")
	}
	clock.Advance(time.Second)
	m.MemoryShadow.sampleAge = 0
	r, err = q.Checkin(Checkin{Machine: m, period: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	first := assignedJob(r)
	if first == nil || first.ID != j.ID || first.Memory == nil || !measuredCardOffer(*first.Memory, m.GPU) {
		t.Fatalf("expected a measured XPU offer, job hold %+v", job(t, q, j.ID).Hold)
	}
	p := first.Memory
	if p.RAM.TypicalGB != 0.25 || p.Card.TypicalGB != 0.5 || !p.Card.Alone {
		t.Fatalf("expected both floors and exclusive cold custody, got %+v, %+v", p.RAM, p.Card)
	}
	owner := q.s.Machines[m.ID]
	targets := q.machineTargets(owner)
	if got := targets[1].FreeMemoryGB; math.Abs(got-(cardFree-0.5)) > 1e-9 {
		t.Fatalf("room after unreported offer = %.6f, want %.6f", got, cardFree-0.5)
	}
}

func TestMeasuredXPUGroupSharesOnTheCardWithSlack(t *testing.T) {
	q, clock := fixture(t)
	m := r5Machine(0)
	m.HostMemoryBudgetMeasured = false
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "linux", "amd64"
	m.Capabilities = append(m.Capabilities, measuredLinuxRAMCapability, measuredXPUCardCapability, measuredXPUGroupCapability)
	m.MemoryContainment = &MemoryContainment{State: "available"}
	m.GPU = "xpu"
	m.CapabilityProfile.Accelerators = []AcceleratorProfile{
		{Type: "xpu", MemoryBytes: 32 << 30}, {Type: "xpu", MemoryBytes: 32 << 30},
	}
	m.Devices = []MachineDevice{
		{ID: "0", Platform: "xpu", Identity: "card-a", Selector: "0", TotalMemoryGB: 32, BudgetGB: 32, FreeMemoryGB: 32, MemoryMeasured: true},
		{ID: "1", Platform: "xpu", Identity: "card-b", Selector: "1", TotalMemoryGB: 32, BudgetGB: 32, FreeMemoryGB: 32, MemoryMeasured: true},
	}
	ramKeep, deviceKeep := linuxCPUStopKeep(&m), cardStopKeep("xpu")
	m.HostAvailableMemoryGB = 30 + ramKeep
	makePool := func(name string, keep, free float64, attempts ...MemoryShadowAttempt) MemoryShadowPool {
		pool := MemoryShadowPool{Name: name, CapacityGB: 32, KeepGB: keep, FreeGB: shadowGB(free), Attempts: attempts}
		pool.sum()
		return pool
	}
	m.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{
		makePool("ram", ramKeep, 30), makePool("card/0", deviceKeep, 32-deviceKeep), makePool("card/1", deviceKeep, 32-deviceKeep),
	}, stopForecast: true}
	machineCheck(t, q, m)
	spec := func(name string, minimum float64) Spec {
		return Spec{Name: name, Project: "group", Run: RunSpec{Command: []string{"echo", name}}, Needs: ResourceNeeds{
			Platform: Platform{Required: []string{"xpu"}}, MinHostMemoryGB: 0.25, MinDeviceMemoryGB: minimum,
		}}
	}
	seed := func(j *Job, target *Machine, peak float64) {
		t.Helper()
		key := pooledEvidenceKey(j, target)
		key.Pool = "card"
		if err := q.update(func() error {
			q.stagedMemoryEvidence().observeExpected(key, peak)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	groupJob := submit(t, q, spec("wide", 34))
	owner := q.s.Machines[m.ID]
	seed(groupJob, allocationMachine(owner, []string{"0", "1"}), 18)
	group := r5Start(t, q, machineCheck(t, q, m), groupJob.ID)
	if len(group.AllocatedDevices) != 2 || group.Memory == nil || !measuredCardOffer(*group.Memory, m.GPU) || !sharesDevice(group, m.GPU) {
		t.Fatalf("expected a measured two-card holder, got %v, %+v", group.AllocatedDevices, group.Memory)
	}

	small := submit(t, q, spec("small", 4))
	seed(small, allocationMachine(owner, []string{"1"}), 4)
	clock.Advance(time.Second)
	attempt := func(expected, resident float64) MemoryShadowAttempt {
		return MemoryShadowAttempt{ID: group.ID, Attempt: group.Attempt, ExpectedGB: expected,
			FootprintGB: shadowGB(resident), HighWaterGB: resident}
	}
	m.MemoryShadow.Pools = []MemoryShadowPool{
		makePool("ram", ramKeep, 29, attempt(1, 1)),
		makePool("card/0", deviceKeep, 32-22-deviceKeep, attempt(18, 22)),
		makePool("card/1", deviceKeep, 32-3-deviceKeep, attempt(18, 3)),
	}
	reply := machineCheck(t, q, m, group)
	next := assignedJob(reply)
	if next == nil || next.ID != small.ID || len(next.AllocatedDevices) != 1 || next.AllocatedDevices[0] != "1" {
		t.Fatalf("expected the small job beside the group on card 1, hold %+v", job(t, q, small.ID).Hold)
	}
}
