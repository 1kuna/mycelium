package myce

import (
	"math"
	"testing"
	"time"
)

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
	if first == nil || first.ID != j.ID || first.Memory == nil || !measuredCardOffer(*first.Memory) {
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
