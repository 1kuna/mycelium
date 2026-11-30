package myce

import (
	"math"
	"testing"
	"time"
)

func TestMemoryShadowSampler(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	for _, tc := range []struct {
		platform  string
		ram, card *float64
	}{{shadowLinuxCPU, shadowGB(3), nil}, {shadowLinuxDiscrete, shadowGB(4), shadowGB(5)}, {shadowLinuxUnified, shadowGB(8), nil}, {shadowDarwin, shadowGB(3), nil}} {
		ram, card := shadowFootprint(tc.platform, shadowMemoryCounters{shadowGB(3), shadowGB(5), shadowGB(1)})
		equal := func(a, b *float64) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
		if !equal(ram, tc.ram) || !equal(card, tc.card) {
			t.Fatalf("incorrect %s footprint", tc.platform)
		}
	}
	ram, card := shadowFootprint(shadowLinuxDiscrete, shadowMemoryCounters{host: shadowGB(3), device: shadowGB(5)})
	if ram != nil || card == nil || *card != 5 {
		t.Fatal("missing driver counter contaminated other pools")
	}
	sampler := shadowFootprintSampler{platform: shadowLinuxUnified}
	first := clock.Now()
	sampler.observe(first, shadowGB(2), &hostMemorySample{gb: 4, at: first}, attemptMemorySamplePeriod)
	clock.Advance(time.Second)
	sampler.observe(clock.Now(), shadowGB(3), &hostMemorySample{gb: 4, at: first}, attemptMemorySamplePeriod)
	clock.Advance(4 * time.Second)
	sampler.observe(clock.Now(), shadowGB(3), &hostMemorySample{gb: 10, at: clock.Now()}, attemptMemorySamplePeriod)
	r := sampler.state.Load()
	if r.RAM.GB != 13 || r.RAM.PeakGB != 13 || math.Abs(r.RAM.Fastest-1.4) > 1e-9 || !r.Card.At.IsZero() {
		t.Fatalf("unexpected paired reading %+v", r)
	}
	clock.Advance(deviceMemorySampleFreshFor)
	sampler.observe(clock.Now(), shadowGB(3), nil, attemptMemorySamplePeriod)
	if r := sampler.state.Load(); !r.RAM.At.IsZero() || r.RAM.PeakGB != 13 || r.RAM.Fastest != 1.4 {
		t.Fatalf("missing device reading renewed RAM evidence %+v", r)
	}
}

func TestMemoryShadowCreditsOnlySettledCleanRAMGrowth(t *testing.T) {
	const reaction = 11
	for _, tc := range []struct {
		name   string
		change func(*Machine, *MemoryPools, *MemoryShadowAttempt, *float64)
	}{
		{name: "clean comparable peak"},
		{name: "typed hint", change: func(_ *Machine, p *MemoryPools, _ *MemoryShadowAttempt, _ *float64) {
			p.RAM.Evidence = memoryEstimateEvidence{Level: "hint"}
		}},
		{name: "bounded high-water only", change: func(_ *Machine, p *MemoryPools, _ *MemoryShadowAttempt, _ *float64) {
			p.RAM.Evidence.Runs = 0
		}},
		{name: "pressure raise", change: func(_ *Machine, p *MemoryPools, _ *MemoryShadowAttempt, _ *float64) {
			p.RAM.Evidence.Level = "raised"
		}},
		{name: "exclusive retry", change: func(_ *Machine, p *MemoryPools, _ *MemoryShadowAttempt, _ *float64) {
			p.RAM.Alone = true
		}},
		{name: "hard minimum", change: func(_ *Machine, p *MemoryPools, _ *MemoryShadowAttempt, _ *float64) {
			p.MinimumGB = 4
		}},
		{name: "no contained slice", change: func(m *Machine, _ *MemoryPools, _ *MemoryShadowAttempt, _ *float64) {
			m.MemoryContainment = nil
		}},
		{name: "unqualified accelerator host", change: func(m *Machine, _ *MemoryPools, _ *MemoryShadowAttempt, _ *float64) {
			m.Devices = []MachineDevice{{ID: "card", Platform: "xpu"}}
		}},
		{name: "no fresh footprint", change: func(_ *Machine, _ *MemoryPools, a *MemoryShadowAttempt, _ *float64) {
			a.FootprintGB = nil
		}},
		{name: "recent growth", change: func(_ *Machine, _ *MemoryPools, _ *MemoryShadowAttempt, quiet *float64) {
			*quiet = reaction - 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Machine{GPU: "cpu", HostMemoryBudgetGB: 16, MemoryContainment: &MemoryContainment{State: "available"}}
			pools := MemoryPools{RAM: memoryPoolEstimate{TypicalGB: 4, ChargeGB: 4, Learned: true, Evidence: memoryEstimateEvidence{Level: "exact", Runs: 3}}}
			a := MemoryShadowAttempt{ExpectedGB: 4, HighWaterGB: 2, FootprintGB: shadowGB(1)}
			quiet := float64(reaction)
			if tc.change != nil {
				tc.change(&m, &pools, &a, &quiet)
			}
			a.Lent = shadowRAMLendable(&m, &pools, shadowLinuxCPU, a, quiet, reaction)
			p := MemoryShadowPool{Name: "ram", CapacityGB: 16, FreeGB: shadowGB(12), Attempts: []MemoryShadowAttempt{a}}
			p.sum()
			if want := tc.change == nil; a.Lent != want {
				t.Fatalf("lendable = %t, want %t", a.Lent, want)
			}
			if a.Lent && *p.SlackGB != 11 {
				t.Fatalf("projected room with clean peak = %v GiB, want 11", *p.SlackGB)
			}
		})
	}
}
