package pour

import (
	"testing"

	"mycelium/v7/contract"
)

func lostMemoryJob(shardable bool) contract.JobView {
	j := work("job", 0, 2, 8, "linux").v
	v := &j.Variants[0]
	v.Target.Platform, v.Cards, v.Shardable = "cuda", 1, shardable
	v.FirstRunHost, v.FirstRunDevice = 8*gb, 8*gb
	return j
}

func TestLostMemoryFitsEmptyRoute(t *testing.T) {
	for _, ram := range []uint64{8, 23, 60} {
		for _, card := range []uint64{8, 15, 24} {
			for _, floor := range []uint64{0, 10 * gb, 19 * gb, 40 * gb, ^uint64(0)} {
				for _, shardable := range []bool{false, true} {
					m := box("worker", 8, 64, "linux", gpu("a", "cuda", 32), gpu("b", "cuda", 32))
					m.Sample.Pools[0].FreeBytes = ram * gb
					m.Sample.Pools[1].FreeBytes, m.Sample.Pools[2].FreeBytes = card*gb, card*gb
					j := lostMemoryJob(shardable)
					j.Estimates = map[contract.RouteKey]contract.Estimate{{Machine: m.ID}: {
						PeakHost: 8 * gb, PeakCard: 8 * gb, HostSource: contract.MemoryDeclared, CardSource: contract.MemoryDeclared,
						LostHost: floor, LostCard: floor, Success: 1,
					}}
					p := planner{}
					plan := p.Plan(contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}, Jobs: []contract.JobView{j}})
					args := []any{ram, card, floor, shardable}
					if len(plan.Starts) != 1 {
						t.Fatalf("empty %d/%d GiB, floor %d bytes, shardable %t: no start: %v", append(args, plan.Reasons)...)
					}
					start := plan.Starts[0]
					width := uint64(1)
					if shardable && floor > card*gb {
						width = 2
					}
					wantRAM := max(8*gb, min(floor, ram*gb))
					wantCard := max(8*gb/width, min((max(1, floor)-1)/width+1, card*gb))
					if start.Expected["ram"] != wantRAM || len(start.Devices) != int(width) {
						t.Fatalf("empty %d/%d GiB, floor %d bytes, shardable %t: unexpected grant %+v", append(args, start)...)
					}
					for _, dev := range start.Devices {
						if start.Expected[dev] != wantCard {
							t.Fatalf("empty %d/%d GiB, floor %d bytes, shardable %t: got %+v, want %d bytes per card", append(args, start, wantCard)...)
						}
					}
					delivery := p.Delivery(t0, contract.Policy{}, m, []contract.JobView{j})
					if why, _ := delivery.Check(start); why != "" {
						t.Fatalf("empty %d/%d GiB, floor %d bytes, shardable %t: delivery refused %s", append(args, why)...)
					}
				}
			}
		}
	}
}

func TestLostMemoryPrefersFullOpeningWhenMachineReturns(t *testing.T) {
	small := box("a", 8, 32, "linux", gpu("card", "cuda", 16))
	small.Sample.Pools[1].FreeBytes = 15 * gb
	large := box("b", 8, 64, "linux", gpu("card", "cuda", 24))
	j := lostMemoryJob(false)
	j.Estimates = make(map[contract.RouteKey]contract.Estimate)
	for _, m := range []contract.MachineView{small, large} {
		j.Estimates[contract.RouteKey{Machine: m.ID}] = contract.Estimate{
			PeakHost: 8 * gb, PeakCard: 8 * gb, HostSource: contract.MemoryDeclared, CardSource: contract.MemoryDeclared,
			LostHost: 40 * gb, LostCard: 19 * gb, Success: 1,
		}
	}
	for _, tc := range []struct {
		machines []contract.MachineView
		id       string
		ram      uint64
		card     uint64
	}{
		{[]contract.MachineView{small}, small.ID, 32 * gb, 15 * gb},
		{[]contract.MachineView{small, large}, large.ID, 40 * gb, 19 * gb},
	} {
		plan := New().Plan(contract.Snapshot{Now: t0, Machines: tc.machines, Jobs: []contract.JobView{j}})
		if len(plan.Starts) != 1 || plan.Starts[0].Machine != tc.id || plan.Starts[0].Expected["ram"] != tc.ram ||
			plan.Starts[0].Expected["card"] != tc.card {
			t.Fatalf("want %s at %d/%d GiB, got starts %+v, reasons %v", tc.id, tc.ram/gb, tc.card/gb, plan.Starts, plan.Reasons)
		}
	}
}

func TestLostMemoryKeepsAllowedCardSet(t *testing.T) {
	m := box("worker", 8, 32, "linux", gpu("a", "cuda", 16), gpu("b", "cuda", 24), gpu("c", "cuda", 24))
	m.Sample.Pools[1].FreeBytes = 15 * gb
	m.Inventory.Devices[2].Fault = "fixture"
	j := lostMemoryJob(true)
	j.VerifiedOnly = true
	j.Estimates = map[contract.RouteKey]contract.Estimate{{Machine: m.ID}: {
		PeakHost: 8 * gb, PeakCard: 8 * gb, HostSource: contract.MemoryDeclared, CardSource: contract.MemoryDeclared,
		LostCard: 40 * gb, Success: 1,
		Comparisons: contract.Comparisons{
			{Devices: []string{"a"}, Matched: true},
			{Devices: []string{"b", "c"}, Matched: true},
		},
	}}
	plan := New().Plan(contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}, Jobs: []contract.JobView{j}})
	if len(plan.Starts) != 1 || len(plan.Starts[0].Devices) != 1 || plan.Starts[0].Expected["a"] != 15*gb {
		t.Fatalf("want one start on the permitted card at 15 GiB, got %+v, reasons %v", plan.Starts, plan.Reasons)
	}
}
