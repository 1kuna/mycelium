package pour

import (
	"testing"

	"mycelium/v7/contract"
)

func lostMemoryJob(m contract.MachineView, floor uint64) contract.JobView {
	j := work("job", 0, 2, 8, "linux").v
	v := &j.Variants[0]
	v.FirstRunHost = 8 * gb
	if len(m.Inventory.Devices) > 0 {
		v.Target.Platform, v.Cards = "cuda", 1
	}
	j.Estimates = map[contract.RouteKey]contract.Estimate{{Machine: m.ID}: {
		PeakHost: 8 * gb, HostSource: contract.MemoryDeclared, LostHost: floor, Success: 1,
	}}
	return j
}

func TestLostMemoryFitsEmptyRoute(t *testing.T) {
	for _, unified := range []bool{false, true} {
		var devices []contract.Device
		if unified {
			card := gpu("card", "cuda", 64)
			card.Unified = true
			devices = append(devices, card)
		}
		for _, ram := range []uint64{8, 23, 60} {
			m := box("worker", 8, 64, "linux", devices...)
			if unified {
				m.Inventory.Kind.MemoryLayout = "unified"
			}
			m.Sample.Pools[0].ReserveBytes = 4 * gb
			m.Sample.Pools[0].FreeBytes = (ram + 4) * gb
			for _, floor := range []uint64{0, 10 * gb, 19 * gb, 40 * gb, ^uint64(0)} {
				j := lostMemoryJob(m, floor)
				p := planner{}
				plan := p.Plan(contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}, Jobs: []contract.JobView{j}})
				want := max(8*gb, min(floor, ram*gb))
				if len(plan.Starts) != 1 || plan.Starts[0].Expected["ram"] != want {
					t.Fatalf("unified %t, empty %d GiB, floor %d bytes: want %d bytes, got %+v, reasons %v",
						unified, ram, floor, want, plan.Starts, plan.Reasons)
				}
				delivery := p.Delivery(t0, contract.Policy{}, m, []contract.JobView{j})
				if why, _ := delivery.Check(plan.Starts[0]); why != "" {
					t.Fatalf("unified %t, empty %d GiB, floor %d bytes: delivery refused %s", unified, ram, floor, why)
				}
			}
		}
	}
}

func TestLostMemoryPrefersFullOpeningWhenMachineReturns(t *testing.T) {
	small := box("a", 8, 32, "linux")
	large := box("b", 8, 64, "linux")
	j := lostMemoryJob(small, 40*gb)
	j.Estimates[contract.RouteKey{Machine: large.ID}] = j.Estimates[contract.RouteKey{Machine: small.ID}]
	for _, tc := range []struct {
		machines []contract.MachineView
		id       string
		ram      uint64
	}{
		{[]contract.MachineView{small}, small.ID, 32 * gb},
		{[]contract.MachineView{small, large}, large.ID, 40 * gb},
	} {
		plan := New().Plan(contract.Snapshot{Now: t0, Machines: tc.machines, Jobs: []contract.JobView{j}})
		if len(plan.Starts) != 1 || plan.Starts[0].Machine != tc.id || plan.Starts[0].Expected["ram"] != tc.ram {
			t.Fatalf("want %s at %d GiB, got starts %+v, reasons %v", tc.id, tc.ram/gb, plan.Starts, plan.Reasons)
		}
	}
}
