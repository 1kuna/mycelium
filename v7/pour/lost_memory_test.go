package pour

import (
	"math/rand/v2"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestLostMemoryKeepsAnOpeningBesideResidentWork(t *testing.T) {
	random := rand.New(rand.NewPCG(71, 25))
	for trial := range 80 {
		ram, guest := uint64(32+random.IntN(33)), uint64(0)
		resident, batch := uint64(random.IntN(21)), uint64(random.IntN(17))
		floor := uint64(16+random.IntN(90)) * gb
		if trial%2 == 1 {
			guest = 20 + uint64(random.IntN(30))
		}
		if trial == 0 {
			ram, resident, batch, floor = 32, 16, 10, 40*gb
		}
		m := box("worker", 12, ram, "linux")
		if guest != 0 {
			m.Inventory.Lanes = []contract.ExecutionLane{{Kind: m.Inventory.Kind, RAMPool: "guest", GuestRAM: 2 * gb}}
			m.Sample.Pools = append(m.Sample.Pools, contract.Pool{Name: "guest", CapacityBytes: guest * gb, FreeBytes: guest * gb})
		}
		service := work("service", time.Hour, 1, resident, "linux")
		service.v.Class = "interactive"
		finite := work("batch", time.Minute, 1, batch, "linux")
		job := lostMemoryJob(m, floor)
		for phase, active := range [][]*truth{nil, {service, finite}, {service}, nil} {
			w := newWorld(m)
			for _, live := range active {
				if live.ram == 0 {
					continue
				}
				live.on = &contract.RunningAttempt{
					Ref: contract.AttemptRef{Job: live.v.ID, Attempt: 1}, Machine: m.ID,
					Cores: 1, StartedAt: t0.Add(-time.Second), Class: live.v.Class,
					Expected: map[string]uint64{"ram": live.ram},
				}
				if guest != 0 {
					live.on.Expected["guest"] = live.ram
				}
				w.submit(live)
			}
			s := w.snapshot()
			if guest != 0 {
				pool := &s.Machines[0].Sample.Pools[1]
				for _, rd := range s.Machines[0].Sample.Attempts {
					rd.Footprint["guest"] = rd.Footprint["ram"]
					pool.FreeBytes -= min(pool.FreeBytes, rd.Footprint["guest"])
				}
			}
			running := len(s.Jobs)
			opening := func(floor uint64) (*route, time.Time, bool) {
				e := job.Estimates[contract.RouteKey{Machine: m.ID}]
				e.LostHost = floor
				job.Estimates[contract.RouteKey{Machine: m.ID}] = e
				s.Jobs = append(s.Jobs[:running], job)
				p := newPass(&s)
				r := p.route(p.jobs[job.ID], 0, p.machines[0])
				at, _, fits := p.opening(r, true)
				return r, at, fits
			}
			baseline, _, fits := opening(0)
			raised, at, stillFits := opening(floor)
			if fits && (!stillFits || raised.ram < baseline.ram) {
				t.Fatalf("trial %d phase %d, RAM %d guest %d service %d batch %d: baseline %d, raised %d, fits %t",
					trial, phase, ram, guest, resident, batch, baseline.ram, raised.ram, stillFits)
			}
			if trial == 0 {
				want := []uint64{32, 16, 16, 32}[phase] * gb
				if !stillFits || raised.ram != int64(want) || at.After(t0) != (phase == 1) {
					t.Fatalf("phase %d: want %d GiB, got %d bytes, opening %v", phase, want/gb, raised.ram, at)
				}
			}
		}
	}
}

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
