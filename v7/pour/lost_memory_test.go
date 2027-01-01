package pour

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestLostGPUOverRAMSeparatesBatchInPlanAndDelivery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		marked  int
		unified bool
		source  contract.MemorySource
		want    int
	}{
		{"unmarked", 0, true, contract.MemoryDeclared, 3},
		{"one marked", 1, true, contract.MemoryDeclared, 1},
		{"all marked", 3, true, contract.MemoryDeclared, 1},
		{"doubled quote", 3, true, contract.MemoryDoubled, 1},
		{"discrete", 3, false, contract.MemoryDeclared, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			card := gpu("card", "cuda", 121)
			card.Unified = tc.unified
			m := box("worker", 12, 121, "linux", card)
			if tc.unified {
				m.Inventory.Kind.MemoryLayout = "unified"
			}
			w := newWorld(m)
			for i, id := range []string{"first", "second", "third"} {
				j := onGPU(work(id, time.Minute, 1, 29, "linux"), "cuda", 8)
				j.v.Variants[0].FirstRunHost, j.v.Variants[0].FirstRunDevice = j.ram, j.card
				j.v.Queued = t0.Add(time.Duration(i-3) * time.Minute)
				w.submit(j)
			}
			s := w.snapshot()
			for i := range s.Jobs {
				e := s.Jobs[i].Estimates[contract.RouteKey{Machine: m.ID}]
				e.HostSource = tc.source
				if tc.unified {
					e.PeakCard = 0
				}
				s.Jobs[i].Estimates[contract.RouteKey{Machine: m.ID}] = e
			}
			p := planner{}
			normal := p.Plan(s)
			if len(normal.Starts) != 3 {
				t.Fatalf("baseline did not share: %+v, %v", normal.Starts, normal.Reasons)
			}
			for i := range s.Jobs {
				s.Jobs[i].LostOverRAM = i < tc.marked
			}
			plan := p.Plan(s)
			if len(plan.Starts) != tc.want || len(plan.Stops) != 0 {
				t.Fatalf("want %d starts, got %+v, %v", tc.want, plan.Starts, plan.Reasons)
			}
			for _, st := range plan.Starts {
				idx := slices.IndexFunc(normal.Starts, func(other contract.Start) bool { return other.Job == st.Job })
				if idx < 0 || !maps.Equal(st.Expected, normal.Starts[idx].Expected) || st.Whole != normal.Starts[idx].Whole {
					t.Fatalf("retry changed grant size or device mode: %+v", st)
				}
			}
			d := p.Delivery(t0, contract.Policy{}, m, s.Jobs)
			for i, st := range normal.Starts {
				why, _ := d.Check(st)
				if (why == "") != (i < tc.want) {
					t.Fatalf("delivery of %s: %q", st.Job, why)
				}
			}
			if tc.want == 1 {
				d = p.Delivery(t0, contract.Policy{}, m, s.Jobs)
				if why, _ := d.Check(normal.Starts[1]); why != "" {
					t.Fatalf("batch arriving first should start: %s", why)
				}
				if why, _ := d.Check(normal.Starts[0]); why == "" {
					t.Fatal("retry joined a batch grant at delivery")
				}
			}
		})
	}
}

func TestLostGPUOverRAMWaitsForBatchBesideService(t *testing.T) {
	for _, resident := range []bool{false, true} {
		card := gpu("card", "cuda", 121)
		card.Unified = true
		m := box("worker", 12, 121, "linux", card)
		m.Inventory.Kind.MemoryLayout, m.Inventory.ResidentStages = "unified", true
		m.Inventory.Devices[0].Identity = "fixture"
		m.Inventory.Devices[0].Fingerprint = "fixture"
		w := newWorld(m)
		retry := onGPU(work("retry", time.Minute, 1, 29, "linux"), "cuda", 0)
		retry.v.Variants[0].FirstRunHost, retry.v.LostOverRAM = retry.ram, true
		service := onGPU(work("service", time.Hour, 1, 16, "linux"), "cuda", 0)
		if resident {
			service.v.ResidentStage = true
		} else {
			service.v.Class = "interactive"
		}
		batch := onGPU(work("batch", time.Hour, 1, 29, "linux"), "cuda", 0)
		batch.v.Preemptible = true
		for _, live := range []*truth{service, batch} {
			live.on = &contract.RunningAttempt{
				Ref: contract.AttemptRef{Job: live.v.ID, Attempt: 1}, Machine: m.ID, Devices: []string{card.ID},
				Class: live.v.Class, Expected: map[string]uint64{"ram": live.ram}, Cores: 1, StartedAt: t0.Add(-time.Minute),
			}
		}
		w.submit(retry, service, batch)
		s := w.snapshot()
		p := planner{}
		plan := p.Plan(s)
		if len(plan.Starts) != 0 || len(plan.Stops) != 0 || !strings.Contains(plan.Reasons["retry"].Detail, "after batch") {
			t.Fatalf("resident %t: expected retry to wait behind batch, starts %+v, stops %+v, reason %+v",
				resident, plan.Starts, plan.Stops, plan.Reasons["retry"])
		}
		batch.on, batch.ended = nil, true
		open := w.snapshot()
		plan = p.Plan(open)
		if len(plan.Starts) != 1 || plan.Starts[0].Job != "retry" || plan.Starts[0].Expected["ram"] != 29*gb {
			t.Fatalf("resident %t: retry should start beside service, got %+v, %v", resident, plan.Starts, plan.Reasons)
		}
		if why, _ := p.Delivery(t0, contract.Policy{}, s.Machines[0], s.Jobs).Check(plan.Starts[0]); why == "" {
			t.Fatal("delivery should wait if a batch appeared since placement")
		}
		if why, _ := p.Delivery(t0, contract.Policy{}, open.Machines[0], open.Jobs).Check(plan.Starts[0]); why != "" {
			t.Fatalf("delivery should allow service sharing: %s", why)
		}
		cpu := work("cpu", time.Minute, 1, 8, "linux")
		cpu.v.Variants[0].FirstRunHost = cpu.ram
		w.submit(cpu)
		mixed := p.Plan(w.snapshot())
		if len(mixed.Starts) != 2 || !slices.ContainsFunc(mixed.Starts, func(st contract.Start) bool { return st.Job == "cpu" }) {
			t.Fatalf("ordinary CPU work should fit beside the retry: %+v, %v", mixed.Starts, mixed.Reasons)
		}
	}
}
