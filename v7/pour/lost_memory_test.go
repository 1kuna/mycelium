package pour

import (
	"fmt"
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
		if why := plan.Reasons["retry"]; len(plan.Starts) != 0 || len(plan.Stops) != 0 ||
			why.Code != contract.ReasonWaitingForRoom || !strings.HasPrefix(why.Detail, "waiting for job batch to end because these jobs cannot share the unified GPU") {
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

func TestLostGPUOverRAMNamesBatchDeparture(t *testing.T) {
	for _, marked := range []string{"waiting", "running"} {
		t.Run(marked, func(t *testing.T) {
			card := gpu("card", "cuda", 121)
			card.Unified = true
			m := box("worker", 12, 121, "linux", card)
			m.Inventory.Kind.MemoryLayout = "unified"
			w := newWorld(m)
			running := onGPU(work("running", time.Hour, 1, 29, "linux"), "cuda", 0)
			waiting := onGPU(work("waiting", time.Minute, 1, 29, "linux"), "cuda", 0)
			for _, j := range []*truth{running, waiting} {
				j.v.Variants[0].FirstRunHost = j.ram
				j.v.LostOverRAM = j.v.ID == marked
			}
			running.on = &contract.RunningAttempt{
				Ref: contract.AttemptRef{Job: running.v.ID, Attempt: 1}, Machine: m.ID, Devices: []string{card.ID},
				Class: running.v.Class, Expected: map[string]uint64{"ram": running.ram}, Cores: 1,
			}
			w.submit(running, waiting)
			const detail = "waiting for job running to end because these jobs cannot share the unified GPU"
			for _, tc := range []struct {
				name                   string
				ran, wallTime, wantETA time.Duration
				known                  bool
			}{
				{name: "unknown", ran: time.Minute},
				{name: "future wall limit", ran: time.Minute, wallTime: 2 * time.Minute, wantETA: time.Minute},
				{name: "overdue wall limit", ran: time.Hour, wallTime: time.Minute},
				{name: "known duration", ran: time.Minute, known: true, wantETA: 59 * time.Minute},
			} {
				running.on.StartedAt, running.v.WallTime = t0.Add(-tc.ran), tc.wallTime
				if tc.known {
					w.seen[w.key(running, 0, m.ID)] = contract.Estimate{
						Duration: time.Hour, Spread: time.Second, PeakHost: running.ram, HostSource: contract.MemoryLearned, Success: 1,
					}
				}
				plan := New().Plan(w.snapshot())
				why := plan.Reasons[waiting.v.ID]
				if len(plan.Starts) != 0 || len(plan.Stops) != 0 || why.Code != contract.ReasonWaitingForRoom ||
					why.Wait.Kind != roomBatchWait || !strings.HasPrefix(why.Detail, detail) {
					t.Errorf("%s: starts %+v, stops %+v, reason %+v", tc.name, plan.Starts, plan.Stops, why)
				}
				if (tc.wantETA == 0 && why.By != nil) || (tc.wantETA > 0 && (why.By == nil || !why.By.Equal(t0.Add(tc.wantETA)))) {
					t.Errorf("%s: wrong start estimate in %+v", tc.name, why)
				}
			}
		})
	}
}

func TestLostGPUOverRAMWithRAMShortageWaitsForKnownDeparture(t *testing.T) {
	card := gpu("card", "cuda", 121)
	card.Unified = true
	m := box("worker", 12, 121, "linux", card)
	m.Inventory.Kind.MemoryLayout = "unified"
	w := newWorld(m)
	holder := onGPU(work("holder", time.Hour, 1, 29, "linux"), "cuda", 0)
	holder.v.LostOverRAM = true
	waiting := onGPU(work("waiting", time.Minute, 1, 100, "linux"), "cuda", 0)
	holder.v.Variants[0].FirstRunHost, waiting.v.Variants[0].FirstRunHost = holder.ram, waiting.ram
	start := t0.Add(-time.Minute)
	holder.on = &contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: holder.v.ID, Attempt: 1}, Machine: m.ID, Devices: []string{card.ID},
		Class: holder.v.Class, Expected: map[string]uint64{"ram": holder.ram}, Cores: 1, StartedAt: start,
	}
	w.submit(holder, waiting)
	for _, known := range []bool{false, true} {
		if known {
			w.seen[w.key(holder, 0, m.ID)] = contract.Estimate{
				Duration: time.Hour, Spread: time.Second, PeakHost: holder.ram, HostSource: contract.MemoryLearned, Success: 1,
			}
		}
		plan := New().Plan(w.snapshot())
		why := plan.Reasons[waiting.v.ID]
		if len(plan.Starts) != 0 || len(plan.Stops) != 0 || why.Wait.Kind != "ram" || plan.Openings[waiting.v.ID] == nil {
			t.Fatalf("known %t: expected a RAM wait with a saved turn, got %+v", known, why)
		}
		if (!known && why.By != nil) || (known && (why.By == nil || !why.By.Equal(start.Add(time.Hour)))) {
			t.Fatalf("known %t: wrong start estimate in %+v", known, why)
		}
	}
}

func TestLostGPUOverRAMClearsWhenBatchJobsLeave(t *testing.T) {
	card := gpu("card", "cuda", 121)
	card.Unified = true
	m := box("worker", 12, 121, "linux", card)
	m.Inventory.Kind.MemoryLayout = "unified"
	w := newWorld(m)
	retry := onGPU(work("retry", time.Minute, 1, 29, "linux"), "cuda", 0)
	retry.v.Variants[0].FirstRunHost, retry.v.LostOverRAM = retry.ram, true
	w.submit(retry)
	for i, id := range []string{"first", "last"} {
		holder := onGPU(work(id, time.Hour, 1, 29, "linux"), "cuda", 0)
		holder.v.Variants[0].FirstRunHost = holder.ram
		holder.on = &contract.RunningAttempt{
			Ref: contract.AttemptRef{Job: id, Attempt: 1}, Machine: m.ID, Devices: []string{card.ID},
			Class: holder.v.Class, Expected: map[string]uint64{"ram": holder.ram}, Cores: 1, StartedAt: t0.Add(-time.Minute),
		}
		w.submit(holder)
		w.seen[w.key(holder, 0, m.ID)] = contract.Estimate{
			Duration: time.Duration(i+1) * time.Hour, Spread: time.Second, PeakHost: holder.ram, HostSource: contract.MemoryLearned, Success: 1,
		}
	}
	plan := New().Plan(w.snapshot())
	why := plan.Reasons[retry.v.ID]
	if len(plan.Starts) != 0 || len(plan.Stops) != 0 || why.Wait.Kind != roomBatchWait ||
		why.Clears != "enough conflicting batch jobs leave the GPU" ||
		why.By == nil || !why.By.Equal(t0.Add(2*time.Hour-time.Minute)) {
		t.Fatalf("expected a wait for both batch jobs, got %+v", why)
	}
}

func TestLostGPUOverRAMKeepsNormalDisplacement(t *testing.T) {
	for _, tc := range []struct {
		name, class, priority string
		earnStop              bool
	}{
		{"production", "production", "normal", true},
		{"time-limited interactive", "interactive", "normal", true},
		{"urgent", "experiment", "urgent", true},
		{"equal rank", "experiment", "low", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := box("worker", 12, 117, "linux", gpu("card", "cuda", 121))
			m.Inventory.Devices[0].Unified = true
			m.Inventory.Kind.MemoryLayout = "unified"
			holder := onGPU(work("holder", time.Hour, 1, 29, "linux"), "cuda", 0)
			holder.v.Priority, holder.v.Preemptible, holder.v.LostOverRAM = "low", true, true
			holder.v.Variants[0].FirstRunHost = holder.ram
			holder.on = &contract.RunningAttempt{
				Ref: contract.AttemptRef{Job: holder.v.ID, Attempt: 1}, Machine: m.ID, Devices: []string{"card"},
				Class: holder.v.Class, Cores: 1, Expected: map[string]uint64{"ram": holder.ram}, StartedAt: t0.Add(-time.Second),
			}
			want := onGPU(work("incoming", time.Minute, 1, 100, "linux"), "cuda", 0)
			want.v.Class, want.v.Priority, want.v.WallTime = tc.class, tc.priority, time.Minute
			if !tc.earnStop {
				want.ram = 29 * gb // the only conflict is sharing the marked job's card
			}
			want.v.Variants[0].FirstRunHost = want.ram
			w := newWorld(m)
			w.submit(holder, want)
			w.seen[w.key(holder, 0, m.ID)] = contract.Estimate{Duration: time.Hour, Spread: time.Second, PeakHost: holder.ram, HostSource: contract.MemoryLearned, Success: 1}
			p := planner{}
			plan := p.Plan(w.snapshot())
			if len(plan.Starts) != 0 || (len(plan.Stops) == 1 && plan.Stops[0].Ref == holder.on.Ref) != tc.earnStop {
				t.Fatalf("starts %+v, stops %+v, reason %+v", plan.Starts, plan.Stops, plan.Reasons[want.v.ID])
			}
			if tc.earnStop {
				w.obey(plan)
				if got := p.Plan(w.snapshot()); len(got.Starts) != 0 {
					t.Fatalf("started while displaced worker still held the card: %+v", got.Starts)
				}
			}
			holding := w.snapshot()
			holder.on, holder.ended = nil, true
			open := w.snapshot()
			got := p.Plan(open)
			if len(got.Starts) != 1 || got.Starts[0].Job != want.v.ID {
				t.Fatalf("after departure: starts %+v, reasons %v", got.Starts, got.Reasons)
			}
			if why, _ := p.Delivery(t0, contract.Policy{}, holding.Machines[0], holding.Jobs).Check(got.Starts[0]); why == "" {
				t.Fatal("delivery accepted before departure")
			}
			if why, _ := p.Delivery(t0, contract.Policy{}, open.Machines[0], open.Jobs).Check(got.Starts[0]); why != "" {
				t.Fatalf("delivery refused after departure: %s", why)
			}
		})
	}
}

func TestLostGPUOverRAMKeepsItsTurnThroughBatchArrivals(t *testing.T) {
	card := gpu("card", "cuda", 121)
	card.Unified = true
	m := box("worker", 12, 121, "linux", card)
	m.Inventory.Kind.MemoryLayout = "unified"
	w := newWorld(m)
	batch := func(id string, run time.Duration) *truth {
		j := onGPU(work(id, run, 1, 29, "linux"), "cuda", 0)
		j.v.Variants[0].FirstRunHost = j.ram
		w.seen[w.key(j, 0, m.ID)] = contract.Estimate{Duration: run, Spread: time.Second, PeakHost: j.ram, HostSource: contract.MemoryLearned, Success: 1}
		return j
	}
	holder := batch("holder", 15*time.Second)
	w.submit(holder)
	w.step(t, time.Second)
	if holder.on == nil {
		t.Fatal("missing original batch start")
	}
	retry := batch("retry", time.Minute)
	retry.v.LostOverRAM, retry.v.CutOff = true, true
	w.submit(retry)
	if plan := w.step(t, time.Second); plan.Openings[retry.v.ID] == nil {
		t.Fatalf("the retry did not keep an opening: %+v", plan.Reasons[retry.v.ID])
	}
	for tick := range 20 {
		w.submit(batch(fmt.Sprintf("arriving-%02d", tick), time.Minute))
		plan := w.step(t, time.Second)
		if len(plan.Stops) != 0 {
			t.Fatalf("equal rank displaced a job: %+v", plan.Stops)
		}
		if retry.on != nil {
			if !holder.ended || len(plan.Starts) != 1 || plan.Starts[0].Job != retry.v.ID {
				t.Fatalf("retry started without its own turn: holder done %t, starts %+v", holder.ended, plan.Starts)
			}
			return
		}
	}
	t.Fatalf("arriving batch jobs kept the retry from its turn: holder done %t, opening %+v", holder.ended, retry.v.Opening)
}
