package pour

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestProductionPlacement(t *testing.T) {
	a := box("a", 16, 64, "linux", gpu("cuda:0", "cuda", 24))
	a.Prewarm = true
	w := newWorld(a, box("b", 8, 32, "linux"))
	prod := work("production", time.Minute, 1, 1, "linux")
	prod.v.Class, prod.v.PinHost = "production", "a"
	local := work("local", time.Minute, 1, 1, "linux")
	local.v.PinHost = "a"
	other := work("other", time.Minute, 1, 1, "linux")
	other.v.PinHost, other.v.Class = "a", "interactive"
	card := onGPU(work("card", time.Minute, 1, 1, "linux"), "cuda", 1)
	build := onGPU(work("build", time.Minute, 1, 1, "linux"), "cuda", 1)
	build.v.PinHost = "a"
	build.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "recipe", StagingEstimate: gb}
	movable := work("movable", time.Minute, 1, 1, "linux")
	w.submit(prod, local, other, card, build, movable)
	for _, j := range w.jobs {
		j.v.Variants[0].FirstRunHost = gb
	}
	card.v.Variants[0].FirstRunDevice = gb
	pl := w.step(t, time.Minute)
	if local.on != nil || local.ended || !strings.Contains(pl.Reasons["local"].Detail, "production") || pl.Build("a", "recipe") != nil {
		t.Fatalf("ordinary work failed to wait: %+v %+v %+v", pl.Reasons, pl.Starts, pl.Builds)
	}
	if !prod.ended || !other.ended || !card.ended || !movable.ended || w.stops != 0 {
		t.Fatalf("wrong starts: %+v", pl.Starts)
	}
	pl = w.step(t, time.Minute)
	if !local.ended || pl.Build("a", "recipe") == nil {
		t.Fatalf("did not reopen: %+v", pl.Reasons)
	}
}

func TestProductionContinuous(t *testing.T) {
	w := newWorld(box("a", 16, 64, "linux"))
	prod := work("prod", 24*time.Hour, 1, 1, "linux")
	prod.v.Class = "production"
	w.submit(prod)
	for i := range 6 {
		j := work(fmt.Sprint(i), time.Minute, 1, 1, "linux")
		j.v.Work, j.v.MemoryWork = "same", "same"
		j.v.Variants[0].FirstRunHost = gb
		w.submit(j)
	}
	for i := range 66 {
		pl := w.step(t, time.Minute)
		want := 0
		if i == 0 {
			want = 1
		} else if i == 60 {
			want = 6
		}
		if len(pl.Starts) != want || len(pl.Stops) > 0 {
			t.Fatalf("minute %d: starts %+v stops %+v", i, pl.Starts, pl.Stops)
		}
	}
	for _, j := range w.jobs {
		if j != prod && !j.ended {
			t.Fatal("starved", j.v.ID)
		}
	}
}

func TestProductionDelivery(t *testing.T) {
	w := newWorld(box("a", 8, 32, "linux", gpu("cuda:0", "cuda", 24)))
	w.submit(work("job", time.Minute, 1, 1, "linux"))
	s := w.snapshot()
	st := New().Plan(s).Starts[0]
	m := s.Machines[0]
	m.SetupPermits = 4
	prod := s.Jobs[0]
	prod.ID, prod.Class = "prod", "production"
	first := st
	first.Job = prod.ID
	round := planner{}.Delivery(t0, s.Policy, m, append(s.Jobs, prod))
	if why, _ := round.Check(first); why != "" {
		t.Fatal(why)
	}
	if why, _ := round.Check(st); why != "waiting for production work" {
		t.Fatalf("after first offer: %q", why)
	}
	m.Running = []contract.RunningAttempt{{Ref: contract.AttemptRef{Job: "prod"}, Machine: "a", Class: "production", StartedAt: t0, Launching: true}}
	d := planner{}.Delivery(t0, s.Policy, m, s.Jobs)
	if why, _ := d.Check(st); why == "" {
		t.Fatal("stale grant slipped through")
	}
	m.Prewarm = true
	v := onGPU(work("build", time.Minute, 1, 1, "linux"), "cuda", 1).v
	v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "recipe", StagingEstimate: gb}
	d = planner{}.Delivery(t0, s.Policy, m, s.Jobs)
	if d.CanStage(v, "recipe") {
		t.Fatal("stale build slipped through")
	}
	v.Class = "production"
	if !d.CanStage(v, "recipe") {
		t.Fatal("production build blocked")
	}
}

// A piece's result is settling. The next runnable stage already holds its
// place, but a dependency by itself never reserves the previous machine.
func TestProductionHandoff(t *testing.T) {
	for _, tc := range []struct {
		name            string
		hold            string
		elsewhere, wait bool
	}{
		{name: "next stage here", wait: true},
		{name: "paused", hold: contract.ReasonPaused},
		{name: "needs a fix", hold: contract.ReasonNeedsYou},
		{name: "next stage elsewhere", elsewhere: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(box("a", 8, 32, "linux"), box("b", 8, 32, "linux"))
			step := work("next", time.Minute, 1, 1, "linux")
			step.v.Class, step.v.Ready, step.v.Upstream, step.v.PinHost = "production", false, "piece", "a"
			if tc.elsewhere {
				step.v.PinHost = "b"
			}
			if tc.hold != "" {
				step.v.Reason = &contract.Reason{Code: tc.hold, Owner: contract.OwnerYou, Clears: "resume", Next: "resume"}
			}
			cpu := work("local", time.Minute, 1, 1, "linux")
			cpu.v.PinHost = "a"
			w.submit(step, cpu)
			s := w.snapshot()
			s.Machines[0].Running = []contract.RunningAttempt{{Ref: contract.AttemptRef{Job: "piece"}, Machine: "a", Class: "production", Exited: true, ExitedAt: s.Now.Add(-time.Hour)}}
			pl := New().Plan(s)
			if (len(pl.Starts) == 0) != tc.wait {
				t.Fatalf("starts %+v reasons %+v", pl.Starts, pl.Reasons)
			}
			s.Machines[0].Running = nil
			if got := New().Plan(s); len(got.Starts) != 1 || got.Starts[0].Job != "local" {
				t.Fatalf("stale reservation %+v", got.Reasons)
			}
		})
	}
}

func TestProductionBusyDay(t *testing.T) {
	// Rounded durations and ordinary arrivals from five production windows.
	// Reopen with the same limits as a quiet machine. A fresh production
	// arrival a minute later must get in without stopping the backlog.
	for _, window := range []struct{ minutes, arrivals int }{{8, 0}, {10, 10}, {10, 24}, {12, 22}, {29, 2}} {
		w := newWorld(box("a", 16, 64, "linux"))
		w.production("batch", 1, time.Duration(window.minutes)*time.Minute, false)
		for i := range window.arrivals {
			j := work(fmt.Sprint(i), 5*time.Minute, 1, 1, "linux")
			w.submit(j)
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{gb, 0}
		}
		if pl := w.step(t, time.Duration(window.minutes)*time.Minute); len(pl.Starts) != 1 || !w.jobs["batch"].ended {
			t.Fatalf("window %+v: %+v", window, pl.Starts)
		}
		if pl := w.step(t, time.Minute); len(pl.Starts) != min(16, window.arrivals) {
			t.Fatalf("window %+v: %d starts at reopening", window, len(pl.Starts))
		}
		w.production("next", 1, time.Minute, false)
		if pl := w.step(t, time.Minute); !w.jobs["next"].ended || w.stops != 0 {
			t.Fatalf("window %+v: production delayed or work lost: %+v", window, pl.Reasons)
		}
	}
}

func TestProductionWaitStatusAndAge(t *testing.T) {
	w := newWorld(box("a", 8, 64, "linux"))
	w.production("prod", 1, 24*time.Hour, false)
	for _, id := range []string{"young", "later", "aged"} {
		j := work(id, time.Hour, 1, 1, "linux")
		j.v.Work, j.v.MemoryWork = "same", "same"
		j.v.Variants[0].FirstRunHost = gb
		w.submit(j)
	}
	// The youngest stage ranks first. Caching its reason must neither
	// delay an older job's turn nor copy its deadline to a sibling.
	w.jobs["young"].v.Stage = 2
	w.jobs["later"].v.Stage = 1
	w.jobs["later"].v.Queued = w.now.Add(-time.Minute)
	w.jobs["aged"].v.Queued = w.now.Add(-time.Hour)
	pl := New().Plan(w.snapshot())
	if !slices.ContainsFunc(pl.Starts, func(st contract.Start) bool { return st.Job == "aged" }) || len(pl.Starts) != 2 {
		t.Fatalf("starts %+v", pl.Starts)
	}
	for _, id := range []string{"young", "later"} {
		r := pl.Reasons[id]
		if r.By == nil || !r.By.Equal(w.jobs[id].v.Queued.Add(time.Hour)) || r.Detail != productionWait || r.Validate() != nil {
			t.Fatalf("%s: %+v", id, r)
		}
	}
	if len(pl.Idle) != 1 || !pl.Idle[0].Legitimate || pl.Idle[0].Code != contract.ReasonBehindHigher {
		t.Fatalf("idle %+v", pl.Idle)
	}
	for _, f := range pl.DeviceFits {
		if f.Reason == contract.IdleSeemedToFit {
			t.Fatal(f)
		}
		for _, o := range f.Obstacles {
			if o.Kind == contract.DeviceDefect {
				t.Fatal(o)
			}
		}
	}
}

func TestProductionReservation(t *testing.T) {
	w := newWorld(box("a", 8, 64, "linux"))
	w.production("prod", 1, time.Hour, false)
	j := w.jobs["prod"]
	j.v.PrivateDisk.ScratchBytes = 50 * gb
	cpu := work("cpu", time.Minute, 1, 1, "linux")
	cpu.v.Variants[0].FirstRunHost = gb
	w.submit(cpu)
	w.machines[0].Sample.Disk = []contract.DiskVolume{{ID: "v", StateRoot: true, CacheRoot: true, TotalBytes: 1000 * gb, FreeBytes: 500 * gb, RoomBytes: 40 * gb, LentBytes: 200 * gb, Idle: &contract.IdleDisk{ForProduction: 45 * gb}}}
	pl := New().Plan(w.snapshot())
	if pl.Openings["prod"] == nil || len(pl.Starts) != 1 || pl.Starts[0].Job != "cpu" || len(pl.ProductionReservations["a"]) != 0 {
		t.Fatalf("sweep: %+v %+v %+v", pl.Openings, pl.Starts, pl.Reasons)
	}
}

func TestProductionSharedBuild(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 16))
	m.Prewarm = true
	w := newWorld(m)
	for _, id := range []string{"prod", "also", "cpu"} {
		j := work(id, time.Minute, 1, 1, "linux")
		if id != "cpu" {
			onGPU(j, "cuda", 1)
			j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "shared", StagingEstimate: gb}
		}
		w.submit(j)
	}
	w.jobs["prod"].v.Class = "production"
	pl := New().Plan(w.snapshot())
	if b := pl.Build("a", "shared"); b == nil || b.Lead != "prod" || len(b.Jobs) != 2 || len(pl.ProductionReservations["a"]) == 0 || len(pl.Starts) > 0 {
		t.Fatalf("build %+v, starts %+v, reasons %+v", b, pl.Starts, pl.Reasons)
	}
}

func TestProductionChargesFullGrant(t *testing.T) {
	s := newWorld(box("a", 8, 64, "linux")).snapshot()
	m := newPass(&s).machines[0]
	m.relief = true
	m.restore(&hold{a: &contract.RunningAttempt{Class: "experiment"}, need: map[string]int64{"ram": 1}, full: map[string]int64{"ram": 100}})
	before := m.free("ram", nil)
	m.restore(&hold{a: &contract.RunningAttempt{Class: "production"}, need: map[string]int64{"ram": 10}})
	if charged := before - m.free("ram", nil); charged != 109 {
		t.Fatalf("charged %d, want the production job plus the unused part of the first grant", charged)
	}
}

func TestProductionOpeningHoldsOrdinaryStarts(t *testing.T) {
	w := newWorld(box("a", 8, 64, "linux"))
	h := work("holder", time.Hour, 1, 7, "linux")
	h.v.Variants[0].FirstRunHost = 7 * gb
	w.submit(h)
	w.step(t, time.Minute)
	w.production("next", 1, time.Hour, false)
	next := w.jobs["next"]
	next.v.Variants[0].MinHostBytes = 60 * gb
	cpu := work("small", time.Minute, 1, 1, "linux")
	cpu.v.Variants[0].FirstRunHost = gb
	w.submit(cpu)
	pl := New().Plan(w.snapshot())
	if pl.Openings["next"] == nil || len(pl.ProductionReservations["a"]) == 0 || len(pl.Starts) != 0 || pl.Reasons["small"].Detail != productionWait {
		t.Fatalf("opening %+v, starts %+v, reasons %+v", pl.Openings, pl.Starts, pl.Reasons)
	}
}

// An otherwise eligible machine may have no room for as long as a
// service runs. Its existence must not defer the one-hour cutoff.
func TestProductionWithFullAlternative(t *testing.T) {
	w := newWorld(box("a", 8, 64, "linux"), box("b", 8, 64, "linux"))
	for _, id := range []string{"service", "neighbor"} {
		j := work(id, 24*time.Hour, 1, 1, "linux")
		j.v.PinHost = "a"
		if id == "service" {
			j.v.Class, j.v.PinHost, j.ram = "interactive", "b", 56*gb
		}
		j.v.Variants[0].FirstRunHost = j.ram
		w.submit(j)
	}
	w.step(t, time.Minute)
	w.production("batch", 1, 24*time.Hour, false)
	w.jobs["batch"].v.PinHost = "a"
	j := work("ordinary", time.Minute, 1, 16, "linux")
	j.v.Variants[0].MinHostBytes = 16 * gb
	w.submit(j)
	w.step(t, time.Hour)
	if j.on != nil || j.ended {
		t.Fatal("started before the cutoff")
	}
	pl := w.step(t, time.Minute)
	if !j.ended || w.stops != 0 {
		t.Fatalf("starts %+v, reasons %+v", pl.Starts, pl.Reasons)
	}
}

// A GPU job can still ask to rearrange starts. Moving production to the
// other machine would put it beside the CPU job already placed there.
func TestProductionRearrangement(t *testing.T) {
	w := newWorld(box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 16)), box("b", 8, 64, "linux"))
	prod := work("prod", time.Hour, 1, 1, "linux")
	prod.v.Class = "production"
	cpu := work("cpu", time.Hour, 1, 1, "linux")
	cpu.v.PinHost = "b"
	card := onGPU(work("card", time.Minute, 1, 1, "linux"), "cuda", 1)
	w.submit(prod, cpu, card)
	for _, j := range w.jobs {
		j.v.Variants[0].FirstRunHost = gb
	}
	s := w.snapshot()
	p := newPass(&s)
	j := p.jobs["prod"]
	p.begin(j, choice{r: p.route(j, 0, p.byID["a"])})
	p.place(p.jobs["cpu"])
	if p.jobs["cpu"].start == nil || p.elsewhere(j.start).r == nil {
		t.Fatal("expected room on the other machine")
	}
	if _, ok := p.canLeave(p.jobs["card"], j.start); ok {
		t.Fatal("moved production beside an ordinary start")
	}
}
