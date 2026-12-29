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

func TestProductionHandoffExceptions(t *testing.T) {
	w := newWorld(box("a", 8, 32, "linux"))
	w.submit(work("local", time.Minute, 1, 1, "linux"))
	s := w.snapshot()
	m := &s.Machines[0]
	m.Running = []contract.RunningAttempt{{Ref: contract.AttemptRef{Job: "piece"}, Machine: "a", Class: "production", Exited: true, ExitedAt: s.Now.Add(-time.Hour)}}
	if len(New().Plan(s).Starts) != 0 {
		t.Fatal("started during upload")
	}
	m.Running = nil
	m.PendingProduction = true
	v := &s.Jobs[0]
	v.Queued = s.Now.Add(-2 * time.Hour)
	v.WaitingSince = s.Now
	p := newPass(&s)
	if len(New().Plan(s).Starts) != 0 {
		t.Fatal("old submission bypassed priority")
	}
	limit := s.Now.Add(time.Minute)
	v.GiveUpAt = &limit
	if len(New().Plan(s).Starts) != 1 {
		t.Fatal("held timed work")
	}
	v.GiveUpAt = nil
	v.Class = "deadline"
	if len(New().Plan(s).Starts) != 1 {
		t.Fatal("held deadline work")
	}
	v.Class = "experiment"
	v.WaitingSince = v.Queued
	v.Running = &contract.RunningAttempt{}
	if !p.waitForProduction(p.machines[0], v, 0, "") {
		t.Fatal("moved running work into production")
	}
	v.Running = nil
	v.WaitingSince = s.Now
	m.PendingProduction = false
	m.LastProductionEnd = s.Now // a persisted end from an older queue does not reserve capacity
	if len(New().Plan(s).Starts) != 1 {
		t.Fatal("a completed production job still held ordinary work")
	}
}

func TestProductionHandoffReopensWhenItClears(t *testing.T) {
	w := newWorld(box("a", 8, 32, "linux"))
	cpu := work("ordinary", time.Minute, 1, 1, "linux")
	cpu.v.Variants[0].FirstRunHost = gb
	w.submit(cpu)
	s := w.snapshot()
	ordinaryGrant := New().Plan(s).Starts[0]
	next := work("next", time.Minute, 1, 1, "linux").v
	next.Class, next.Ready, next.Upstream = "production", false, "producer"
	next.Variants[0].FirstRunHost = gb
	s.Jobs = append(s.Jobs, next)
	m := &s.Machines[0]
	m.Running = []contract.RunningAttempt{{
		Ref: contract.AttemptRef{Job: "producer"}, Machine: "a", Class: "production",
		Exited: true, Inactive: true, ExitedAt: s.Now,
	}}
	handoff := New().Plan(s)
	if len(handoff.Starts) != 0 || handoff.Reasons[cpu.v.ID].Detail != productionWait ||
		!slices.Equal(handoff.ProductionReservations[m.ID], []string{next.ID}) {
		t.Fatalf("handoff lost its room: %+v", handoff)
	}
	checkin := *m
	checkin.PendingProduction = true
	if why, _ := (planner{}).Delivery(s.Now, s.Policy, checkin, s.Jobs).Check(ordinaryGrant); why != "waiting for production work" {
		t.Fatalf("stale ordinary grant during handoff: %q", why)
	}

	m.Running = nil
	m.LastProductionEnd = s.Now
	s.Jobs[1].Ready = true
	if pl := New().Plan(s); len(pl.Starts) != 1 || pl.Starts[0].Job != next.ID {
		t.Fatalf("production did not start in the first ready pass: %+v", pl)
	}
	for _, state := range []contract.JobState{contract.StateSucceeded, contract.StateFailed} {
		s.Jobs[1].State = state
		if pl := New().Plan(s); len(pl.Starts) != 1 || pl.Starts[0].Job != cpu.v.ID || len(pl.ProductionReservations) != 0 {
			t.Fatalf("after production %s: starts %+v, reservations %+v", state, pl.Starts, pl.ProductionReservations)
		}
		if why, _ := (planner{}).Delivery(s.Now, s.Policy, *m, s.Jobs).Check(ordinaryGrant); why != "" {
			t.Fatalf("delivery still held ordinary work after production %s: %q", state, why)
		}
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

// Seed 16 put a fresh CPU grant (j27) on m1. An hour-old job could
// then move production (j26) there, so delivery refused the fresh grant.
// Each step replays every grant against the unchanged worker sample.
func TestProductionRearrangement(t *testing.T) {
	waitingWorld(t, 16)
}

func TestProductionDefersColdGPU(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Sample.InputFetch = &contract.InputFetch{}
	w := newWorld(m)
	j := onGPU(work("cold", time.Hour, 1, 8, "linux"), "cuda", 20)
	j.v.ModelInputs = []string{"trees/model"}
	j.v.Inputs = j.v.ModelInputs
	w.submit(j)
	s := w.snapshot()
	s.Machines[0].PendingProduction = true
	if p := New().Plan(s); len(p.Starts) != 0 || len(p.Prefetch) != 0 || p.Reasons["cold"].Detail != productionWait {
		t.Fatalf("cold GPU beside production: %+v %+v %+v", p.Starts, p.Prefetch, p.Reasons)
	}
	s.Now = s.Now.Add(time.Hour)
	if p := New().Plan(s); len(p.Starts) != 0 || p.Prefetch["a"] != "cold" {
		t.Fatalf("did not resume prefetch: %+v %+v", p.Starts, p.Prefetch)
	}
	s.Now = w.now
	s.Machines[0].Cached = j.v.Inputs
	if p := New().Plan(s); len(p.Starts) != 1 {
		t.Fatalf("warm GPU held: %+v", p.Reasons)
	}
}

func TestSharedJobWaitsForAnExclusiveHolder(t *testing.T) {
	w := newWorld(box("a", 16, 64, "linux"))
	holder := work("holder", time.Hour, 1, 1, "linux")
	holder.v.Variants[0].Exclusive = true
	holder.on = &contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: holder.v.ID, Attempt: 1}, Machine: "a",
		Expected: map[string]uint64{"ram": gb}, Cores: 1, StartedAt: t0,
	}
	next := work("next", time.Minute, 1, 1, "linux")
	for _, j := range []*truth{holder, next} {
		j.v.Variants[0].FirstRunHost = gb
		w.submit(j)
	}
	s := w.snapshot()
	const want = "a running attempt has exclusive use of the machine"
	p := New().Plan(s)
	if reason := p.Reasons[next.v.ID]; reason.Code != contract.ReasonWaitingForRoom || !strings.HasPrefix(reason.Detail, want) ||
		len(p.Starts) != 0 || len(p.Stops) != 0 {
		t.Fatalf("waiting job got reason %+v, starts %+v, stops %+v", reason, p.Starts, p.Stops)
	}
}
