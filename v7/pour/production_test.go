package pour

import (
	"fmt"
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
		w.submit(j)
	}
	for i := range 66 {
		pl := w.step(t, time.Minute)
		want := 0
		if i == 0 || i >= 60 {
			want = 1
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
			s.Machines[0].Running = []contract.RunningAttempt{{Ref: contract.AttemptRef{Job: "piece"}, Machine: "a", Class: "production", Exited: true, ExitedAt: s.Now}}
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
