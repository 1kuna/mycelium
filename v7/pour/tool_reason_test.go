package pour

import (
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestMissingToolNamesTheMachines(t *testing.T) {
	t.Parallel()
	w := newWorld(box("b", 8, 64, "linux"), box("a", 8, 64, "linux"), box("mac", 8, 24, "darwin"))
	for i := range w.machines {
		w.machines[i].Inventory.ToolsAsked = []string{"deno"}
	}
	j := work("job", time.Hour, 1, 4, "linux")
	j.v.Variants[0].Tools = []string{"deno"}
	w.submit(j)
	if why := New().Plan(w.snapshot()).Reasons["job"]; why.Code != contract.ReasonCantRunAnywhere || !strings.Contains(why.Detail, "missing tool deno on a, b") {
		t.Fatalf("%s: %s", why.Code, why.Detail)
	}
}

func TestCostlyStopWaitsForWorkerAnswer(t *testing.T) {
	t.Parallel()
	w := newWorld(box("busy", 8, 16, "linux"), box("alternate", 8, 16, "linux"))
	tools := []string{"curl", "tar"}
	w.machines[0].Inventory.Tools, w.machines[0].Inventory.ToolsAsked = tools, tools
	running := work("running", time.Hour, 4, 12, "linux")
	running.v.Preemptible = true
	running.v.Variants[0].FirstRunHost = running.ram
	running.on = &contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: "running", Attempt: 1}, Machine: "busy", Class: running.v.Class,
		Cores: 4, Expected: map[string]uint64{"ram": running.ram}, StartedAt: t0.Add(-time.Minute),
	}
	waiting := work("waiting", time.Minute, 4, 12, "linux")
	waiting.v.Class, waiting.v.WaitingSince = "interactive", t0
	waiting.v.Variants[0].FirstRunHost, waiting.v.Variants[0].Tools = waiting.ram, tools
	w.submit(running, waiting)
	s := w.snapshot()
	p := New()
	first := p.Plan(s)
	why := first.Reasons["waiting"]
	until := t0.Add(3 * time.Second)
	if len(first.Starts) != 0 || len(first.Stops) != 0 || why.Code != contract.ReasonWaitingForRoom ||
		why.By == nil || !why.By.Equal(until) || !strings.Contains(why.Detail, "workers time to answer") {
		t.Fatalf("while inventory is pending: starts %v, stops %v, reason %+v", first.Starts, first.Stops, why)
	}
	waiting.v.Class = "production"
	if production := p.Plan(w.snapshot()); len(production.Stops) != 1 || production.Stops[0].Ref != running.on.Ref {
		t.Fatalf("production stop = %v, want an immediate stop", production.Stops)
	}
	waiting.v.Class = "interactive"
	running.on.StartedAt = t0.Add(-time.Second)
	if cheap := p.Plan(w.snapshot()); len(cheap.Stops) != 1 || cheap.Stops[0].Ref != running.on.Ref {
		t.Fatalf("cheap stop = %v, want an immediate stop", cheap.Stops)
	}
	running.v.Resumable, running.on.Resumable = true, true
	w.seen[w.key(running, 0, "busy")] = contract.Estimate{SaveTime: time.Minute}
	if expensive := p.Plan(w.snapshot()); len(expensive.Stops) != 0 || expensive.Reasons["waiting"].By == nil {
		t.Fatalf("known slow save: stops %v, reason %+v", expensive.Stops, expensive.Reasons["waiting"])
	}
	s.Now = until
	if after := p.Plan(s); len(after.Starts) != 0 || len(after.Stops) != 1 || after.Stops[0].Ref != running.on.Ref {
		t.Fatalf("at the deadline without a worker answer: starts %v, stops %v", after.Starts, after.Stops)
	}
	s.Now = t0.Add(100 * time.Millisecond)
	s.Machines[1].Inventory.Tools, s.Machines[1].Inventory.ToolsAsked = tools, tools
	if after := p.Plan(s); len(after.Stops) != 0 || len(after.Starts) != 1 || after.Starts[0].Job != "waiting" || after.Starts[0].Machine != "alternate" {
		t.Fatalf("after the tool answer: starts %v, stops %v", after.Starts, after.Stops)
	}
}
