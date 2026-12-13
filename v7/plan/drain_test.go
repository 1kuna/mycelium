package plan

import (
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestIdleRelease(t *testing.T) {
	m := node("local", 8, 32)
	head := cpuJob("head", 1, 20)
	jobs := []contract.JobView{head}
	var engines []contract.IdleEngine
	for i, id := range []string{"large", "a", "b"} {
		j := cpuJob(id, 1, []uint64{12, 6, 6}[i])
		j.Class, j.Replica, j.ReplicaDrain = "interactive", true, time.Minute
		run(&m, &j, t0.Add(-time.Hour))
		jobs = append(jobs, j)
		engines = append(engines, contract.IdleEngine{AttemptRef: j.Running.Ref, ReloadMS: []int64{50, 10, 15}[i]})
	}
	check := func(name string, s contract.Snapshot, idle []contract.IdleEngine, want ...contract.AttemptRef) {
		t.Helper()
		got := IdleRelease(s, idle)
		if !reflect.DeepEqual(got.Engines, want) || len(want) > 0 && got.Head != "head" {
			t.Errorf("%s: got %+v, want %v", name, got, want)
		}
	}
	s := snapshot([]contract.MachineView{m}, jobs...)
	check("least total reload", s, engines, engines[1].AttemptRef, engines[2].AttemptRef)
	check("busy peer", s, engines[:2], engines[0].AttemptRef)
	check("too little", s, engines[1:2])
	check("other route", snapshot([]contract.MachineView{m, node("peer", 8, 32)}, jobs...), engines)
	peer := node("peer", 8, 32)
	finite := cpuJob("finite", 1, 24)
	run(&peer, &finite, t0)
	check("wait for one-shot", snapshot([]contract.MachineView{m, peer}, append(jobs, finite)...), engines)
	engines[0].Attempt++
	check("replaced", s, engines[:1])
	jobs[0].Variants[0].CPUCores = 6
	check("no CPU credit", s, engines[1:])
	jobs[0].Variants[0].CPUCores = 1
	s.Machines[0].Fresh = false
	check("stale", s, engines[1:])
}

func TestIdleReleasePreservesExclusiveCard(t *testing.T) {
	m := node("local", 8, 32, card{"gpu", "cuda", 24})
	engine := cardJob("model", "cuda", 1, 1, 4, 16)
	engine.Class, engine.Replica, engine.ReplicaDrain = "interactive", true, time.Minute
	run(&m, &engine, t0, "gpu")
	head := cardJob("head", "cuda", 1, 1, 4, 16)
	s := snapshot([]contract.MachineView{m}, engine, head)
	idle := []contract.IdleEngine{{AttemptRef: engine.Running.Ref, ReloadMS: 100}}
	if got := IdleRelease(s, idle); got.Head != "head" {
		t.Fatalf("shared: %+v", got)
	}
	m.Running[0].Whole = true
	if got := IdleRelease(s, idle); got.Head != "" {
		t.Fatalf("exclusive: %+v", got)
	}
}
