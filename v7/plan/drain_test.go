package plan

import (
	"fmt"
	"math"
	"reflect"
	"strings"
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
		got := IdleRelease(s, idle, func() bool { return true })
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
	long := append([]contract.IdleEngine(nil), engines...)
	long[0].ReloadMS = math.MaxInt64
	long[1].ReloadMS = math.MaxInt64/2 + 1
	long[2].ReloadMS = math.MaxInt64/2 + 1
	check("sum exceeds int64", s, long, long[0].AttemptRef)
	check("only long reloads", s, long[1:], long[1].AttemptRef, long[2].AttemptRef)
	engines[0].Attempt++
	check("replaced", s, engines[:1])
	jobs[0].Variants[0].CPUCores = 6
	check("no CPU credit", s, engines[1:])
	jobs[0].Variants[0].CPUCores = 1
	s.Machines[0].Fresh = false
	check("stale", s, engines[1:])
}

func TestIdleReleaseForPinnedCard(t *testing.T) {
	m := node("local", 32, 128, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	head := cardJob("head", "cuda", 1, 1, 4, 16)
	head.PinDevice = "cuda:1"
	jobs := []contract.JobView{head}
	var idle []contract.IdleEngine
	add := func(j contract.JobView, cost int64, devices ...string) {
		j.Class, j.Replica, j.ReplicaDrain = "interactive", true, time.Minute
		run(&m, &j, t0, devices...)
		jobs = append(jobs, j)
		idle = append(idle, contract.IdleEngine{AttemptRef: j.Running.Ref, ReloadMS: cost})
	}
	// These engines cannot free the pinned card. Enumerating their
	// subsets alone used to exhaust the search before reaching model.
	for i := range 12 {
		add(cpuJob(fmt.Sprintf("cpu-%d", i), 1, 1), 1)
	}
	add(cardJob("sibling", "cuda", 1, 1, 4, 16), 1, "cuda:0")
	add(cardJob("model", "cuda", 1, 1, 4, 16), 100, "cuda:1")
	// Host memory fits only after a finite job exits.
	finite := cpuJob("finite", 1, 106)
	run(&m, &finite, t0)
	s := snapshot([]contract.MachineView{m}, append(jobs, finite)...)
	if detail := planChecked(t, s).Reasons[head.ID].Detail; !strings.Contains(detail, "held by interactive model") ||
		strings.Contains(detail, "cpu-") || strings.Contains(detail, "sibling") {
		t.Errorf("wrong blockers: %s", detail)
	}
	if got := IdleRelease(s, idle, func() bool { return true }); got.Head != head.ID || !got.DeviceOnly || !reflect.DeepEqual(got.Engines, []contract.AttemptRef{idle[len(idle)-1].AttemptRef}) {
		t.Errorf("expected only the pinned card's idle engine: %+v", got)
	}
	// When host RAM also binds, an engine on another card can help.
	s.Machines[0].Sample.Pools[0].FreeBytes = gb
	s.Jobs[0].Variants[0].FirstRunHost = 114 * gb
	pair := idle[len(idle)-2:]
	if got := IdleRelease(s, pair, func() bool { return true }); got.DeviceOnly || !reflect.DeepEqual(got.Engines, []contract.AttemptRef{pair[0].AttemptRef, pair[1].AttemptRef}) {
		t.Errorf("expected both idle engines for host and device memory: %+v", got)
	}
}

func TestIdleReleasePreservesExclusiveCard(t *testing.T) {
	m := node("local", 8, 32, card{"gpu", "cuda", 24})
	engine := cardJob("model", "cuda", 1, 1, 4, 16)
	engine.Class, engine.Replica, engine.ReplicaDrain = "interactive", true, time.Minute
	run(&m, &engine, t0, "gpu")
	head := cardJob("head", "cuda", 1, 1, 4, 16)
	s := snapshot([]contract.MachineView{m}, engine, head)
	idle := []contract.IdleEngine{{AttemptRef: engine.Running.Ref, ReloadMS: 100}}
	if got := IdleRelease(s, idle, func() bool { return true }); got.Head != "head" {
		t.Fatalf("shared: %+v", got)
	}
	m.Running[0].Whole = true
	if got := IdleRelease(s, idle, func() bool { return true }); got.Head != "" {
		t.Fatalf("exclusive: %+v", got)
	}
}

func TestIdleReleaseManyResidents(t *testing.T) {
	m := node("local", 64, 64)
	jobs := []contract.JobView{cpuJob("head", 1, 48)}
	var idle []contract.IdleEngine
	var want []contract.AttemptRef
	// Only the largest 16 can fit the head at minimum cost.
	jobs[0].Variants[0].FirstRunHost -= 120 // sum of 0..15 bytes
	for i := range 32 {
		j := cpuJob(fmt.Sprintf("model-%02d", i), 1, 1)
		j.Variants[0].FirstRunHost += uint64(i)
		j.Class, j.Replica, j.ReplicaDrain = "interactive", true, time.Minute
		run(&m, &j, t0)
		jobs = append(jobs, j)
		idle = append(idle, contract.IdleEngine{AttemptRef: j.Running.Ref, ReloadMS: 1})
		if i >= 16 {
			want = append(want, j.Running.Ref)
		}
	}
	s := snapshot([]contract.MachineView{m}, jobs...)
	checks := 0
	// The old search ran out of probes even with this many checks available.
	got := IdleRelease(s, idle, func() bool {
		checks++
		return checks <= 4096
	})
	t.Logf("snapshot checks: %d", checks)
	if !reflect.DeepEqual(got.Engines, want) {
		t.Fatalf("expected the largest 16 residents, got %+v after %d checks", got, checks)
	}
	// Invalidate the snapshot during the search. Do not use a partial minimum.
	calls := 0
	got = IdleRelease(s, idle, func() bool {
		calls++
		return calls < checks/2
	})
	if got.Head != "" || len(got.Engines) != 0 || calls < checks/2 {
		t.Fatalf("stale snapshot after %d checks: %+v", calls, got)
	}
}

func TestIdleReleaseJointPools(t *testing.T) {
	m := node("local", 64, 64, card{"cuda:0", "cuda", 64})
	jobs := []contract.JobView{cardJob("head", "cuda", 1, 1, 56, 56)}
	var idle []contract.IdleEngine
	var want []contract.AttemptRef
	for i := range 32 {
		id := fmt.Sprintf("model-%02d", i)
		j := cpuJob(id, 1, 1)
		var devices []string
		if i >= 16 {
			j = cardJob(id, "cuda", 1, 1, 0, 1)
			devices = []string{"cuda:0"}
		}
		j.Class, j.Replica, j.ReplicaDrain = "interactive", true, time.Minute
		run(&m, &j, t0, devices...)
		jobs = append(jobs, j)
		idle = append(idle, contract.IdleEngine{AttemptRef: j.Running.Ref, ReloadMS: 1})
		if i%16 < 8 {
			want = append(want, j.Running.Ref)
		}
	}
	s := snapshot([]contract.MachineView{m}, jobs...)
	checks := 0
	got := IdleRelease(s, idle, func() bool {
		checks++
		return checks <= 4096
	})
	t.Logf("snapshot checks: %d", checks)
	if !reflect.DeepEqual(got.Engines, want) {
		t.Fatalf("expected eight engines per pool, got %+v", got)
	}
}
