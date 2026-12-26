package core

import (
	"fmt"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

func copyFleet(n, active, waiting int, copies bool) *Queue {
	q := queueImage(Config{Clock: contract.NewFakeClock(t0), Planner: pour.New()})
	inv := inventory
	inv.LogicalCPUs = 24
	inv.RAMBytes = 128 << 30
	inv.Sandbox = []string{contract.SandboxMoves}
	for i := range n {
		id := fmt.Sprint("m", i)
		q.machines[id] = &machine{rec: store.Machine{ID: id, Session: "s", Inventory: inv, Role: "node"},
			lastSeen: t0, setupPermits: 16,
			sample: contract.Sample{At: t0, FreeCPUs: 14,
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: 128 << 30, FreeBytes: 108 << 30}},
				Disk:  []contract.DiskVolume{{ID: "d", StateRoot: true, CacheRoot: true, RoomBytes: 500 << 30, LentBytes: 600 << 30}}}}
	}
	for i := range active + waiting {
		id := fmt.Sprintf("j%03d", i)
		s := spec("sh", "-c", id)
		s.Class = "experiment"
		j := &store.Job{ID: id, Spec: s, Queued: t0.Add(-time.Minute), State: contract.StateQueued}
		q.jobs[id] = j
		vs, _ := cpuVariants(s, nil)
		vs[0].FirstRunHost = 2 << 30
		q.variants[id] = vs
		if i >= active {
			continue
		}
		m := fmt.Sprint("m", i%n)
		j.State = contract.StateRunning
		j.Attempt = 1
		began := t0.Add(-time.Minute)
		a := &store.Attempt{Ref: contract.AttemptRef{Job: id, Attempt: 1}, Machine: m, Session: "s", Target: vs[0].Target,
			Class: s.Class, StartedAt: &began, GrantedAt: began, Cores: 1, Expected: map[string]uint64{"ram": 2 << 30}, CanMove: contract.MoveProgram}
		q.attempts[store.AttemptID(a.Ref)] = a
		if copies {
			f := ref(i + 1)
			f.SizeBytes = 1 << 30
			j.Checkpoint = &store.Checkpoint{Attempt: 1, Machine: m, Target: a.Target, Program: true, Generation: 1,
				Files: contract.FileManifest{contract.ProgramPart(1, 0): f}}
		}
	}
	return q
}

// Measure snapshot construction, placement and copy hints together. No database
// writes or estimator training are needed to plan the same fleet again.
func copyPass(q *Queue) map[string]string {
	s := q.snapshot()
	p := q.decide(s)
	at := q.standby(s, &p)
	q.plan = p
	if p.Failed != nil {
		panic(p.Failed.Text)
	}
	return at
}

func BenchmarkCopyPass(b *testing.B) {
	for _, copies := range []bool{false, true} {
		b.Run(fmt.Sprintf("copies=%t", copies), func(b *testing.B) {
			q := copyFleet(5, 50, 200, copies)
			at := copyPass(q)
			if len(q.plan.Ranked) != 200 || copies && len(at) != 50 {
				b.Fatalf("waiting %d, named %d", len(q.plan.Ranked), len(at))
			}
			b.ReportAllocs()
			for b.Loop() {
				copyPass(q)
			}
		})
	}
}

// One spare core changes hands every 30 seconds for an hour. Both machines
// can always take over. Model worker.prefetch at 8 MiB/s per destination:
// losing the hint leaves the fetch running, and only complete files are
// reported in Cached. Repeated hints on the same machine share that fetch.
func TestChangingCopyFleet(t *testing.T) {
	q := copyFleet(3, 1, 0, true)
	j := q.jobs["j000"]
	f := ref(1)
	f.SizeBytes = 4 << 30
	j.Checkpoint.Files[contract.ProgramPart(1, 0)] = f
	var last string
	changes := 0
	var bytes int64
	started := map[string]bool{}
	left := map[string]int64{}
	for sec := 0; sec < 3600; sec += 5 {
		now := q.clock.Now()
		for id, m := range q.machines {
			m.lastSeen = now
			m.sample.At = now
			m.sample.FreeCPUs = 14
			if id == fmt.Sprint("m", 1+(sec/30)%2) {
				m.sample.FreeCPUs = 15
			}
		}
		at := copyPass(q)[f.SHA256]
		if at == "" {
			t.Fatal("lost destination", sec)
		}
		if last != "" && last != at {
			changes++
		}
		last = at
		if q.plan.Prefetch[at] != "" && !started[at] {
			started[at] = true
			left[at] = f.SizeBytes
		}
		for id, n := range left {
			take := min(n, 5*8<<20)
			bytes += take
			left[id] -= take
			if left[id] == 0 {
				q.machines[id].cached = []string{contract.FileKey(f)}
				delete(left, id)
			}
		}
		q.clock.(*contract.FakeClock).Advance(5 * time.Second)
	}
	t.Logf("changes=%d transfers=%d bytes=%d", changes, len(started), bytes)
	if changes != 0 || len(started) != 1 || bytes != f.SizeBytes {
		t.Fail()
	}
}
