package plan

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Model one concurrent job per host. Enumerate every subset and assignment
// independently of planner eligibility, costs and tie breakers.
func TestReplayRankPreservingFill(t *testing.T) {
	machines := []contract.MachineView{node("a", 1, 8), node("b", 1, 8), node("c", 1, 8)}
	for a := 1; a < 8; a++ {
		for b := 1; b < 8; b++ {
			for c := 1; c < 8; c++ {
				masks := []int{a, b, c}
				var jobs []contract.JobView
				for i, mask := range masks {
					j := cpuJob(fmt.Sprintf("job-%d", i), 1, 1)
					for k, m := range machines {
						if mask&(1<<k) != 0 {
							j.Allowed = append(j.Allowed, m.ID)
						}
					}
					jobs = append(jobs, j)
				}
				p := New().Plan(snapshot(machines, jobs...))
				got := 0
				for i, j := range jobs {
					if st := startOf(p, j.ID); st != nil {
						if !slices.Contains(j.Allowed, st.Machine) {
							t.Fatalf("illegal start %+v", st)
						}
						got |= 1 << (len(jobs) - i - 1)
					}
				}
				if want := bestAssignments(masks, 0); got != want {
					t.Fatalf("eligibility %03b: starts %+v, rank mask %03b, want %03b", masks, p.Starts, got, want)
				}
			}
		}
	}
}

func bestAssignments(remaining []int, used int) int {
	if len(remaining) == 0 {
		return 0
	}
	best := bestAssignments(remaining[1:], used)
	for available := remaining[0] &^ used; available != 0; available &= available - 1 {
		slot := available & -available
		best = max(best, 1<<(len(remaining)-1)+bestAssignments(remaining[1:], used|slot))
	}
	return best
}

func TestPortableJobLeavesOnlyCUDARouteFree(t *testing.T) {
	cuda := node("a", 4, 16, card{"cuda:0", "cuda", 8})
	xpu := node("b", 4, 16, card{"xpu:0", "xpu", 8})
	portable := cardJob("portable", "cuda", 1, 1, 2, 8)
	portable.Priority = "urgent"
	alt := portable.Variants[0]
	alt.Target.Platform = "xpu"
	portable.Variants = append(portable.Variants, alt)
	known(&portable, cuda.ID, 0, 10*time.Minute, time.Minute, 1)
	known(&portable, xpu.ID, 1, 11*time.Minute, time.Minute, 1)
	restricted := cardJob("restricted", "cuda", 1, 1, 2, 8)
	p := planChecked(t, snapshot([]contract.MachineView{cuda, xpu}, portable, restricted))
	if a, b := startOf(p, portable.ID), startOf(p, restricted.ID); a == nil || a.Machine != xpu.ID || b == nil || b.Machine != cuda.ID {
		t.Fatalf("portable work consumed the only CUDA route: %+v", p.Starts)
	}
}

func TestPortableJobUsesOtherCardToLeavePinnedRoute(t *testing.T) {
	m := node("gpu", 4, 16, card{"cuda:0", "cuda", 8}, card{"cuda:1", "cuda", 8})
	portable := cardJob("portable", "cuda", 1, 1, 2, 8)
	portable.Priority = "urgent"
	pinned := cardJob("pinned", "cuda", 1, 1, 2, 8)
	pinned.PinDevice = "cuda:0"
	p := planChecked(t, snapshot([]contract.MachineView{m}, portable, pinned))
	if a, b := startOf(p, portable.ID), startOf(p, pinned.ID); a == nil || !slices.Equal(a.Devices, []string{"cuda:1"}) ||
		b == nil || !slices.Equal(b.Devices, []string{"cuda:0"}) {
		t.Fatalf("expected a card swap to place both jobs: %+v", p.Starts)
	}
}

func TestShardsLeavePinnedRoute(t *testing.T) {
	m := node("gpu", 8, 32, card{"cuda:0", "cuda", 8}, card{"cuda:1", "cuda", 8}, card{"cuda:2", "cuda", 8})
	shards := cardJob("shards", "cuda", 1, 1, 2, 16)
	shards.Priority = "urgent"
	shards.Variants[0].Shardable = true
	pinned := cardJob("pinned", "cuda", 1, 1, 2, 8)
	pinned.PinDevice = "cuda:1"
	p := planChecked(t, snapshot([]contract.MachineView{m}, shards, pinned))
	if a, b := startOf(p, shards.ID), startOf(p, pinned.ID); a == nil || !slices.Equal(a.Devices, []string{"cuda:0", "cuda:2"}) ||
		b == nil || !slices.Equal(b.Devices, []string{"cuda:1"}) {
		t.Fatalf("expected a shard exchange to place both jobs: %+v", p.Starts)
	}
}

func TestPlacementPreservesHostRoomForNextRank(t *testing.T) {
	m := node("host", 4, 16)
	portable := cpuJob("portable", 4, 2)
	portable.Priority = "urgent"
	light := portable.Variants[0]
	light.CPUCores = 1
	portable.Variants = append(portable.Variants, light)
	next := cpuJob("next", 1, 2)
	p := planChecked(t, snapshot([]contract.MachineView{m}, portable, next))
	if st := startOf(p, portable.ID); st == nil || st.Variant != 1 || startOf(p, next.ID) == nil {
		t.Fatalf("spending all cores on a portable job hid a concurrent start: %+v", p.Starts)
	}
}

func TestUnifiedCUDAOverlapNeedsFreeRAM(t *testing.T) {
	m := node("gpu", 16, 120)
	m.Inventory.Kind.MemoryLayout = "unified"
	m.Inventory.Kind.Platforms = append(m.Inventory.Kind.Platforms, "cuda")
	m.Inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Unified: true}}
	m.SetupPermits = 3
	job := cardJob("next", "cuda", 1, 6, 44, 0)
	peer := cardJob("peer", "cuda", 1, 1, 30, 0)
	ram := &m.Sample.Pools[0]
	ram.ReserveBytes = 4 * gb
	ram.ReclaimableBytes = 54 * gb
	// Each fits alone. A new grant must count even before a heartbeat.
	if p := planChecked(t, snapshot([]contract.MachineView{m}, job, peer)); len(p.Starts) != 1 {
		t.Fatalf("overlapping grants in one pass: %+v", p.Starts)
	}
	run(&m, &peer, t0.Add(-time.Minute), "cuda:0")
	t.Run("protect shared launch from later CPU work", func(t *testing.T) {
		m := m
		m.Sample.Pools = slices.Clone(m.Sample.Pools)
		ram := &m.Sample.Pools[0]
		cpu := cpuJob("cpu", 2, 6)
		cpu.Priority, cpu.Preemptible = "low", true
		s := snapshot([]contract.MachineView{m}, peer, job, cpu)
		// The second CUDA grant needs all 44 GiB immediately available.
		// Spending six on a later CPU grant fails the worker's launch gate.
		ram.ReclaimableBytes = 42 * gb
		tight := planChecked(t, s)
		if startOf(tight, job.ID) == nil || startOf(tight, cpu.ID) != nil {
			t.Errorf("CPU work consumed the shared launch reservation: %+v", tight.Starts)
		}
		legacy := s
		legacy.Jobs = slices.Clone(s.Jobs)
		for i := range legacy.Jobs {
			legacy.Jobs[i].LegacyPlan = true
		}
		if len(planChecked(t, legacy).Starts) != 2 {
			t.Fatal("changed the recorded placement during legacy replay")
		}
		ram.ReclaimableBytes -= 6 * gb
		room := planChecked(t, s)
		if len(room.Starts) != 2 || room.Starts[0].Job != job.ID || room.Starts[1].Job != cpu.ID {
			t.Fatalf("both should fit with 6 GiB left: %+v", room.Starts)
		}
		ram.ReclaimableBytes++
		d := NewDelivery(t0, s.Policy, m, s.Jobs)
		if why, _ := d.Check(room.Starts[0]); why != "" {
			t.Fatal(why)
		}
		if why, _ := d.Check(room.Starts[1]); !strings.Contains(why, "immediately free") {
			t.Errorf("late CPU offer invalidated an earlier grant: %q", why)
		}
		// The next pass sees the launch as a real grant. Preview and
		// placement must still agree until the worker reports its start.
		st := room.Starts[0]
		host := m
		host.Running = append(slices.Clone(m.Running), contract.RunningAttempt{
			Ref: contract.AttemptRef{Job: job.ID, Attempt: 1}, Machine: m.ID, Class: job.Class,
			Expected: st.Expected, Cores: st.Cores, Devices: st.Devices, Launching: true,
		})
		a := &host.Running[1]
		next := job
		next.State, next.Running = contract.StateRunning, a
		if why := ReservationBlocker(&host, "", st.Devices); why != "" {
			t.Fatalf("worker cannot accept the protected grant: %s", why)
		}
		if why := ResourceWait(&contract.View{At: t0}, host, cpu, cpu.Variants[0], contract.Estimate{}); !strings.Contains(why, "immediately free") {
			t.Errorf("preview missed the shared launch: %q", why)
		}
		if p := planChecked(t, snapshot([]contract.MachineView{host}, peer, next, cpu)); startOf(p, cpu.ID) != nil {
			t.Fatal("granted CPU work before the shared launch")
		}
		a.Stopping = true
		if why, _ := NewDelivery(t0, s.Policy, host, []contract.JobView{peer, next, cpu}).Check(room.Starts[1]); !strings.Contains(why, "immediately free") {
			t.Fatal("treated a stop request as proof the pending launch had ended")
		}
		a.Stopping = false
		a.Launching, a.StartedAt = false, t0
		if p := planChecked(t, snapshot([]contract.MachineView{host}, peer, next, cpu)); startOf(p, cpu.ID) == nil {
			t.Fatalf("held CPU work after startup: %+v", p.Reasons)
		}
	})
	other := cardJob("other", "cuda", 1, 1, 31, 0)
	run(&m, &other, t0.Add(-time.Minute), "cuda:0")
	s := snapshot([]contract.MachineView{m}, peer, other, job, cpuJob("cpu", 1, 2))
	if p := planChecked(t, s); startOf(p, job.ID) != nil || startOf(p, "cpu") == nil {
		t.Fatalf("59 available, 5 immediately free: %+v, %+v", p.Starts, p.Reasons)
	}
	ram.ReclaimableBytes = 11 * gb // 48 free, including the 4 GiB reserve
	s.Jobs = s.Jobs[:3]
	p := planChecked(t, s)
	st := startOf(p, job.ID)
	if st == nil {
		t.Fatalf("exact fit after reclaim: %+v", p.Reasons)
	}
	ram.ReclaimableBytes++
	if why, _ := NewDelivery(t0, s.Policy, m, s.Jobs).Check(*st); !strings.Contains(why, "immediately free") {
		t.Fatalf("stale offer: %q", why)
	}
	m.Running = append(m.Running, contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: job.ID, Attempt: 1}, Devices: st.Devices, Expected: st.Expected,
	})
	if NewDelivery(t0, s.Policy, m, s.Jobs).ResendFits(st.Expected, st.Whole, st.Devices) {
		t.Fatal("resent a grant after immediate RAM fell below its reservation")
	}
}

func TestMeasuredDeviceContentionPreservesRankedFill(t *testing.T) {
	m := node("gpu", 8, 64, card{"cuda:0", "cuda", 16}, card{"cuda:1", "cuda", 16})
	m.SetupPermits = 5 // make device room the binding constraint
	measured := func(i int, cardGiB uint64) contract.JobView {
		j := cardJob(fmt.Sprintf("projection-%d", i), "cuda", 1, 1, 2, cardGiB)
		known(&j, m.ID, 0, 20*time.Second, time.Second, 1)
		key := contract.RouteKey{Machine: m.ID}
		e := j.Estimates[key]
		e.DeviceTiming = contract.DeviceTiming{Solo: 8 * time.Second, Shared: 32 * time.Second, SoloSpread: time.Second, SharedSpread: 3 * time.Second}
		j.Estimates[key] = e
		return j
	}
	// Even a slowdown that reduces aggregate throughput cannot remove a
	// ranked start when only one unified device is available (MY-70).
	t.Run("unified", func(t *testing.T) {
		u := node(m.ID, 8, 64)
		u.Inventory.Kind.MemoryLayout = "unified"
		u.Inventory.Kind.Platforms = append(u.Inventory.Kind.Platforms, "cuda")
		u.Inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Unified: true}}
		u.SetupPermits = 3
		pair := []contract.JobView{measured(0, 0), measured(1, 0)}
		pair[1].Work = pair[0].Work
		cpu := cpuJob("cpu", 1, 2)
		p := planChecked(t, snapshot([]contract.MachineView{u}, pair[0], pair[1], cpu))
		if len(p.Starts) != 3 || startOf(p, cpu.ID) == nil {
			t.Fatalf("expected both GPU jobs and CPU work: %+v, %+v", p.Starts, p.Reasons)
		}
		for _, job := range pair {
			st := startOf(p, job.ID)
			if st == nil || st.Whole || st.Expected["ram"] != 2*gb || len(st.Expected) != 1 {
				t.Fatalf("expected one unified memory charge: %+v", st)
			}
		}
		if !slices.ContainsFunc(p.Starts, func(s contract.Start) bool {
			return strings.Contains(s.Why, "8s solo, 32s shared (peers at placement: 1)")
		}) {
			t.Fatalf("missing contention evidence: %+v", p.Starts)
		}
	})
	var jobs []contract.JobView
	for i := range 5 {
		jobs = append(jobs, measured(i, 6))
	}
	p := planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	if len(p.Starts) != 4 || p.Starts[0].Devices[0] == p.Starts[1].Devices[0] || startOf(p, jobs[4].ID) != nil {
		t.Fatalf("expected two solo starts then two shared starts: %+v", p.Starts)
	}
	// The free card is the only possible route for a larger job. Sharing
	// must still win when it lets both ranks start.
	occupied := node("gpu", 8, 64, card{"cuda:0", "cuda", 16}, card{"cuda:1", "cuda", 16})
	resident := cardJob("running", "cuda", 1, 1, 2, 6)
	run(&occupied, &resident, t0, "cuda:0")
	scarce := cardJob("scarce", "cuda", 1, 1, 2, 16)
	scarce.PinDevice = "cuda:1"
	urgent := jobs[0]
	urgent.Priority = "urgent"
	mixed := planChecked(t, snapshot([]contract.MachineView{occupied}, resident, urgent, scarce))
	if len(mixed.Starts) != 2 || mixed.Starts[0].Job != urgent.ID || mixed.Starts[0].Devices[0] != "cuda:0" {
		t.Fatalf("contention preference displaced a pinned job: %+v", mixed.Starts)
	}
	peer := node("peer", 8, 64, card{"cuda:0", "cuda", 16})
	known(&urgent, peer.ID, 0, 16*time.Second, time.Second, 1)
	scarce.Allowed = []string{occupied.ID}
	mixed = planChecked(t, snapshot([]contract.MachineView{occupied, peer}, resident, urgent, scarce))
	if len(mixed.Starts) != 2 || mixed.Starts[0].Machine != peer.ID {
		t.Fatalf("expected fastest placement preserving both starts: %+v", mixed.Starts)
	}
	// The peer on card zero should finish before the urgent job's
	// command begins. Setup plus a solo run beats the other host.
	known(&resident, occupied.ID, 0, 8*time.Second, time.Second, 1)
	known(&urgent, peer.ID, 0, 26*time.Second, time.Second, 1)
	key := contract.RouteKey{Machine: occupied.ID}
	estimate := urgent.Estimates[key]
	estimate.Setup = 10 * time.Second
	urgent.Estimates[key] = estimate
	mixed = planChecked(t, snapshot([]contract.MachineView{occupied, peer}, resident, urgent, scarce))
	if len(mixed.Starts) != 2 || mixed.Starts[0].Machine != occupied.ID || mixed.Starts[0].Devices[0] != "cuda:0" || startOf(mixed, scarce.ID) == nil {
		t.Fatalf("lost faster route or pinned start during setup: %+v", mixed.Starts)
	}
	// Snapshot after a restart. One process finished, leaving its peer on card zero.
	for i := 1; i < 4; i++ {
		run(&m, &jobs[i], t0, p.Starts[i].Devices...)
	}
	refill := planChecked(t, snapshot([]contract.MachineView{m}, jobs[1:]...))
	if st := startOf(refill, jobs[4].ID); st == nil || st.Devices[0] != p.Starts[0].Devices[0] {
		t.Fatalf("missed refill: %+v", refill)
	}
}

func TestMeasuredFillKeepsNextRankInShadow(t *testing.T) {
	// Every intermediate job can slide to the preceding free host. All
	// those moves are necessary to preserve the last pinned rank.
	for _, ids := range [][]string{{"a", "b", "c"}, {"a", "b", "c", "d"}, {"a", "b", "c", "d", "e", "f"}} {
		var hosts []contract.MachineView
		for _, id := range ids {
			hosts = append(hosts, node(id, 1, 8, card{"cuda:0", "cuda", 8}))
		}
		choices := [][]string{{"a", "b"}, {"a", "c"}}
		for i := 3; i < len(ids); i++ {
			choices = append(choices, ids[i-1:i+1])
		}
		choices = append(choices, ids[len(ids)-1:], []string{"b"})
		var jobs []contract.JobView
		for i, allowed := range choices {
			j := cardJob(fmt.Sprint(i), "cuda", 1, 1, 1, 8)
			j.Allowed = allowed
			j.Queued = t0.Add(time.Duration(i-len(choices)) * time.Minute)
			for _, id := range allowed {
				solo := 16 * time.Second
				if id == "c" {
					solo = 4 * time.Second
				}
				known(&j, id, 0, solo, time.Second, 1)
				key := contract.RouteKey{Machine: id}
				e := j.Estimates[key]
				e.DeviceTiming = contract.DeviceTiming{Solo: solo, Shared: 4 * solo, SoloSpread: time.Second}
				j.Estimates[key] = e
			}
			jobs = append(jobs, j)
		}
		pl := planChecked(t, snapshot(hosts, jobs...))
		for i, id := range append([]string{"b", "a"}, ids[2:]...) {
			if st := startOf(pl, jobs[i].ID); st == nil || st.Machine != id {
				t.Fatalf("rank %d lost placement on %s: %+v", i, id, pl.Starts)
			}
		}
	}
}

func TestMeasuredFillMovesSharedCardTogether(t *testing.T) {
	var hosts []contract.MachineView
	for _, id := range []string{"a", "b", "c", "d"} {
		m := node(id, 1, 16, card{"cuda:0", "cuda", 8})
		if id == "c" {
			m = node(id, 2, 16, card{"cuda:0", "cuda", 8})
			m.SetupPermits = 2
		}
		hosts = append(hosts, m)
	}
	var jobs []contract.JobView
	for i, allowed := range [][]string{{"a", "b"}, {"b", "c"}, {"c", "d"}, {"c"}} {
		size := []uint64{8, 3, 3, 8}[i]
		j := cardJob(fmt.Sprint(i), "cuda", 1, 1, 1, size)
		j.Queued = t0.Add(time.Duration(i-4) * time.Minute)
		j.Allowed = allowed
		for _, id := range allowed {
			solo := 30 * time.Second
			if id == "b" && i == 0 || id == "c" {
				solo = 20 * time.Second
			}
			known(&j, id, 0, solo, time.Second, 1)
			key := contract.RouteKey{Machine: id}
			e := j.Estimates[key]
			e.DeviceTiming = contract.DeviceTiming{Solo: solo, Shared: solo + 5*time.Second, SoloSpread: time.Second, SharedSpread: time.Second}
			j.Estimates[key] = e
		}
		jobs = append(jobs, j)
	}
	pl := planChecked(t, snapshot(hosts, jobs...))
	for i, id := range []string{"a", "b", "d", "c"} {
		if st := startOf(pl, jobs[i].ID); st == nil || st.Machine != id {
			t.Fatalf("rank %d lost %s: %+v, %v", i, id, pl.Starts, pl.Reasons[jobs[3].ID])
		}
	}

	// A blocked pair on a separate card must not spend the exchange
	// budget rearranging unrelated CPU jobs before the last rank.
	for _, id := range []string{"e", "f", "g", "h"} {
		m := node(id, 4, 16)
		if id == "e" {
			m = node(id, 4, 16, card{"cuda:0", "cuda", 8})
		}
		m.SetupPermits = 4
		hosts = append(hosts, m)
	}
	tail := jobs[3]
	jobs = jobs[:3]
	for i := range 7 {
		j := cpuJob(fmt.Sprintf("cpu%d", i), 1, 1)
		if i == 0 {
			// Even a portable CPU job here cannot free GPU memory.
			j.Allowed = []string{"e", "f"}
			known(&j, "e", 0, 10*time.Second, time.Second, 1)
			known(&j, "f", 0, 30*time.Second, time.Second, 1)
		} else {
			j.Allowed = []string{hosts[5+(i-1)%3].ID}
		}
		jobs = append(jobs, j)
	}
	for _, id := range []string{"fixed", "blocked", "blocked-again"} {
		j := cardJob(id, "cuda", 1, 1, 1, 5)
		j.Allowed = []string{"e"}
		jobs = append(jobs, j)
	}
	jobs = append(jobs, tail)
	for i := range jobs {
		jobs[i].Queued = t0.Add(time.Duration(i-len(jobs)) * time.Minute)
	}
	pl = planChecked(t, snapshot(hosts, jobs...))
	if len(pl.Starts) != len(jobs)-2 || startOf(pl, "blocked") != nil || startOf(pl, "blocked-again") != nil {
		t.Fatalf("expected only the fixed card conflict to wait: %+v", pl.Starts)
	}
}

func TestHolderAfterSharedPeerLeaves(t *testing.T) {
	m := node("a", 8, 64, card{"cuda:0", "cuda", 16})
	j := cardJob("running", "cuda", 1, 1, 2, 6)
	known(&j, m.ID, 0, 20*time.Second, time.Second, 1)
	key := contract.RouteKey{Machine: m.ID}
	e := j.Estimates[key]
	e.DeviceTiming = contract.DeviceTiming{Solo: 8 * time.Second, Shared: 32 * time.Second}
	j.Estimates[key] = e
	t.Run("setup does not count as shared execution on replan", func(t *testing.T) {
		// Four solo seconds remain. With two more solo seconds,
		// the last quarter takes eight seconds at the shared rate.
		for _, tc := range []struct {
			setup, overlap, want time.Duration
			legacy               bool
		}{
			{2 * time.Second, 0, 10 * time.Second, false},
			{6 * time.Second, 0, 4 * time.Second, false},
			{2 * time.Second, 2 * time.Second, 16 * time.Second, false},
			{0, 0, 16 * time.Second, false},
			{2 * time.Second, 0, 16 * time.Second, true},
		} {
			host := node("a", 8, 64, card{"cuda:0", "cuda", 16})
			running := j
			running.LegacyPlan = tc.legacy
			run(&host, &running, t0.Add(-4*time.Second), "cuda:0")
			host.Sample.Attempts[0].DeviceOverlap = tc.overlap
			peer := cardJob("peer", "cuda", 1, 1, 2, 6)
			known(&peer, host.ID, 0, time.Minute, time.Second, 1)
			run(&host, &peer, t0, "cuda:0")
			host.Running[1].Launching = true
			if tc.setup > 0 {
				host.Running[1].ForecastStart = t0.Add(tc.setup)
			}
			peer.Running = &host.Running[1]
			s := snapshot([]contract.MachineView{host}, running, peer)
			holders := newPass(&s).byID[host.ID].holders
			i := slices.IndexFunc(holders, func(h *holder) bool { return h.a.Ref.Job == running.ID })
			if i < 0 || !holders[i].end.Equal(t0.Add(tc.want)) {
				t.Errorf("wrong remaining duration for %+v: %+v", tc, holders)
			}
		}
	})
	t.Run("short peer finishes during setup", func(t *testing.T) {
		for _, delay := range []time.Duration{8 * time.Second, 10 * time.Second} {
			for _, reverse := range []bool{false, true} {
				host := node("a", 8, 64, card{"cuda:0", "cuda", 24})
				host.SetupPermits = 3
				slow := cardJob("slow", "cuda", 1, 1, 2, 6)
				setup := e
				setup.Setup = delay
				slow.Estimates = map[contract.RouteKey]contract.Estimate{key: setup}
				jobs := []contract.JobView{j, slow}
				if reverse {
					slices.Reverse(jobs)
				}
				s := snapshot([]contract.MachineView{host}, slices.Clone(jobs)...)
				p := newPass(&s)
				room := p.byID[host.ID]
				for i := range jobs {
					job := &jobs[i]
					r := p.routeNow(p.jobs[job.ID], 0, room)
					if r.est.Duration != e.DeviceTiming.Solo {
						t.Errorf("%s setup %v: priced %v with no command overlap", job.ID, delay, r.est.Duration)
					}
					p.take(r, r.devices)
					run(&host, job, t0, "cuda:0")
					if job.ID == slow.ID {
						job.Running.Launching = true
						job.Running.ForecastStart = t0.Add(delay)
						host.Running[i] = *job.Running
					}
				}
				replan := snapshot([]contract.MachineView{host}, jobs...)
				for _, m := range []*machine{room, newPass(&replan).byID[host.ID]} {
					for _, h := range m.holders {
						if got := h.end.Sub(h.start); got != e.DeviceTiming.Solo {
							t.Errorf("%s setup %v reverse %v: forecast %v, want solo", h.jobID(), delay, reverse, got)
						}
					}
				}
			}
		}
	})
	t.Run("third grant extends the first command into the next", func(t *testing.T) {
		host := node("a", 8, 64, card{"cuda:0", "cuda", 24})
		host.SetupPermits = 3
		slow := cardJob("slow", "cuda", 1, 1, 2, 6)
		setup := e
		setup.Setup = 10 * time.Second
		slow.Estimates = map[contract.RouteKey]contract.Estimate{key: setup}
		third := cardJob("third", "cuda", 1, 1, 2, 6)
		known(&third, host.ID, 0, 6*time.Second, time.Second, 1)
		s := snapshot([]contract.MachineView{host}, slow, j, third)
		p := newPass(&s)
		room := p.byID[host.ID]
		for _, job := range s.Jobs {
			r := p.routeNow(p.jobs[job.ID], 0, room)
			p.take(r, r.devices)
		}
		// The third command ends before slow starts, but it slows
		// the first one enough to overlap slow's launch.
		for _, h := range room.holders {
			if h.jobID() == slow.ID && h.end.Sub(h.start) != e.DeviceTiming.Shared {
				t.Fatalf("later command missed its revised peer: %+v", h)
			}
		}
	})
	t.Run("same pass setup permits solo progress", func(t *testing.T) {
		host := node("a", 8, 64, card{"cuda:0", "cuda", 24})
		host.SetupPermits = 3
		waiting := cardJob("waiting", "cuda", 1, 1, 2, 6)
		slow := e
		slow.Setup = 10 * time.Second
		waiting.Estimates = map[contract.RouteKey]contract.Estimate{key: slow}
		next := cardJob("next", "cuda", 1, 1, 2, 6)
		next.Estimates = map[contract.RouteKey]contract.Estimate{key: e}
		for _, setup := range []time.Duration{0, 6 * time.Second} {
			estimate := e
			estimate.Setup = setup
			next.Estimates[key] = estimate
			s := snapshot([]contract.MachineView{host}, waiting, next)
			p := newPass(&s)
			machine := p.byID[host.ID]
			r := p.routeNow(p.jobs[waiting.ID], 0, machine)
			p.take(r, r.devices)
			r = p.routeNow(p.jobs[next.ID], 0, machine)
			want := 8 * time.Second
			if setup > 0 {
				want = 20 * time.Second // four solo seconds, then half a shared run
			}
			if r.est.Duration != want {
				t.Errorf("setup %v: run %v, want %v", setup, r.est.Duration, want)
			}
		}
	})
	t.Run("earliest command wins across three grants", func(t *testing.T) {
		for _, setup := range []time.Duration{2 * time.Second, 7 * time.Second, contract.Unknown} {
			host := node("a", 8, 64, card{"cuda:0", "cuda", 24})
			host.SetupPermits = 3
			running := j
			run(&host, &running, t0.Add(-4*time.Second), "cuda:0")
			peer := cardJob("peer", "cuda", 1, 1, 2, 6)
			known(&peer, host.ID, 0, time.Minute, time.Second, 1)
			run(&host, &peer, t0, "cuda:0")
			host.Running[1].Launching = true
			host.Running[1].ForecastStart = t0.Add(6 * time.Second)
			peer.Running = &host.Running[1]
			next := cardJob("next", "cuda", 1, 1, 2, 6)
			estimate := e
			estimate.Setup = setup
			next.Estimates = map[contract.RouteKey]contract.Estimate{key: estimate}
			s := snapshot([]contract.MachineView{host}, running, peer, next)
			p := newPass(&s)
			machine := p.byID[host.ID]
			first := machine.holders[0]
			r := p.routeNow(p.jobs[next.ID], 0, machine)
			p.take(r, r.devices)
			want := 4 * time.Second
			if setup == contract.Unknown {
				want = 16 * time.Second
			} else if setup < want {
				want = 10 * time.Second
			}
			if !first.end.Equal(t0.Add(want)) {
				t.Errorf("setup %v: remaining %v, want %v", setup, first.end.Sub(t0), want)
			}
		}
	})
	t.Run("peer joins after seven solo seconds", func(t *testing.T) {
		host := node("a", 8, 64, card{"cuda:0", "cuda", 16})
		running := j
		run(&host, &running, t0.Add(-7*time.Second), "cuda:0")
		peer := cardJob("peer", "cuda", 1, 1, 2, 6)
		known(&peer, host.ID, 0, time.Minute, time.Second, 1)
		s := snapshot([]contract.MachineView{host}, running, peer)
		p := newPass(&s)
		machine := p.byID[host.ID]
		first := machine.holders[0]
		r := p.routeNow(p.jobs[peer.ID], 0, machine)
		p.take(r, r.devices)
		want := t0.Add(4 * time.Second)
		if !first.end.Equal(want) {
			t.Errorf("same pass end %v, want %v", first.end, want)
		}
		run(&host, &peer, t0, "cuda:0")
		host.Sample.At = t0.Add(2 * time.Second)
		host.Sample.Attempts[0].DeviceOverlap = 2 * time.Second
		s = snapshot([]contract.MachineView{host}, running, peer)
		s.Now = t0.Add(2 * time.Second)
		for _, h := range newPass(&s).byID[host.ID].holders {
			if h.a.Ref.Job == running.ID && !h.end.Equal(want) {
				t.Errorf("later pass end %v, want %v", h.end, want)
			}
		}
	})
	run(&m, &j, t0.Add(-15*time.Second), "cuda:0")
	m.Sample.Attempts[0].DeviceOverlap = 15 * time.Second
	s := snapshot([]contract.MachineView{m}, j)
	// 15/32 of the work is done. The remaining 17/32 takes 4.25s solo.
	if end := newPass(&s).byID[m.ID].holders[0].end; !end.Equal(t0.Add(4250 * time.Millisecond)) {
		t.Fatalf("lost shared progress after peer exit: %v", end)
	}
	s.Now = t0.Add(5 * time.Second)
	if end := newPass(&s).byID[m.ID].holders[0].end; !end.IsZero() {
		t.Fatalf("overdue forecast promised release: %v", end)
	}
}

func TestDeviceTimingBeforeBackfill(t *testing.T) {
	m := node("a", 8, 64, card{"cuda:0", "cuda", 16}, card{"cuda:1", "cuda", 16})
	running := cardJob("running", "cuda", 1, 4, 2, 6)
	running.Class = "production"
	known(&running, m.ID, 0, time.Minute, time.Second, 1)
	run(&m, &running, t0.Add(-48*time.Second), "cuda:0")
	head := cpuJob("head", 8, 2)
	head.Class = "production"
	low := cardJob("low", "cuda", 1, 1, 2, 6)
	low.Preemptible = true
	known(&low, m.ID, 0, 8*time.Second, time.Second, 1)
	key := contract.RouteKey{Machine: m.ID}
	e := low.Estimates[key]
	e.DeviceTiming = contract.DeviceTiming{Solo: 8 * time.Second, Shared: 32 * time.Second}
	low.Estimates[key] = e
	// A known release fence, independent of any additional opening claims.
	try := func() []*route {
		s := snapshot([]contract.MachineView{m}, running, head, low)
		p := newPass(&s)
		host := p.byID[m.ID]
		waiting := p.routeNow(p.jobs[head.ID], 0, host)
		host.fences = []*fence{host.fenceFor(waiting, t0.Add(12*time.Second), true, func(*holder) bool { return true })}
		return p.startOptions(p.routeNow(p.jobs[low.ID], 0, host))
	}
	low.PinDevice = "cuda:0"
	if try()[0].startable() {
		t.Error("shared run exceeds opening")
	}
	low.PinDevice = ""
	e.Duration = e.DeviceTiming.Shared
	low.Estimates[key] = e
	options := try()
	if len(options) != 1 || !options[0].startable() || options[0].devices[0] != "cuda:1" || !options[0].backfill {
		t.Errorf("expected only solo backfill, got %d options, first %+v", len(options), options[0])
	}
}
