package plan

import (
	"encoding/json"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestPreparedOpeningStaggered(t *testing.T) {
	head := cpuJob("head", 2, 8)
	head.Queued = t0.Add(-2 * time.Hour)
	small := cpuJob("small", 1, 1)
	small.WallTime = time.Second
	small.Preemptible = true
	for _, tc := range []struct {
		name        string
		cores       int
		resident    bool
		wantClaim   bool
		wantSurplus bool
	}{
		{"staggered", 2, false, true, false},
		{"permanent", 2, true, false, true},
		{"spare", 3, false, true, true},
		{"mixed", 4, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			step := func(n int, now time.Time) contract.Plan {
				m := node("m", tc.cores, 32)
				jobs := []contract.JobView{head, small}
				if tc.cores > 2 && n < 2 {
					// The disjoint start from the first pass is still here.
					surplus := cpuJob("small", 1, 1)
					run(&m, &surplus, t0)
					jobs[1] = surplus
					jobs = append(jobs, cpuJob("refill", 1, 1))
				}
				if tc.resident {
					service := cpuJob("service", 1, 4)
					service.Class = "interactive"
					service.WallTime = time.Minute
					run(&m, &service, t0.Add(-time.Second))
					jobs = append(jobs, service)
				}
				for i := range n {
					active := cpuJob([]string{"a", "b"}[i], 1, 4)
					run(&m, &active, t0.Add(-time.Second))
					jobs = append(jobs, active)
				}
				s := snapshot([]contract.MachineView{m}, jobs...)
				s.Now = now
				return planChecked(t, s)
			}
			head.Opening = nil
			n := 2
			if tc.cores == 2 && tc.resident {
				n = 1
			}
			first := step(n, t0)
			if (startOf(first, small.ID) != nil) != (tc.cores > 2) {
				t.Fatalf("wrong initial surplus: %+v", first.Starts)
			}
			original := first.Openings[head.ID]
			if (original != nil) != tc.wantClaim || original != nil && len(original.Releases) != n {
				t.Fatalf("wrong initial opening: %+v", original)
			}
			data, err := json.Marshal(original)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(data, &head.Opening); err != nil {
				t.Fatal(err)
			}
			next := step(n-1, t0.Add(3*time.Hour))
			if !reflect.DeepEqual(original, next.Openings[head.ID]) || startOf(next, "refill") != nil || (startOf(next, small.ID) != nil) != (tc.wantSurplus && tc.cores == 2) {
				t.Fatalf("changed opening or surplus after first release: %+v", next)
			}
			last := step(0, t0.Add(4*time.Hour))
			if (startOf(last, head.ID) != nil) != tc.wantClaim {
				t.Fatalf("wrong final start: %+v", last)
			}
		})
	}
}

func TestPreparedOpeningSlots(t *testing.T) {
	for _, group := range []bool{false, true} {
		m := node("a", 2, 64)
		peer := node("b", 8, 64)
		active := cpuJob("active", 1, 4)
		active.Project = "other"
		run(&m, &active, t0)
		head := cpuJob("head", 2, 4)
		head.PinHost = "a"
		head.Queued = t0.Add(-2 * time.Hour)
		next := cpuJob("next", 1, 4)
		next.PinHost = "b"
		free := cpuJob("free", 1, 4)
		free.Project = "z"
		if group {
			head.Group, next.Group = "g", "g"
			head.GroupLimit, next.GroupLimit = 1, 1
		}
		s := snapshot([]contract.MachineView{m, peer}, active, head, next, free)
		if !group {
			s.Policy.Limits = map[string]int{"p": 1}
		}
		p := planChecked(t, s)
		if p.Openings[head.ID] == nil || startOf(p, "next") != nil || startOf(p, "free") == nil {
			t.Fatalf("group=%v: conflicting peer slot or blocked disjoint work: %+v", group, p)
		}
	}
}

func TestPreparedOpeningDiskAndPeer(t *testing.T) {
	head := cpuJob("head", 2, 4)
	head.Variants[0].MinScratch = 4 * gb
	head.Queued = t0.Add(-2 * time.Hour)
	refill := cpuJob("refill", 1, 1)
	a := node("a", 2, 32)
	active := cpuJob("active", 1, 1)
	run(&a, &active, t0)
	s := snapshot([]contract.MachineView{a}, active, head, refill)
	original := planChecked(t, s).Openings[head.ID]
	if original == nil {
		t.Fatal("no initial opening")
	}
	s.Jobs[1].Opening = original
	disk := &s.Machines[0].Sample.Disk[0]
	disk.RoomBytes = 4 * gb
	if planChecked(t, s).Openings[head.ID] != original {
		t.Fatal("lost viable opening")
	}
	disk.RoomBytes--
	p := planChecked(t, s)
	if p.Openings[head.ID] != nil || startOf(p, "refill") == nil || p.DiskNeed["a"] < 4*gb {
		t.Fatalf("disk deficit did not release compute: %+v", p)
	}
	s.Machines = append(s.Machines, node("peer", 2, 32))
	p = planChecked(t, s)
	if st := startOf(p, "head"); st == nil || st.Machine != "peer" {
		t.Fatalf("missed fitting peer: %+v", p.Starts)
	}
}

func TestPreparedOpeningDelivery(t *testing.T) {
	m := node("m", 4, 64)
	a, b := cpuJob("a", 1, 1), cpuJob("b", 1, 1)
	run(&m, &a, t0)
	run(&m, &b, t0)
	head := cpuJob("head", 3, 8)
	head.Queued = t0.Add(-time.Hour * 2)
	head.Variants[0].MinScratch = 4 * gb
	small := cpuJob("small", 1, 1)
	s := snapshot([]contract.MachineView{m}, a, b, head, small)
	p := planChecked(t, s)
	st := startOf(p, small.ID)
	if st == nil || len(st.AfterOpenings) != 1 || st.AfterOpenings[0] != head.ID {
		t.Fatalf("missing disjoint grant: %+v", p)
	}
	s.Jobs[2].Opening = p.Openings[head.ID]
	check := func(want bool) {
		t.Helper()
		d := NewDelivery(t0, s.Policy, m, s.Jobs)
		if why, _ := d.Check(*st); (why == "") != want {
			t.Fatalf("want offer %t, deficit %q", want, why)
		}
	}
	check(true)
	m.Sample.FreeCPUs = 1
	check(false)
	m.Sample.Disk[0].RoomBytes = 4*gb - 1
	check(true)
	m.Sample.Disk[0].RoomBytes++
	check(false)
	s.Jobs[2].State = contract.StatePaused
	check(true)
}

func TestOpeningReplayRestoresFractionalCores(t *testing.T) {
	m := node("m", 4, 64)
	a, b := cpuJob("a", 1, 1), cpuJob("b", 1, 1)
	run(&m, &a, t0)
	run(&m, &b, t0)
	head, small := cpuJob("head", 3, 8), cpuJob("small", 1, 1)
	head.Queued = t0.Add(-2 * time.Hour)
	for _, j := range []*contract.JobView{&head, &small} {
		known(j, m.ID, 0, time.Hour, time.Minute, 1)
		key := contract.RouteKey{Machine: m.ID}
		e := j.Estimates[key]
		e.Cores = 0.3
		if j == &head {
			e.Cores = 3.7
		}
		j.Estimates[key] = e
	}
	s := snapshot([]contract.MachineView{m}, a, b, head, small)
	pl := planChecked(t, s)
	st := startOf(pl, small.ID)
	if st == nil || st.Cores != 0.3 || !slices.Equal(st.AfterOpenings, []string{head.ID}) {
		t.Fatalf("expected a fractional grant beside an opening, got %+v", pl)
	}
	s.Jobs[2].Opening = pl.Openings[head.ID]
	for _, free := range []float64{2, 1.9} {
		m.Sample.FreeCPUs = free
		d := NewDelivery(t0, s.Policy, m, s.Jobs)
		want := ""
		if free < 2 {
			want = "behind " + head.ID
		}
		if why, _ := d.Check(*st); why != want {
			t.Fatalf("with %v cores free, deficit %q, want %q", free, why, want)
		}
		if want == "" {
			free -= st.Cores
		}
		if d.m.cpu != free {
			t.Fatalf("after delivery replay, %.17g cores free, want %.17g", d.m.cpu, free)
		}
	}
}

func TestPreparedOpeningsShareOneResidualAllocation(t *testing.T) {
	m := node("m", 5, 16, card{"cuda:0", "cuda", 8}, card{"cuda:1", "cuda", 8})
	m.Prewarm = true
	active := cpuJob("active", 4, 4)
	run(&m, &active, t0)
	first := cardJob("a", "cuda", 1, 2, 8, 8)
	second := cardJob("b", "cuda", 1, 2, 8, 8)
	small := cpuJob("c", 1, 1)
	cold := cardJob("d", "cuda", 1, 1, 1, 1)
	cold.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "build"}
	s := snapshot([]contract.MachineView{m}, active, first, second, small, cold)
	p := planChecked(t, s)
	a, b := p.Openings[first.ID], p.Openings[second.ID]
	if a == nil || b == nil || len(a.Devices) != 1 || len(b.Devices) != 1 || a.Devices[0] == b.Devices[0] ||
		len(p.Starts) != 0 || len(p.Builds) != 0 {
		t.Fatalf("double promised the device or RAM: %+v", p)
	}
	s.Jobs[1].Opening = a
	s.Jobs[2].Opening = b
	s.Jobs[3].Class = "production"
	p = planChecked(t, s)
	if startOf(p, small.ID) == nil || p.Openings[first.ID] == nil || p.Openings[second.ID] != nil {
		t.Fatalf("rank reversal should supersede only the conflicting claim: %+v", p)
	}
}

func TestOpeningResourceTransitions(t *testing.T) {
	// Each row starts with one unit of surplus beside a waiting head.
	// Take that unit away before delivery, then compare with a fresh plan.
	for _, change := range []string{"cores", "ram", "card", "setup", "scratch", "project", "group"} {
		t.Run(change, func(t *testing.T) {
			m := node("m", 4, 11, card{"cuda:0", "cuda", 9})
			m.Sample.Disk[0].RoomBytes = 5 * gb
			a, b := cpuJob("a", 1, 1), cpuJob("b", 1, 1)
			a.Project, b.Project = "other", "other"
			run(&m, &a, t0)
			run(&m, &b, t0)
			head := cardJob("head", "cuda", 1, 3, 8, 8)
			head.Queued = t0.Add(-2 * time.Hour)
			head.Variants[0].MinScratch = 4 * gb
			small := cardJob("small", "cuda", 1, 1, 1, 1)
			small.Variants[0].MinScratch = gb
			head.Group, small.Group = "g", "g"
			head.GroupLimit, small.GroupLimit = 2, 2
			s := snapshot([]contract.MachineView{m}, a, b, head, small)
			s.Policy.Limits = map[string]int{"p": 2}
			p := planChecked(t, s)
			st := startOf(p, "small")
			if st == nil || p.Openings["head"] == nil {
				t.Fatalf("no disjoint grant: %+v", p)
			}
			s.Jobs[2].Opening = p.Openings["head"]
			check := func(allow bool) {
				t.Helper()
				d := NewDelivery(t0, s.Policy, s.Machines[0], s.Jobs)
				if why, _ := d.Check(*st); (why == "") != allow {
					t.Fatalf("want delivery %v, got %q", allow, why)
				}
			}
			check(true)
			current := &s.Machines[0]
			switch change {
			case "cores":
				current.Sample.FreeCPUs--
			case "ram":
				current.Sample.Pools[0].FreeBytes -= 3 * gb
			case "card":
				current.Sample.Pools[1].FreeBytes -= gb
			case "setup":
				current.SetupPermits = 1
			case "scratch":
				current.Sample.Disk[0].RoomBytes -= gb
			case "project":
				s.Policy.Limits["p"] = 1
			case "group":
				s.Jobs[2].GroupLimit, s.Jobs[3].GroupLimit = 1, 1
			}
			check(false)
			if fresh := planChecked(t, s); fresh.Openings["head"] == nil || startOf(fresh, "small") != nil {
				t.Fatalf("fresh plan failed to protect opening: %+v", fresh)
			}
		})
	}
}

func TestOpeningPeerSlotAndOverdueRelease(t *testing.T) {
	m, peer := node("m", 2, 64), node("peer", 4, 64)
	active := cpuJob("holder", 1, 1)
	active.Project = "other"
	run(&m, &active, t0)
	head := cpuJob("head", 2, 4)
	head.PinHost = "m"
	head.Queued = t0.Add(-time.Hour * 2)
	other := cpuJob("peer", 1, 1)
	other.PinHost = "peer"
	s := snapshot([]contract.MachineView{m, peer}, active, head, other)
	s.Policy.Limits = map[string]int{"p": 2}
	p := planChecked(t, s)
	st := startOf(p, other.ID)
	if st == nil || p.Openings[head.ID] == nil {
		t.Fatal("missing peer or opening")
	}
	s.Jobs[1].Opening = p.Openings[head.ID]
	s.Policy.Limits["p"] = 1
	if why, _ := NewDelivery(t0, s.Policy, peer, s.Jobs).Check(*st); why == "" {
		t.Fatal("peer took protected slot after limit reduction")
	}

	room := NewDelivery(t0, s.Policy, peer, s.Jobs)
	room.IncludePeer(m)
	if why, _ := room.Check(*st); why == "" {
		t.Fatal("fresh remote opening lost its slot")
	}
	m.Off = "maintenance"
	room = NewDelivery(t0, s.Policy, peer, s.Jobs)
	room.IncludePeer(m)
	if why, _ := room.Check(*st); why != "" {
		t.Fatalf("offline peer withheld slot: %s", why)
	}

	stopping := cpuJob("stopping", 1, 1)
	run(&peer, &stopping, t0)
	stopping.Running.Stopping = true
	stopping.Running.ReleaseBy = t0.Add(time.Minute)
	peer.Running[0] = *stopping.Running
	s.Machines[1] = peer
	s.Jobs[1].Opening = nil
	s.Jobs = append(s.Jobs, stopping)
	s.Jobs[2].Project = "z"
	s.Jobs[2].PinHost = "m"
	saved := planChecked(t, s).Openings[head.ID]
	if saved == nil {
		t.Fatal("no slot claim before release deadline")
	}
	s.Now = stopping.Running.ReleaseBy
	s.Jobs[1].Opening = saved
	restored := planChecked(t, s)
	s.Jobs[1].Opening = nil
	fresh := planChecked(t, s)
	if restored.Openings[head.ID] != nil || startOf(restored, other.ID) == nil || !reflect.DeepEqual(restored.Starts, fresh.Starts) {
		t.Fatalf("overdue release credited after restore: %+v", restored)
	}
}

// Compare actual planner choices with offers reconstructed from a separate
// worker report. Both heads need a live holder's exit. The first is remote
// and competes with the second for slots, but not with the local probe.
func TestOpeningAdmissionDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(3274, 3288))
	var starts, refusals, builds, blocked, indirect int
	for i := range 400 {
		remote := node("remote", 6, 12)
		local := node("local", 6, 12, card{"cuda:0", "cuda", 8})
		local.Prewarm = true
		local.SetupPermits = 1 + rng.IntN(3)
		local.Sample.Disk[0].RoomBytes = uint64(4+rng.IntN(5)) * gb
		x, y := cpuJob("x", 3, 1), cpuJob("y", 3, 1)
		x.Project, y.Project = "holders", "holders"
		run(&remote, &x, t0)
		run(&local, &y, t0)
		first := cpuJob("first", 5, 8)
		second := cardJob("second", "cuda", 1, 4+rng.IntN(3), 8, 7)
		first.PinHost, second.PinHost = remote.ID, local.ID
		first.Stage, second.Stage = 3, 2
		first.Group, second.Group = "batch", "batch"
		first.GroupLimit = 1 + rng.IntN(2)
		second.GroupLimit = first.GroupLimit
		second.Variants[0].MinScratch = 4 * gb
		cold := cardJob("cold", "cuda", 1, 1, 1, 1)
		cold.PinHost, cold.Stage = local.ID, 1
		early := i%2 == 0
		if early {
			cold.Stage = 4
		}
		cold.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "image"}
		cold.Variants[0].MinScratch = 2 * gb
		probe := cardJob("probe", "cuda", 1, 1, 1, 1)
		probe.PinHost, probe.Project = local.ID, "z"
		probe.Variants[0].MinScratch = gb
		local.Sample.Pools[0].FreeBytes = uint64(7+rng.IntN(5)) * gb
		local.Sample.Pools[1].FreeBytes = uint64(7+rng.IntN(2)) * gb
		s := snapshot([]contract.MachineView{remote, local}, x, y, first, second, cold, probe)
		s.Policy.Limits = map[string]int{"p": 1 + rng.IntN(2)}
		pl := planChecked(t, s)
		var heads []string
		for j := range s.Jobs {
			id := s.Jobs[j].ID
			if o := pl.Openings[id]; o != nil {
				s.Jobs[j].Opening = o
				heads = append(heads, id)
			}
		}
		d := NewDelivery(t0, s.Policy, local, s.Jobs)
		d.IncludePeer(remote)
		before := heads
		if early {
			before = nil
		}
		built := d.AdmitPreparation(before, "image", 2*gb, "") == ""
		if built != (buildOn(pl, local.ID) != nil) {
			t.Fatalf("case %d early=%v: builder delivery %v, plan %+v", i, early, built, pl)
		}
		if built {
			builds++
		} else {
			blocked++
		}
		if built && pl.Openings[second.ID] != nil && (second.Variants[0].CPUCores+1 > 6 ||
			local.Sample.Disk[0].RoomBytes < 6*gb) {
			t.Fatalf("case %d promised the same cores or staging twice", i)
		}
		st := contract.Start{Job: probe.ID, Machine: local.ID, Cores: 1, Devices: []string{"cuda:0"},
			Expected: map[string]uint64{"ram": gb, "cuda:0": gb}, AfterOpenings: heads}
		planned := startOf(pl, probe.ID)
		if planned != nil {
			st = *planned
			if !slices.Equal(st.AfterOpenings, heads) {
				t.Fatalf("case %d lost preceding heads %v: %+v", i, heads, st)
			}
			starts++
		} else {
			refusals++
		}
		why, _ := d.Check(st)
		if (why == "") != (planned != nil) {
			t.Fatalf("case %d early=%v: delivery %q, plan %+v", i, early, why, pl)
		}
		if len(heads) == 2 && planned != nil {
			indirect++
			s.Policy.Limits["p"] = 1
			fresh := planChecked(t, s)
			next := NewDelivery(t0, s.Policy, local, s.Jobs)
			next.IncludePeer(remote)
			if built {
				next.AdmitPreparation(before, "image", 2*gb, "")
			}
			if why, _ := next.Check(st); (why == "") != (startOf(fresh, probe.ID) != nil) {
				t.Fatalf("case %d after slot reduction: %q, fresh %+v", i, why, fresh)
			}
		}
	}
	t.Logf("starts %d refusals %d builders %d blocked %d indirect %d", starts, refusals, builds, blocked, indirect)
	if min(starts, refusals, builds, blocked, indirect) == 0 {
		t.Fatal("missing admission outcome")
	}
}

func TestOpeningIndirectPeer(t *testing.T) {
	a, b := node("a", 4, 16), node("b", 4, 16)
	x, y := cpuJob("x", 2, 1), cpuJob("y", 2, 1)
	x.Project, y.Project = "holders", "holders"
	run(&a, &x, t0)
	run(&b, &y, t0)
	first, second := cpuJob("first", 3, 1), cpuJob("second", 3, 1)
	first.PinHost, second.PinHost = a.ID, b.ID
	other := cpuJob("other", 1, 1)
	other.PinHost, other.Project = b.ID, "z"
	s := snapshot([]contract.MachineView{a, b}, x, y, first, second, other)
	s.Policy.Limits = map[string]int{"p": 2}
	initial := planChecked(t, s)
	st := startOf(initial, other.ID)
	if st == nil || len(initial.Openings) != 2 {
		t.Fatalf("missing initial grant or heads: %+v", initial)
	}
	s.Jobs[2].Opening, s.Jobs[3].Opening = initial.Openings[first.ID], initial.Openings[second.ID]
	s.Machines[1].SetupPermits = 1
	// The local opening needs the last permit only when the remote head
	// leaves a second project slot. The grant itself is in another project.
	for _, limit := range []int{2, 1} {
		s.Policy.Limits["p"] = limit
		fresh := planChecked(t, s)
		d := NewDelivery(t0, s.Policy, s.Machines[1], s.Jobs)
		d.IncludePeer(a)
		why, _ := d.Check(*st)
		if (why == "") != (limit == 1) || (startOf(fresh, other.ID) != nil) != (limit == 1) {
			t.Fatalf("limit %d: delivery %q fresh %+v", limit, why, fresh)
		}
	}
}
