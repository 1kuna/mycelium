package plan

import (
	"encoding/json"
	"reflect"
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
				s.ProtectOpenings = true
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
		s.ProtectOpenings = true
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
	s.ProtectOpenings = true
	original := planChecked(t, s).Openings[head.ID]
	if original == nil {
		t.Fatal("no initial opening")
	}
	s.Jobs[1].Opening = original
	disk := &s.Machines[0].Sample.Disk[0]
	disk.FreeBytes = disk.FloorBytes + 4*gb
	if planChecked(t, s).Openings[head.ID] != original {
		t.Fatal("lost viable opening")
	}
	disk.FreeBytes--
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
	s.ProtectOpenings = true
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
	m.Sample.Disk[0].FreeBytes = m.Sample.Disk[0].FloorBytes + 4*gb - 1
	check(true)
	m.Sample.Disk[0].FreeBytes++
	check(false)
	s.Jobs[2].State = contract.StatePaused
	check(true)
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
	s.ProtectOpenings = true
	p := planChecked(t, s)
	a, b := p.Openings[first.ID], p.Openings[second.ID]
	if a == nil || b == nil || len(a.Devices) != 1 || len(b.Devices) != 1 || a.Devices[0] == b.Devices[0] ||
		len(p.Starts) != 0 || len(p.Prewarm) != 0 {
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
