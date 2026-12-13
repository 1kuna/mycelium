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
