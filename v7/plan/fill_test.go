package plan

import (
	"fmt"
	"slices"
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

func TestMeasuredDeviceContentionPreservesRankedFill(t *testing.T) {
	m := node("gpu", 8, 64, card{"cuda:0", "cuda", 16}, card{"cuda:1", "cuda", 16})
	m.SetupPermits = 5 // make device room the binding constraint
	var jobs []contract.JobView
	for i := range 5 {
		j := cardJob(fmt.Sprintf("projection-%d", i), "cuda", 1, 1, 2, 6)
		known(&j, m.ID, 0, 20*time.Second, time.Second, 1)
		key := contract.RouteKey{Machine: m.ID}
		e := j.Estimates[key]
		e.DeviceTiming = contract.DeviceTiming{Solo: 8 * time.Second, Shared: 32 * time.Second, SoloSpread: time.Second, SharedSpread: 3 * time.Second}
		j.Estimates[key] = e
		jobs = append(jobs, j)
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
	// Snapshot after a restart. One process finished, leaving its peer on card zero.
	for i := 1; i < 4; i++ {
		run(&m, &jobs[i], t0, p.Starts[i].Devices...)
	}
	refill := planChecked(t, snapshot([]contract.MachineView{m}, jobs[1:]...))
	if st := startOf(refill, jobs[4].ID); st == nil || st.Devices[0] != p.Starts[0].Devices[0] {
		t.Fatalf("missed refill: %+v", refill)
	}
}
