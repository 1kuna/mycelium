package plan

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"mycelium/v7/contract"
)

func TestSharedRecipeScratch(t *testing.T) {
	check := func(t *testing.T, free []int, scratch int) {
		t.Helper()
		var workers []contract.MachineView
		for i, room := range free {
			m := node(fmt.Sprintf("m%d", i), 8, 32, card{"cuda:0", "cuda", 16})
			m.Prewarm = true
			m.Sample.Disk[0].RoomBytes = uint64(room) * gb
			if i == 0 {
				m.Environments = map[string]contract.EnvironmentPreparation{"shared": {State: contract.EnvironmentBuilding}}
			}
			workers = append(workers, m)
		}
		first := cardJob("first", "cuda", 1, 1, 1, 1)
		first.PinHost = workers[0].ID
		first.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "shared"}
		second := cardJob("second", "cuda", 1, 1, 1, 1)
		second.Variants[0].Environment = first.Variants[0].Environment
		second.Variants[0].MinScratch = uint64(scratch) * gb
		s := snapshot(workers, first, second)
		p := New().Plan(s)
		if !slices.Contains(jobsOn(p, first.PinHost), first.ID) {
			t.Fatal("first job did not select the active recipe")
		}
		chosen := p.Environments[second.ID].Machine
		fits := slices.Max(free) >= scratch
		if !fits {
			if p.DiskNeed[chosen] != second.Variants[0].MinScratch || slices.Contains(jobsOn(p, chosen), second.ID) {
				t.Fatalf("room %v scratch %d: missing reclamation on %s, needs %v, selections %v", free, scratch, chosen, p.DiskNeed, p.Builds)
			}
			return
		}
		for i, m := range workers {
			if m.ID == chosen && free[i] >= scratch && slices.Contains(jobsOn(p, chosen), second.ID) {
				return
			}
		}
		t.Fatalf("room %v scratch %d: infeasible selection on %s, jobs %v", free, scratch, chosen, p.Builds)
	}
	t.Run("prepare on peer", func(t *testing.T) {
		check(t, []int{2, 20}, 8)
	})
	t.Run("ask for reclamation", func(t *testing.T) {
		check(t, []int{2}, 8)
	})
	t.Run("generated", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(3295, 3240))
		for range 256 {
			free := make([]int, 2+rng.IntN(4))
			for i := range free {
				free[i] = 1 + rng.IntN(24)
			}
			check(t, free, 1+rng.IntN(28))
		}
	})
}

func volumeWorker(id string, state, cache uint64) contract.MachineView {
	m := node(id, 8, 32)
	m.Sample.Disk = []contract.DiskVolume{
		{ID: "state", StateRoot: true, FreeBytes: 40*gb + state, RoomBytes: state, LentBytes: 60 * gb, TotalBytes: 100 * gb},
		{ID: "cache", CacheRoot: true, FreeBytes: 40*gb + cache, RoomBytes: cache, TotalBytes: 100 * gb, LentBytes: 60 * gb},
	}
	return m
}

func TestVolumeAdmission(t *testing.T) {
	t.Run("preparation charges the volumes its route uses", func(t *testing.T) {
		m := node("worker", 8, 32, card{"cuda:0", "cuda", 16})
		m.Prewarm = true
		m.Sample.Disk = volumeWorker(m.ID, 0, 8*gb).Sample.Disk
		j := cardJob("j", "cuda", 1, 1, 1, 1)
		j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "build", StagingEstimate: 3 * gb}
		for _, scratch := range []uint64{0, gb} {
			j.PrivateDisk.ScratchBytes = scratch
			s := snapshot([]contract.MachineView{m}, j)
			p := planChecked(t, s)
			d := NewDelivery(t0, s.Policy, m, s.Jobs)
			want := scratch == 0
			if (buildOn(p, m.ID) != nil) != want || (d.StageBlocker(j, "build") == "") != want {
				t.Fatalf("scratch %d: preparation selection or delivery disagrees with volume demand", scratch)
			}
		}
	})
	job := func(id string) contract.JobView {
		j := cpuJob(id, 1, 1)
		j.PrivateDisk = contract.DiskNeeds{InputBytes: 12 * gb, OutputBytes: gb}
		j.SetupDisk = &contract.SetupDisk{Copies: gb, Cache: map[string]uint64{"tree": 11 * gb}}
		return j
	}
	t.Run("only one disk can be relieved by the store", func(t *testing.T) {
		m := volumeWorker("a", 2*gb, gb)
		for i := range m.Sample.Disk {
			m.Sample.Disk[i].Idle = &contract.IdleDisk{}
		}
		s := snapshot([]contract.MachineView{m}, job("j"))
		s.StoreHost, s.StoreVolume = "a", "cache"
		if p := planChecked(t, s); p.ColdFree != 51*gb {
			t.Fatalf("cache alone: %d, %+v", p.ColdFree, p.Reasons)
		}
		s.Machines[0].Sample.Disk[0].RoomBytes = 0
		if p := planChecked(t, s); p.ColdFree != 0 {
			t.Fatalf("state is also full: %d", p.ColdFree)
		}
	})
	t.Run("reclaim every eligible peer", func(t *testing.T) {
		a, b, off := volumeWorker("a", 2*gb, gb), volumeWorker("b", 2*gb, 5*gb), volumeWorker("off", 2*gb, gb)
		off.Off = "maintenance"
		j := job("j")
		p := planChecked(t, snapshot([]contract.MachineView{a, b, off}, j))
		if len(p.VolumeNeed) != 2 || p.VolumeNeed["a"]["cache"] != 11*gb || p.VolumeNeed["b"]["cache"] != 11*gb || len(p.VolumeNeed["b"]) != 1 {
			t.Fatalf("volume requests: %v", p.VolumeNeed)
		}
		b.Sample.Disk[1].RoomBytes += 6 * gb
		p = planChecked(t, snapshot([]contract.MachineView{a, b, off}, j))
		if st := startOf(p, j.ID); st == nil || st.Machine != "b" || len(p.VolumeNeed) > 0 {
			t.Fatalf("start %v, requests %v", st, p.VolumeNeed)
		}
	})
	t.Run("cold peer must have a builder core", func(t *testing.T) {
		j := cardJob("j", "cuda", 1, 1, 1, 1)
		j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "recipe"}
		j.Variants[0].MinScratch = 4 * gb
		cold := node("cold", 8, 32, card{"cuda:0", "cuda", 16})
		cold.Prewarm = true
		cold.Sample.Disk = volumeWorker("cold", 8*gb, 8*gb).Sample.Disk
		warm := cold
		warm.ID, warm.Ready = "warm", []string{"recipe"}
		warm.Sample.Disk = volumeWorker("warm", gb, 8*gb).Sample.Disk
		for _, busy := range []bool{true, false} {
			if busy {
				cold.Sample.FreeCPUs = 0
			} else {
				cold.Sample.FreeCPUs = 8
			}
			p := planChecked(t, snapshot([]contract.MachineView{cold, warm}, j))
			if (buildOn(p, "cold") == nil) != busy || (p.VolumeNeed["warm"]["state"] == 4*gb) != busy {
				t.Fatalf("busy=%t preparation=%v needs=%v", busy, p.Builds, p.VolumeNeed)
			}
		}
	})
	t.Run("one download two private copies", func(t *testing.T) {
		a, b := job("a"), job("b")
		for _, state := range []uint64{4 * gb, 4*gb - 1} {
			m := volumeWorker("worker", state, 11*gb)
			s := snapshot([]contract.MachineView{m}, a, b)
			p := planChecked(t, s)
			if len(p.Starts) != 2 && state == 4*gb || len(p.Starts) != 1 && state < 4*gb {
				t.Fatalf("state %d starts %v", state, p.Starts)
			}
			d := NewDelivery(t0, s.Policy, m, s.Jobs)
			for _, st := range p.Starts {
				if why, _ := d.Check(st); why != "" {
					t.Fatalf("delivery disagreed: %s", why)
				}
			}
			if state < 4*gb && p.VolumeNeed[m.ID]["state"] != 4*gb {
				t.Fatalf("missing private copy: %v", p.VolumeNeed)
			}
		}
	})
	t.Run("archive retained during extraction", func(t *testing.T) {
		m := volumeWorker("worker", 2*gb, 7*gb)
		m.Sample.Disk[1].Writes = []contract.PendingWrite{{ID: 1, Content: "tree", Peak: 4 * gb}, {ID: 2, Content: "tree", Peak: 7 * gb, Remaining: 7 * gb}}
		j := job("j")
		s := snapshot([]contract.MachineView{m}, j)
		p := planChecked(t, s)
		if len(p.Starts) != 1 {
			t.Fatalf("charged downloaded bytes: %v", p.VolumeNeed)
		}
		m.Sample.Disk[1].RoomBytes--
		d := NewDelivery(t0, s.Policy, m, s.Jobs)
		if _, short := d.Check(p.Starts[0]); !short {
			t.Fatal("delivery spent pending extraction")
		}
	})
	t.Run("physical pool shared by both roots", func(t *testing.T) {
		m := volumeWorker("worker", 13*gb, 0)
		m.Sample.Disk = m.Sample.Disk[:1]
		m.Sample.Disk[0].CacheRoot = true
		j := job("j")
		s := snapshot([]contract.MachineView{m}, j)
		if len(planChecked(t, s).Starts) != 1 {
			t.Fatal("exact fit refused")
		}
		m.Sample.Disk[0].RoomBytes--
		if len(planChecked(t, s).Starts) != 0 {
			t.Fatal("spent the same volume twice")
		}
	})
}

// Replan from each changed report, and independently try to deliver
// the original grant or builder against that report.
func TestVolumeAdmissionTransitions(t *testing.T) {
	rng := rand.New(rand.NewPCG(47, 182))
	for i := range 256 {
		builder := i&1 != 0
		m := volumeWorker("worker", 32*gb, 32*gb)
		j := cpuJob("j", 1, 1)
		if builder {
			m = node("worker", 8, 32, card{"cuda:0", "cuda", 16})
			m.Sample.Disk = volumeWorker(m.ID, 32*gb, 32*gb).Sample.Disk
			m.Prewarm = true
			j = cardJob("j", "cuda", 1, 1, 1, 1)
			j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "build", StagingEstimate: 3 * gb}
		}
		j.Ephemeral = !builder && i&2 != 0
		j.SetupDisk = &contract.SetupDisk{Copies: gb, Cache: map[string]uint64{"tree": 5 * gb}}
		j.PrivateDisk = contract.DiskNeeds{InputBytes: 6 * gb, ScratchBytes: uint64(rng.IntN(5)) * gb}
		if i&4 != 0 {
			m.Sample.Disk = m.Sample.Disk[:1]
			m.Sample.Disk[0].CacheRoot = true
		}
		s := snapshot([]contract.MachineView{m}, j)
		first := planChecked(t, s)
		if builder && buildOn(first, m.ID) == nil || !builder && len(first.Starts) != 1 {
			t.Fatalf("%d: missing initial selection", i)
		}
		for k := range m.Sample.Disk {
			vol := &m.Sample.Disk[k]
			vol.RoomBytes = uint64(1+rng.IntN(14)) * gb
			if vol.CacheRoot && i&16 != 0 {
				vol.Writes = []contract.PendingWrite{{ID: 1, Content: "tree", Peak: 5 * gb, Remaining: uint64(rng.IntN(6)) * gb}}
			} else if vol.CacheRoot && i&32 != 0 {
				m.Cached = []string{"tree"}
			}
		}
		s.Machines[0] = m
		next := planChecked(t, s)
		d := NewDelivery(t0, s.Policy, m, s.Jobs)
		var planned, offered bool
		if builder {
			planned = buildOn(next, m.ID) != nil
			offered = d.StageBlocker(j, "build") == "" && d.AdmitPreparation(nil, "build", 3*gb, "") == ""
		} else {
			planned = len(next.Starts) == 1
			why, _ := d.Check(first.Starts[0])
			offered = why == ""
		}
		if planned != offered {
			t.Fatalf("%d: planned=%t offered=%t volumes=%+v", i, planned, offered, m.Sample.Disk)
		}
	}
}
