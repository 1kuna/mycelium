package plan

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"mycelium/v7/contract"
)

func TestSharedRecipeScratch(t *testing.T) {
	check := func(t *testing.T, free []int, scratch int, protect bool) {
		t.Helper()
		var workers []contract.MachineView
		for i, room := range free {
			m := node(fmt.Sprintf("m%d", i), 8, 32, card{"cuda:0", "cuda", 16})
			m.Prewarm = true
			m.Sample.Disk[0].FreeBytes = m.Sample.Disk[0].FloorBytes + uint64(room)*gb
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
		s.ProtectOpenings = protect
		p := New().Plan(s)
		if !slices.Contains(p.PrewarmJobs[first.PinHost], first.ID) {
			t.Fatal("first job did not select the active recipe")
		}
		chosen := p.Environments[second.ID].Machine
		fits := slices.Max(free) >= scratch
		if !fits {
			if p.DiskNeed[chosen] != second.Variants[0].MinScratch || slices.Contains(p.PrewarmJobs[chosen], second.ID) {
				t.Fatalf("room %v scratch %d: missing reclamation on %s, needs %v, selections %v", free, scratch, chosen, p.DiskNeed, p.PrewarmJobs)
			}
			return
		}
		for i, m := range workers {
			if m.ID == chosen && free[i] >= scratch && slices.Contains(p.PrewarmJobs[chosen], second.ID) {
				return
			}
		}
		t.Fatalf("room %v scratch %d: infeasible selection on %s, jobs %v", free, scratch, chosen, p.PrewarmJobs)
	}
	t.Run("prepare on peer", func(t *testing.T) {
		check(t, []int{2, 20}, 8, false)
		check(t, []int{2, 20}, 8, true)
	})
	t.Run("ask for reclamation", func(t *testing.T) {
		check(t, []int{2}, 8, false)
		check(t, []int{2}, 8, true)
	})
	t.Run("generated", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(3295, 3240))
		for range 256 {
			free := make([]int, 2+rng.IntN(4))
			for i := range free {
				free[i] = 1 + rng.IntN(24)
			}
			check(t, free, 1+rng.IntN(28), false)
		}
	})
}
