package plan

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"mycelium/v7/contract"
)

// An immediate start occupies a permit. A copy waiting for a checkpoint
// needs its compute reserved in the preview but has no setup in flight.
func TestReplicaAdmissionPermits(t *testing.T) {
	check := func(t *testing.T, holders, resumable, free, copies, permits, limit int) {
		t.Helper()
		m := node("worker", holders+free, 64)
		m.SetupPermits = permits
		var jobs []contract.JobView
		for i := range holders {
			h := cpuJob(fmt.Sprintf("holder%d", i), 1, 1)
			h.Resumable = i < resumable
			run(&m, &h, t0)
			jobs = append(jobs, h)
		}
		for i := range copies {
			j := cpuJob(fmt.Sprintf("copy%02d", i), 1, 1)
			j.Replica, j.Class, j.Group, j.GroupLimit = true, "interactive", "set", limit
			jobs = append(jobs, j)
		}
		s := snapshot([]contract.MachineView{m}, jobs...)
		s.AdmitReplicas = "set"
		p := New().Plan(s)
		// Main admits immediate starts up to the setup or group limit.
		// Once all permits are busy it waits for the next report. With
		// a permit left, each resumable holder can free one more core.
		available := min(copies, limit)
		setup := contract.SetupLimit(permits)
		starts := min(available, free, setup)
		releasing := 0
		if starts < setup {
			releasing = min(available-starts, resumable)
		}
		for i, j := range jobs[holders:] {
			start := startOf(p, j.ID) != nil
			wait := p.Reasons[j.ID].Code == contract.ReasonReleasing
			if start != (i < starts) || wait != (i >= starts && i < starts+releasing) || len(p.Stops) != releasing {
				t.Fatalf("holders=%d resumable=%d free=%d copies=%d permits=%d limit=%d: want %d immediate and %d after release, got %d starts, %d stops and %s for %s",
					holders, resumable, free, copies, permits, limit, starts, releasing, len(p.Starts), len(p.Stops), p.Reasons[j.ID].Code, j.ID)
			}
		}
	}
	t.Run("three checkpoint releases with default permits", func(t *testing.T) {
		check(t, 3, 3, 0, 3, 0, 3)
	})
	t.Run("generated sets", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(3295, 70))
		for range 256 {
			holders := 1 + rng.IntN(8)
			check(t, holders, rng.IntN(holders+1), rng.IntN(5), 1+rng.IntN(12), rng.IntN(6), 1+rng.IntN(12))
		}
	})
}
