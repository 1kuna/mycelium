package placement_test

import (
	"fmt"
	"testing"

	"mycelium/internal/placement"
	"mycelium/internal/scenario"
)

// BenchmarkPlace is one plan on the cost fixture (scenario.CostScript):
// twelve hosts and 500 live jobs, as the harness holds them after the replay,
// then the same waiting work grown to 5,000 jobs, with and without half of it
// a paused fan-out (paused jobs are fitted on every machine for Plan.Here).
func BenchmarkPlace(b *testing.B) {
	var h *harness
	var snap placement.Snapshot
	_, err := scenario.Replay(b.Context(), "", func(_ string, clock *scenario.Clock) (scenario.Backend, error) {
		h, _ = newHarness("", clock)
		return h.backend(), nil
	}, scenario.CostScript(), scenario.ReplayOptions{Finally: func() { snap = h.snapshot() }})
	if err != nil {
		b.Fatal(err)
	}
	var waiting []placement.Job
	live := 0
	for _, j := range snap.Jobs {
		if n := len(j.Attempts); n > 0 && j.Attempts[n-1].Live {
			live++
		} else {
			waiting = append(waiting, j)
		}
	}
	b.Logf("%d machines, %d jobs, %d running", len(snap.Machines), len(snap.Jobs), live)
	for _, size := range []int{500, 5000} {
		for _, paused := range []int{0, size / 2} {
			s := snap
			s.Jobs = append([]placement.Job(nil), snap.Jobs...)
			for i := 0; len(s.Jobs) < size; i++ {
				j := waiting[i%len(waiting)]
				j.ID = fmt.Sprintf("%s-copy%d", j.ID, i)
				s.Jobs = append(s.Jobs, j)
			}
			for i := len(s.Jobs) - paused; i < len(s.Jobs); i++ {
				if n := len(s.Jobs[i].Attempts); n == 0 || !s.Jobs[i].Attempts[n-1].Live {
					s.Jobs[i].Paused = true
				}
			}
			b.Run(fmt.Sprintf("jobs=%d/paused=%d", size, paused), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					placement.Place(s, h.clock)
				}
			})
		}
	}
}
