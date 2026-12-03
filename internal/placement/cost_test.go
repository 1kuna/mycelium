package placement_test

import (
	"testing"

	"mycelium/internal/placement"
	"mycelium/internal/scenario"
)

// BenchmarkPlace500 is one plan on the cost fixture (scenario.CostScript):
// twelve hosts and 500 live jobs, as the harness holds them after the replay.
// The old scheduler's placement scan on the same fixture is the comparison.
func BenchmarkPlace500(b *testing.B) {
	var h *harness
	var snap placement.Snapshot
	_, err := scenario.Replay(b.Context(), "", func(_ string, clock *scenario.Clock) (scenario.Backend, error) {
		h, _ = newHarness("", clock)
		return h.backend(), nil
	}, scenario.CostScript(), scenario.ReplayOptions{Finally: func() { snap = h.snapshot() }})
	if err != nil {
		b.Fatal(err)
	}
	live := 0
	for _, j := range snap.Jobs {
		if n := len(j.Attempts); n > 0 && j.Attempts[n-1].Live {
			live++
		}
	}
	b.Logf("%d machines, %d jobs, %d running", len(snap.Machines), len(snap.Jobs), live)
	b.ReportAllocs()
	for b.Loop() {
		placement.Place(snap, h.clock)
	}
}
