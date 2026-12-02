package myce

import "testing"

// A card's stop line is never its cold admission floor (b70, 2026-12-02). An
// unmeasured XPU is unknown (0) and stops only on a measured physical reserve
// crossing (#2643); another unmeasured card's line is the whole card.
func TestUnmeasuredCardStopExpectationIsNeverTheFloor(t *testing.T) {
	cold := func() Job {
		return Job{Memory: &MemoryPools{Card: &memoryPoolEstimate{TypicalGB: minimumHostMemoryGB, ChargeGB: minimumHostMemoryGB, Learned: true,
			Evidence: memoryEstimateEvidence{Level: "unknown"}}}}
	}
	if got := stopExpectedCard(cold(), "cuda", 24); got != 24 {
		t.Fatalf("unmeasured card stop line %g GiB, want the 24 GiB card", got)
	}
	if got := stopExpectedCard(cold(), "xpu", 24); got != 0 {
		t.Fatalf("unmeasured XPU stop line %g GiB, want unknown (0)", got)
	}
	floor := cold()
	floor.Spec.Needs.MinDeviceMemoryGB = 6
	floor.Memory.Card.ChargeGB, floor.Memory.Card.TypicalGB = 6, 6
	for _, platform := range []string{"cuda", "xpu"} {
		if got := stopExpectedCard(floor, platform, 24); got != 6 {
			t.Fatalf("%s declared floor stop line %g GiB, want 6", platform, got)
		}
	}
	measured := cold()
	measured.Memory.Card.ChargeGB, measured.Memory.Card.TypicalGB = 14, 14
	measured.Memory.Card.Evidence = memoryEstimateEvidence{Level: "exact", Runs: 3}
	for _, platform := range []string{"cuda", "xpu"} {
		if got := stopExpectedCard(measured, platform, 24); got != 14 {
			t.Fatalf("%s measured stop line %g GiB, want 14", platform, got)
		}
	}
}
