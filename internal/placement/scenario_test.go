package placement_test

import (
	"testing"

	"mycelium/internal/scenario"
)

// TestScenario drives the placement scenarios against the new planner
// through the harness. The same files run against the current queue in
// internal/myce.
func TestScenario(t *testing.T) { scenario.RunPlacement(t, openHarness) }
