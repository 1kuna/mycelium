package placement_test

import (
	"flag"
	"os"
	"strings"
	"testing"

	"mycelium/internal/scenario"
)

// queueCore names the scenarios whose promises live in the queue core, which
// the harness does not model. They run against the real queue in
// internal/myce; the planner supplies only their reason or move.
var queueCore = []string{
	"Production/preemption_waits_for_exact_release_and_resumes_a_saver",    // checkpoint files
	"Production/release_frees_capacity_while_publishing_on_fan-out",        // fan-out pieces
	"Placement/a_scarce_route_moves_a_saver_only_to_a_qualified_idle_peer", // checkpoints and yield-stop; the move is TestYield…
	"Waits/permanent_target_alert_follows_the_planner_wait",                // stored alert transitions
	"Waits/failed_recipe_alert_follows_the_waiting_route",                  // stored alert transitions
	"Waits/previous-release_worker_upgrade_unblocks_checkpoint_model_continuity",
	"Waits/timed_pause_expires_with_the_same_receipt",
	"Waits/expired_wait_is_terminal_and_cannot_start_later",
}

func TestMain(m *testing.M) {
	flag.Parse()
	if f := flag.Lookup("test.skip"); f != nil && f.Value.String() == "" {
		// The skip pattern matches one level per slash.
		suites, names := []string{}, []string{}
		for _, path := range queueCore {
			suite, name, _ := strings.Cut(path, "/")
			suites, names = append(suites, suite), append(names, name)
		}
		_ = f.Value.Set("^TestScenario$/^(" + strings.Join(suites, "|") + ")$/^(" + strings.Join(names, "|") + ")$")
	}
	os.Exit(m.Run())
}

// TestScenario drives the placement scenarios against the new planner
// through the harness. The same files run against the current queue in
// internal/myce.
func TestScenario(t *testing.T) { scenario.RunPlacement(t, openHarness) }
