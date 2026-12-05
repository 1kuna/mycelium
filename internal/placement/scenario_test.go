package placement_test

import (
	"flag"
	"os"
	"regexp"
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

// notYet names the scenario assertions the planner can't carry until the
// swap (milestone 3), each with why. They run against the current queue.
var notYet = []string{
	// The status renderer's wording and hold kinds ("needs_you",
	// "memory_wait", the holder named); the planner's reason carries the
	// same decision in its own words.
	"Admission/a_head_that_can_never_fit_does_not_fence_the_host",
	"Admission/a_cold_job_waits_for_a_measured_holder_to_release_the_unified_host",
	"Admission/a_measured_job_names_the_cold_holder_that_has_the_unified_host_alone",
	"Custody/a_learned_card_peak_above_the_card's_capacity_needs_the_submitter",
	// Not built in the planner or harness yet: fan-out pieces and their
	// disk_headroom reason, CPU fallback, the "ci" isolation spelling and
	// the worker leave route.
	"Custody/a_fan-out_stage_short_of_disk_names_the_headroom_and_moves_to_room",
	"Custody/accelerator_work_with_a_CPU_fallback_prefers_a_card_and_falls_back_to_CPU",
	"Custody/ci_isolation_runs_only_on_a_worker_that_offers_it",
	"Custody/a_heavier_project's_work_starts_first_at_equal_use",
}

func TestMain(m *testing.M) {
	flag.Parse()
	if f := flag.Lookup("test.skip"); f != nil && f.Value.String() == "" {
		// The skip pattern matches one level per slash.
		suites, names := []string{}, []string{}
		for _, path := range append(queueCore, notYet...) {
			suite, name, _ := strings.Cut(path, "/")
			suites, names = append(suites, suite), append(names, regexp.QuoteMeta(name))
		}
		_ = f.Value.Set("^TestScenario$/^(" + strings.Join(suites, "|") + ")$/^(" + strings.Join(names, "|") + ")$")
	}
	os.Exit(m.Run())
}

// TestScenario drives the placement scenarios against the new planner
// through the harness. The same files run against the current queue in
// internal/myce.
func TestScenario(t *testing.T) { scenario.RunPlacement(t, openHarness) }
