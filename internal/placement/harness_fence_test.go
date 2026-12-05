package placement_test

import (
	"path/filepath"
	"testing"
	"time"

	"mycelium/internal/placement"
	"mycelium/internal/scenario"
)

// The harness applies a plan as the queue adapter must: an action applies
// only while the queue revision and the worker session it was planned at
// still hold.
func TestHarnessAppliesOnlyFencedActions(t *testing.T) {
	clock := &scenario.Clock{}
	clock.Advance(time.Hour)
	h := &harness{path: filepath.Join(t.TempDir(), "facts.json"), clock: clock, facts: facts{Jobs: map[string]*job{}, Machines: map[string]*machine{},
		History: map[string][]placement.Run{}, Disabled: map[string]string{}, HostOff: map[string]bool{}, LastStop: map[string]time.Time{}}}
	h.Machines["w"] = &machine{Seen: clock.Now(), Report: scenario.Machine{ID: "w", HostID: "w", Session: "s1", HostMemoryMeasured: true,
		HostAvailableMemoryGB: 8, CapabilityProfile: &scenario.CapabilityProfile{OS: "linux", Arch: "amd64", LogicalCPUs: 4, SystemMemoryBytes: 8 << 30}}}
	spec := scenario.Spec{Project: "p", Name: "n"}
	spec.Run.Command = []string{"true"}
	h.Jobs["j"] = &job{ID: "j", State: "queued", Queued: clock.Now(), Waiting: clock.Now(), Rev: 1, Spec: spec}
	plan := func() placement.Plan { return placement.Place(h.snapshot(), h.clock) }

	stale := plan()
	h.Rev++ // Another fact changed after the plan was made.
	if offers := h.apply(stale, "w"); len(offers) != 0 || h.Jobs["j"].State != "queued" {
		t.Fatalf("applied at a moved revision: %+v", offers)
	}
	stale = plan()
	h.Machines["w"].Report.Session = "s2" // The worker restarted.
	if offers := h.apply(stale, "w"); len(offers) != 0 {
		t.Fatalf("applied to a previous worker session: %+v", offers)
	}
	h.Machines["w"].Report.Session = "s1"
	if offers := h.apply(plan(), "w"); len(offers) != 1 || h.Jobs["j"].State != "running" {
		t.Fatalf("a current plan: %+v", offers)
	}

	// The attempt started under s1. A stop made at an earlier revision
	// doesn't apply. After the worker comes back as s2, a stop fenced to the
	// new process doesn't reach the old process's attempt (finding 5, round
	// 3); one fenced to the attempt's own session does. Nor does a
	// preparation at an earlier revision.
	attempt := h.Jobs["j"].Attempts[0].Number
	stop := func(rev uint64, session string) placement.Plan {
		return placement.Plan{Stops: []placement.Stop{{Job: "j", Attempt: attempt, Machine: "w", Cause: "priority",
			Fence: placement.Fence{Revision: rev, Machine: "w", Session: session, Job: "j", Attempt: attempt}}}}
	}
	h.apply(stop(h.Rev-1, "s1"), "")
	h.Machines["w"].Report.Session = "s2"
	h.apply(stop(h.Rev, "s2"), "")
	h.apply(placement.Plan{Prepares: []placement.Prepare{{Job: "j", Machine: "w", Environment: "e",
		Fence: placement.Fence{Revision: h.Rev - 1, Machine: "w", Session: "s2", Job: "j"}}}}, "w")
	if a := h.Jobs["j"].Attempts[0]; a.Stopping || len(h.Machines["w"].Preparing) != 0 {
		t.Fatalf("stale stop or preparation applied: %+v %+v", a, h.Machines["w"].Preparing)
	}
	h.apply(stop(h.Rev, "s1"), "")
	if !h.Jobs["j"].Attempts[0].Stopping {
		t.Fatal("a stop fenced to the attempt's own session didn't apply")
	}
}

// The planner's Silent is the queue's own freshness classification
// (workerSuspect), not a fixed threshold. The fixture's stand-in uses each
// worker's advertised period: one expected check-in plus one missed-arrival
// confirmation.
func TestHarnessSilentIsTheQueueClassification(t *testing.T) {
	clock := &scenario.Clock{}
	clock.Advance(time.Hour)
	m := &machine{Report: scenario.Machine{ID: "w"}, Seen: clock.Now(), Period: 2 * time.Second}
	h := &harness{clock: clock}
	clock.Advance(3 * time.Second)
	if h.silent(m) {
		t.Fatal("a worker advertising a 2 s period is fresh at 3 s")
	}
	clock.Advance(2 * time.Second)
	if !h.silent(m) {
		t.Fatal("a worker advertising a 2 s period is silent at 5 s")
	}
	h.suspect = func() map[string]bool { return map[string]bool{"w": false} }
	if h.silent(m) {
		t.Fatal("the queue's classification decides when it is supplied")
	}
}
