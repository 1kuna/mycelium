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

	// The attempt started under s1. A stop made at an earlier revision, or
	// for s1 after the worker came back as s2, doesn't apply; nor does a
	// preparation at an earlier revision.
	attempt := h.Jobs["j"].Attempts[0].Number
	stop := func(rev uint64, session string) placement.Plan {
		return placement.Plan{Stops: []placement.Stop{{Job: "j", Attempt: attempt, Machine: "w", Cause: "priority",
			Fence: placement.Fence{Revision: rev, Machine: "w", Session: session, Job: "j", Attempt: attempt}}}}
	}
	h.apply(stop(h.Rev-1, "s1"), "")
	h.Machines["w"].Report.Session = "s2"
	h.apply(stop(h.Rev, "s1"), "")
	h.apply(placement.Plan{Prepares: []placement.Prepare{{Job: "j", Machine: "w", Environment: "e",
		Fence: placement.Fence{Revision: h.Rev - 1, Machine: "w", Session: "s2", Job: "j"}}}}, "w")
	if a := h.Jobs["j"].Attempts[0]; a.Stopping || len(h.Machines["w"].Preparing) != 0 {
		t.Fatalf("stale stop or preparation applied: %+v %+v", a, h.Machines["w"].Preparing)
	}
	h.apply(stop(h.Rev, "s2"), "")
	if !h.Jobs["j"].Attempts[0].Stopping {
		t.Fatal("a current stop didn't apply")
	}
}
