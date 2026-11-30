package myce

import (
	"strings"
	"testing"
	"time"
)

func TestExtensionPreparationWaitingReasonShowsFailure(t *testing.T) {
	e := compositionExtension(t, false)
	m := machine("worker", "fake")
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = e.Variants[0].Target.OS, e.Variants[0].Target.Arch
	m.EnvironmentBuilder = true
	m.EnvironmentReports = []EnvironmentReport{{Key: extensionPreparationKey(e, &m), State: "failed", Error: "download stalled"}}
	j := &Job{Spec: Spec{ExtensionCheck: &ExtensionCheckRequest{Work: "extension:" + e.Name}}, Extensions: []Extension{e}}
	reason := environmentWaitingReason(j, &m)
	if !strings.Contains(reason, extensionKey(e)) || !strings.Contains(reason, "download stalled") || !strings.Contains(reason, "blocked") {
		t.Fatalf("waiting cause missing: %q", reason)
	}
}

func TestStartedPreparationKeepsExactWorkerSlot(t *testing.T) {
	q, clock := fixture(t)
	m := m3Machine()
	m.EnvironmentBuilder = true
	recipe := binaryRecipe(t, "fake")
	if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"tools": {"fake": recipe}}}); err != nil {
		t.Fatal(err)
	}
	machineCheck(t, q, m)
	need := spec("experiment")
	need.Needs.HostMemoryGB = 1
	need.Needs.GPU = &GPUSelection{Devices: []string{"1"}}
	need.RequirementReasons = map[string]string{"device": "architecture: exercise the selected physical test target"}
	need.Environment.Name = "tools"
	requester := submit(t, q, need)
	offer := machineCheck(t, q, m).EnvironmentPlan
	if len(offer) != 1 || offer[0].Launch == nil || offer[0].Launch.Device != "1" {
		t.Fatalf("missing first preparation on device 1: %+v", offer)
	}
	launch := *offer[0].Launch
	if err := q.AuthorizeLaunch(launch); err != nil {
		t.Fatal(err)
	}

	// The original job loses its only target while the started build still
	// owns the worker. A second job needs the same key on the sibling card.
	changeDevice(t, q, m.HostID, "1", "disable")
	need.Needs.GPU = &GPUSelection{Devices: []string{"0"}}
	sibling := submit(t, q, need)
	var delayed HostLaunch
	if err := q.update(func() error {
		view := allocationMachine(q.s.Machines[m.ID], []string{"0"})
		delayed = q.issuePreparationFor(view, "environment", recipe.Key, sibling)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.AuthorizeLaunch(delayed); err == nil {
		t.Fatal("delayed sibling offer acquired an already started worker slot")
	}
	ready := need
	ready.Environment.Name = ""
	waiting := submit(t, q, ready)
	clock.Advance(time.Second)
	m.EnvironmentReports = []EnvironmentReport{{Key: recipe.Key, Attempt: launch.Attempt, State: "building"}}
	reply := machineCheck(t, q, m)
	if got := reply.EnvironmentPlan; len(got) != 1 || got[0].Launch.Attempt != launch.Attempt {
		t.Fatalf("sibling target took a started worker slot: %+v", got)
	}
	assertWait := func(want string) {
		t.Helper()
		got, err := q.jobSnapshot(waiting.ID)
		if err != nil || got.Hold == nil || got.Hold.Kind != "waiting_for_builder" ||
			!strings.Contains(got.Hold.Detail, launch.Attempt) || !strings.Contains(got.Hold.Detail, want) || strings.Contains(got.Hold.Detail, requester.ID) {
			t.Fatalf("wait must describe exact build custody independently of its requester: %+v, %v", got.Hold, err)
		}
	}
	assertWait("worker reports building")

	if _, err := q.CancelJob(requester.ID); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	m.EnvironmentReports[0] = EnvironmentReport{Key: recipe.Key, Attempt: "another-attempt", State: "paused"}
	if got := machineCheck(t, q, m); len(got.EnvironmentPlan) != 0 || len(got.Attempts) != 0 {
		t.Fatalf("a different attempt cannot release started custody: %+v", got)
	}
	assertWait("waiting for exact preparation release")

	clock.Advance(time.Second)
	m.EnvironmentReports[0].Attempt = launch.Attempt
	m.Environments = []string{recipe.Key}
	if got := assignedJob(machineCheck(t, q, m)); got == nil {
		t.Fatal("worker could not assign after the exact report released preparation")
	}
}

func TestNoEligibleHostNamesPlacementRefusals(t *testing.T) {
	q, clock := fixture(t)
	accelerator := m3Machine()
	peer := cpuMachine("cpu-peer", "cpu-peer", "cpu", 8, 32)
	machineCheck(t, q, accelerator)
	machineCheck(t, q, peer)
	changeDevice(t, q, accelerator.HostID, "0", "disable")
	changeDevice(t, q, accelerator.HostID, "1", "disable")
	need := spec("experiment")
	need.Needs.Platform = Platform{Required: []string{"fake"}}
	need.Needs.Memory, need.Needs.HostMemoryGB = "auto", 0
	j := submit(t, q, need)
	clock.Advance(time.Second)
	got, err := q.jobSnapshot(j.ID)
	if err != nil || got.Hold == nil || got.Hold.Kind != "no_eligible_host" {
		t.Fatalf("expected no eligible host: %+v, %v", got.Hold, err)
	}
	for _, want := range []string{"machine/0: device admission is closed", "machine/1: device admission is closed", "cpu-peer: platform"} {
		if !strings.Contains(got.Hold.Detail, want) {
			t.Errorf("missing %q in %q", want, got.Hold.Detail)
		}
	}
}
