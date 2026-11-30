package myce

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestPlacementPreferencesReplaySharedHostBacklog(t *testing.T) {
	q, clock := fixture(t)
	shared := sharedHostFixture(t, q)
	shared.CapabilityProfile.OS, shared.CapabilityProfile.Arch = "darwin", "arm64"
	shared.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
	if _, err := q.ChangeHostMaintenance(shared.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	check(t, q, shared, nil)
	a := cpuMachine("dedicated-a", "dedicated-a", "cpu", 8, 24)
	b := cpuMachine("dedicated-b", "dedicated-b", "cpu", 8, 24)
	for _, m := range []*Machine{&a, &b} {
		m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "darwin", "arm64"
		check(t, q, *m, nil)
	}

	// Replay nine legacy jobs that each named the shared host. An oversized
	// estimate on one job exercises the same path as an ordinary hint.
	ids := map[string]bool{}
	for i := range 9 {
		s := cpuSpec(1, 1)
		s.Name = fmt.Sprintf("native-check-%d", i)
		s.Class, s.Priority = "batch", ""
		s.AllowedMachines = []string{shared.ID}
		s.Targets = []ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}
		if i == 0 {
			s.Needs.MemoryGB = 1000
		}
		ids[submit(t, q, s).ID] = true
	}
	if got := check(t, q, shared, nil).Job; got != nil {
		t.Fatal("shared-host admission policy changed", got.ID)
	}
	counts := map[string]int{}
	for range 9 {
		clock.Advance(time.Second)
		for _, m := range []Machine{a, b} {
			if got := check(t, q, m, nil).Job; got != nil {
				if !ids[got.ID] || !strings.Contains(got.Placement.Reason, "allowed_machines") {
					t.Fatal("unexpected placement", got.ID, got.Placement)
				}
				if got.Spec.Name == "native-check-0" && !strings.Contains(got.Placement.Reason, "memory hints") {
					t.Fatal("missed oversized hint disclosure", got.Placement)
				}
				counts[m.ID]++
				delete(ids, got.ID)
				finish(t, q, got, true)
			}
		}
	}
	if len(ids) != 0 || counts[a.ID] == 0 || counts[b.ID] == 0 {
		t.Fatalf("got %v placements and %d still queued", counts, len(ids))
	}
}

func TestPlacementPreferenceAndHardPin(t *testing.T) {
	for _, reason := range []string{"", "architecture: requires a physical fixture", "data_residency: files must stay on this worker"} {
		t.Run(reason, func(t *testing.T) {
			q, clock := fixture(t)
			a, b := measuredCPUWorker("preferred", 8, 32), measuredCPUWorker("alternate", 8, 24)
			check(t, q, a, nil)
			check(t, q, b, nil)
			s := cpuSpec(1, 1)
			s.AllowedMachines = []string{a.ID}
			s.RequirementReasons = map[string]string{"host": reason}
			j := submit(t, q, s)
			if got := check(t, q, b, nil).Job; got != nil {
				t.Fatal("idle preferred worker was bypassed", got.ID)
			}
			if got := check(t, q, a, nil).Job; got == nil || got.ID != j.ID {
				t.Fatal("preferred worker did not get job")
			}
			if _, err := q.ChangeHostMaintenance(a.ID, HostMaintenanceRequest{Action: "drain", DrainOwner: "operator"}); err != nil {
				t.Fatal(err)
			}
			j = submit(t, q, s)
			clock.Advance(time.Second)
			got := check(t, q, b, nil).Job
			if reason == "" && (got == nil || got.ID != j.ID) {
				t.Fatal("unreasoned pin blocked the idle worker", got)
			}
			if reason != "" && got != nil {
				t.Fatal("hard pin was relaxed", got.ID)
			}
		})
	}
}

func TestPlacementPreferenceSelectsQualifiedExtensionVariant(t *testing.T) {
	for _, constraint := range []string{"", "target", "backend:fake"} {
		t.Run(constraint, func(t *testing.T) {
			q, _ := fixture(t)
			e, gpu, cpu := variantsFixture(t, true)
			if err := q.AddExtension(e); err != nil {
				t.Fatal(err)
			}
			check(t, q, cpu, nil)
			s := variantSpec(e, "experiment")
			s.Needs.Platform = Platform{Required: []string{"fake"}}
			s.Targets = []ExecutionTarget{machineTarget(&gpu)}
			if constraint != "" {
				s.RequirementReasons = map[string]string{constraint: "architecture: this work requires the corresponding implementation"}
			}
			j := submit(t, q, s)
			got := check(t, q, cpu, nil).Job
			if constraint == "" {
				if got == nil || got.ID != j.ID || !strings.Contains(got.Placement.Reason, "targets, needs.platform") {
					t.Fatal("qualified alternate variant did not replace soft selectors", got)
				}
			} else if got != nil {
				t.Fatal("qualified alternate variant bypassed the hard selector", got.ID)
			}
		})
	}
}

func TestPlacementPreferenceDoesNotGuessPlainCommandTarget(t *testing.T) {
	for _, portable := range []bool{false, true} {
		t.Run(fmt.Sprint(portable), func(t *testing.T) {
			q, _ := fixture(t)
			m := measuredCPUWorker("cpu-alternate", 8, 24)
			m.CapabilityProfile.Arch = "arm64"
			check(t, q, m, nil)
			s := cpuSpec(1, 1)
			s.Targets = []ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}}
			s.Portable = portable
			j := submit(t, q, s)
			got := check(t, q, m, nil).Job
			if portable {
				if got == nil || got.ID != j.ID || !strings.Contains(got.Placement.Reason, "targets") {
					t.Fatal("portable same-OS command did not use idle architecture", got)
				}
			} else {
				if got != nil {
					t.Fatal("queue guessed command compatibility", got.ID)
				}
				if err := q.Tick(); err != nil {
					t.Fatal(err)
				}
				n := job(t, q, j.ID).PlacementNotice
				if n == nil || !strings.Contains(n.Fix, "arm64") {
					t.Fatal("unverified target could not be safely widened and needs an alert", n)
				}
			}
		})
	}
}
