package myce

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Mixed shortages must describe both eligible hosts, regardless of whether
// the CPU-busy host also lacks RAM. The RAM fallback used to skip busy CPUs.
func TestQueuedReasonMixedCPUAndRAMTargets(t *testing.T) {
	for _, busyRAM := range []float64{32, 2} {
		t.Run(fmt.Sprint(busyRAM), func(t *testing.T) {
			q, clock := fixture(t)
			busy := cpuMachine("arm-host", "arm-host", "cpu", 8, busyRAM)
			busy.CapabilityProfile.Arch = "arm64"
			check(t, q, busy, nil)
			holderSpec := cpuSpec(8, 1)
			holderSpec.AllowedMachines = []string{busy.ID}
			holder := submit(t, q, holderSpec)
			if got := check(t, q, busy, nil).Job; got == nil || got.ID != holder.ID {
				t.Fatal("fixture did not reserve all cores", got)
			} else {
				holder = got
			}
			ram := cpuMachine("amd-host", "amd-host", "cpu", 8, 0.5)
			check(t, q, ram, nil)
			wrong := cpuMachine("unrelated", "unrelated", "cpu", 8, 0.5)
			wrong.CapabilityProfile.OS = "darwin"
			check(t, q, wrong, nil)
			s := cpuSpec(2, 0)
			s.Needs.MinHostMemoryGB = 4
			s.Targets = []ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}, {OS: "linux", Arch: "arm64", Platform: "cpu"}}
			j := submit(t, q, s)
			clock.Advance(time.Second)
			check(t, q, busy, holder)
			server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
			defer server.Close()
			receipt, err := (Client{URL: server.URL, Token: "test"}).GetJob(context.Background(), j.ID)
			if err != nil {
				t.Fatal(err)
			}
			q.mu.Lock()
			waitReason := q.waitReason(q.s.Jobs[j.ID])
			q.mu.Unlock()
			for _, reason := range []string{waitReason, job(t, q, j.ID).Reason, receipt.Reason} {
				for _, want := range []string{"arm-host: CPU capacity: 2 cores needed; 0 cores unreserved of 8 admitted", "amd-host: RAM needs 4.000 GiB, available 0.500 GiB"} {
					if !strings.Contains(reason, want) {
						t.Errorf("missing %q: %s", want, reason)
					}
				}
				if strings.Contains(reason, wrong.ID) {
					t.Errorf("unrelated target in reason: %s", reason)
				}
				if busyRAM == 2 && !strings.Contains(reason, "RAM needs 4.000 GiB, available 2.000 GiB") {
					t.Errorf("CPU shortage hid same-host RAM shortage: %s", reason)
				}
			}
			// A newly fitting target restores normal admission; diagnostics do
			// not turn another host's shortage into a scheduling restriction.
			ram.HostAvailableMemoryGB = 32
			if got := check(t, q, ram, nil).Job; got == nil || got.ID != j.ID {
				t.Fatal("fitting peer did not admit queued work", got)
			}
		})
	}
}

func TestQueuedReasonNetworkPreparationAndMemory(t *testing.T) {
	q, clock := fixture(t)
	recipe := binaryRecipe(t, "cpu")
	if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"download-tools": {"cpu": recipe}}}); err != nil {
		t.Fatal(err)
	}
	partial := cpuMachine("partial", "partial", "cpu", 8, 32)
	partial.EnvironmentBuilder = true
	partial.Capabilities = []string{"native_isolation_landlock", "native_network_partial"}
	check(t, q, partial, nil)
	shared := sharedHostFixture(t, q)
	shared.Capabilities = []string{"native_isolation_seatbelt", "native_network"}
	shared.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
	if _, err := q.ChangeHostMaintenance(shared.HostID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	check(t, q, shared, nil)
	full := cpuMachine("full", "full", "cpu", 8, 0.5)
	full.EnvironmentBuilder = true
	full.Capabilities = shared.Capabilities
	check(t, q, full, nil)
	s := cpuSpec(1, 0)
	s.Needs.Memory, s.Needs.Network, s.Isolation = "auto", true, "sandboxed"
	s.Environment.Name = "download-tools"
	// A cold probe now fits a small host's measured headroom. State an actual
	// lower requirement so this fixture still has a RAM shortage to explain.
	s.Needs.MinHostMemoryGB = 1
	j := submit(t, q, s)
	clock.Advance(time.Second)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	for _, reason := range []string{job(t, q, j.ID).Reason, queuedStatusReason(t, q, j.ID)} {
		for _, want := range []string{
			"partial: needs.network: true requires native_network",
			"interactive: shared host can only prepare a plain CPU command's locked pixi or uv environment",
			"full: RAM needs", "available 0.500 GiB", "memory pool estimate",
		} {
			if !strings.Contains(reason, want) {
				t.Errorf("missing %q: %s", want, reason)
			}
		}
		if strings.Contains(reason, "available for work") {
			t.Fatal("host availability hid job blockers", reason)
		}
	}
}

// A RAM shortage on another eligible host must not hide the occupied card on
// the host that has enough RAM (#537). Cover both shared and exclusive slots.
func TestQueuedReasonCardContentionWithOtherHostRAMShortage(t *testing.T) {
	for _, exclusive := range []bool{false, true} {
		t.Run(map[bool]string{false: "shared", true: "exclusive"}[exclusive], func(t *testing.T) {
			q, clock := fixture(t)
			m := sharedCUDA40GiBCard()
			var running []*Job
			if exclusive {
				s := sharedSpec("experiment", 17)
				s.Needs.Model = "served"
				running = []*Job{assignGPU(t, q, m, submit(t, q, s))}
			} else {
				a, b := sharedPair(t, q, m)
				running = []*Job{a, b}
			}
			other := sharedCUDA40GiBCard()
			other.ID, other.HostID, other.Session = "ram-short", "ram-short", "ram-short-session"
			other.HostAvailableMemoryGB = 0.5
			machineCheck(t, q, other)
			s := sharedSpec("experiment", 17)
			s.Needs.MinHostMemoryGB = 1
			j := submitMeasuredCardJob(t, q, m, s)
			clock.Advance(time.Second)
			if got := assignedJob(machineCheck(t, q, m, running...)); got != nil {
				t.Fatal("contended card admitted another attempt", got.ID)
			}
			server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
			defer server.Close()
			receipt, err := (Client{URL: server.URL, Token: "test"}).GetJob(context.Background(), j.ID)
			if err != nil {
				t.Fatal(err)
			}
			q.mu.Lock()
			waitReason := q.waitReason(q.s.Jobs[j.ID])
			q.mu.Unlock()
			for _, reason := range []string{waitReason, job(t, q, j.ID).Reason, receipt.Reason} {
				if !strings.Contains(reason, "card busy") && (exclusive || !strings.Contains(reason, "device 0 shared with 2 attempts")) {
					t.Errorf("missing card contention: %s", reason)
				}
				for _, holder := range running {
					if !strings.Contains(reason, holder.ID+" (experiment)") {
						t.Errorf("missing holding job and tier: %s", reason)
					}
				}
			}
			for _, reason := range []string{job(t, q, j.ID).Reason, receipt.Reason} {
				for _, want := range []string{"cores reserved; utilization unknown", "RAM live 101.0 GiB available", "GiB admission headroom"} {
					if !strings.Contains(reason, want) {
						t.Errorf("card contention hid capacity context %q: %s", want, reason)
					}
				}
			}
			other.HostAvailableMemoryGB = 101
			if got := assignedJob(machineCheck(t, q, other)); got == nil || got.ID != j.ID {
				t.Fatal("busy card hid a now-runnable target", got)
			}
		})
	}
}

// Like production status projection, evaluate the internal helper under q.mu
// on a detached job; admission evidence may publish between fixture calls.
func queuedStatusReason(t *testing.T, q *Queue, id string) string {
	t.Helper()
	copy := job(t, q, id)
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.statusWaitingReason(copy)
}
