package myce

import (
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/planner"
)

type plannerShadowResult struct {
	Destination string       `json:"destination,omitempty"`
	Reason      planner.Wait `json:"reason,omitempty"`
}

// Used by the queue fixture below and by the release replay overlay. The queue
// is private to the test, with no check-in or maintenance running concurrently.
func plannerShadow(q *Queue, reports []Checkin) map[string]plannerShadowResult {
	q.mu.Lock()
	snapshot := plannerSnapshot(q, reports)
	q.mu.Unlock()
	plan := planner.Place(snapshot, q.clock)
	out := make(map[string]plannerShadowResult, len(plan.Starts)+len(plan.Waiting))
	for _, start := range plan.Starts {
		out[start.Job] = plannerShadowResult{Destination: shadowDestination(start.Machine, start.Devices)}
	}
	for id, reason := range plan.Waiting {
		out[id] = plannerShadowResult{Reason: reason.Kind}
	}
	return out
}

func shadowDestination(machine string, devices []string) string {
	if len(devices) == 0 {
		return machine
	}
	devices = slices.Clone(devices)
	slices.Sort(devices)
	return machine + "/" + strings.Join(devices, ",")
}

func TestPlannerShadowQueueOffers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		free     float64
		cooldown bool
		old, new bool
		wait     planner.Wait
	}{
		{name: "same offer", free: 28, old: true, new: true},
		{name: "both wait for memory", wait: planner.WaitingForMemory},
		{name: "only compatible host can spend a free slot during cooldown", free: 28, cooldown: true, new: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock, m, spec := cpuDemandFixture(t)
			spec.Needs.HostMemoryGB = 1
			m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, tc.free
			m.DiskReceivedAt = clock.Now()
			m.DiskVolumes = []DiskVolume{{ID: "work", Roots: []string{"data"}, TotalBytes: 128 << 30,
				FreeBytes: 80 << 30, SampledAt: clock.Now()}}
			row := submit(t, q, spec)
			q.mu.Lock()
			if tc.cooldown {
				q.avoidHost(q.s.Jobs[row.ID], &m, "fixture", time.Minute)
			}
			q.mu.Unlock()
			result := plannerShadow(q, []Checkin{{Machine: m}})[row.ID]
			old := assignedJob(machineCheck(t, q, m))
			if (old != nil) != tc.old || (result.Destination != "") != tc.new || result.Reason != tc.wait {
				t.Fatalf("legacy start=%t, planner=%+v; want starts %t/%t and wait %q",
					old != nil, result, tc.old, tc.new, tc.wait)
			}
		})
	}
}

func TestPlannerShadowUsesCapturedUnifiedMemory(t *testing.T) {
	q, clock := fixture(t)
	m := Machine{ID: "worker", GPU: "cuda", UnifiedMemory: true, LastSeen: clock.Now(),
		HostMemoryMeasured: true, HostAvailableMemoryGB: 24,
		CapabilityProfile: &CapabilityProfile{SystemMemoryBytes: 64 << 30},
		MemoryObservation: &HostMemoryObservation{TotalGB: 64, UsedGB: 32, ReserveGB: 8}}
	if q.workerLiveReading(&m, &m).known {
		t.Fatal("the queue has not recorded this session's cadence")
	}
	if ram := shadowMachine(q, &m).RAM; !ram.Measured || ram.Free != 32<<30 {
		t.Fatalf("captured status had a qualified RAM observation: %+v", ram)
	}
	m.Suspect = true
	if shadowMachine(q, &m).RAM.Measured {
		t.Fatal("a suspect worker's RAM must remain unavailable")
	}
}

func TestPlannerShadowPreservesCheckpointAndBackendRequirements(t *testing.T) {
	q, _, m, spec := gpuHostFixture(t)
	reports := []Checkin{{Machine: m}}
	j := &Job{ID: "work", Spec: spec, State: "queued"}
	for _, v := range shadowJob(q, j, reports).Variants {
		if v.Backend == "cpu" {
			t.Fatal("accelerator work without CPU fallback consent gained a CPU route")
		}
	}
	j.Spec.Resumable = true
	q.nasAvailable = false
	if pj := shadowJob(q, j, reports); pj.Wait != planner.NeedsOwner {
		t.Fatalf("unavailable checkpoint root must hold resumable work: %q", pj.Wait)
	}
}
