package myce

import (
	"context"
	"strings"
	"testing"
)

// #2652: a custody wait names the side that needs the pool alone and lists
// every resident attempt it waits for. Admission is unchanged: the cold job
// waits beside two measured sharers, and a measured job waits behind a cold
// holder.
func TestPoolCustodyWaitNamesExclusiveSide(t *testing.T) {
	for _, mode := range []string{"cold-candidate", "cold-holder"} {
		t.Run(mode, func(t *testing.T) {
			q, _ := fixture(t)
			m := sharedUnifiedMachine()
			m.HostMemoryBudgetGB = 116
			m.HostAvailableMemoryGB = 116
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
			target := m.Devices[0].machine(m)
			measured := sharedSpec("experiment", 0)
			measured.Name = "measured"
			measured.Needs.MinHostMemoryGB = 26
			q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: measured}, &target), 26)
			cold := sharedSpec("experiment", 0)
			cold.Name = "cold"
			cold.Needs.MinHostMemoryGB = 12

			holderSpecs, waiterSpec := []Spec{measured, measured}, cold
			if mode == "cold-holder" {
				holderSpecs, waiterSpec = []Spec{cold}, measured
			}
			for _, s := range holderSpecs {
				submit(t, q, s)
			}
			var running []*Job
			for range holderSpecs {
				for _, d := range r5Check(t, q, m, r5RAM(116, 116), running...).Attempts {
					if d.Job != nil {
						if err := q.Started(result(d.Job, false)); err != nil {
							t.Fatal(err)
						}
						running = append(running, d.Job)
					}
				}
				if len(running) == len(holderSpecs) {
					break
				}
			}
			if len(running) != len(holderSpecs) {
				t.Fatalf("want %d resident holders, have %d", len(holderSpecs), len(running))
			}
			waiter := submit(t, q, waiterSpec)
			if got := assignedJob(r5Check(t, q, m, r5RAM(116, 116), running...)); got != nil {
				t.Fatalf("custody admission changed: offered %s", got.ID)
			}
			j, _, _, err := q.jobSnapshotReceipt(waiter.ID, context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if j.Hold == nil || j.Hold.Kind != "waiting_for_room" {
				t.Fatalf("expected a room hold, got %+v", j.Hold)
			}
			detail := j.Hold.Detail
			want := "this job's sizing requires its memory pool alone; waiting for "
			if mode == "cold-holder" {
				want = "memory pool custody: waiting for job " + running[0].ID + " attempt 1 (holds the pool alone)"
			}
			if !strings.Contains(detail, want) {
				t.Fatalf("custody wait %q does not name the exclusive side (%q)", detail, want)
			}
			for _, r := range running {
				if !strings.Contains(detail, "job "+r.ID+" attempt 1") {
					t.Fatalf("custody wait %q omits resident attempt %s", detail, r.ID)
				}
			}
			if strings.Contains(detail, "measurement") || strings.Contains(detail, "memory pressure") {
				t.Fatalf("custody wait %q names a cause the history doesn't show", detail)
			}
		})
	}
}

// On measured macOS an unreleased execution without a matching sizing record
// conflicts because its exclusivity is unknown; the wait says so instead of
// claiming the holder needs the pool alone.
func TestPoolCustodyWaitUnknownHolderSizing(t *testing.T) {
	q, _ := fixture(t)
	m := darwinRAMFixture(24)
	m.GPU = "metal"
	m.CapabilityProfile.MemoryLayout = "unified"
	m.CapabilityProfile.Accelerators = []AcceleratorProfile{{Type: "metal", MemoryBytes: 24 << 30}}
	if !measuredDarwinMemory(&m) {
		t.Fatal("fixture is not a measured macOS pool")
	}
	waiter := &Job{ID: "waiter", Memory: &MemoryPools{MeasuredRAM: true, RAM: memoryPoolEstimate{TypicalGB: 4, ChargeGB: 4}}}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.s.HostReleases = make(map[string]HostRelease)
	q.s.Jobs["moved-on"] = &Job{ID: "moved-on", Attempt: 3, Machine: m.ID, Session: m.Session}
	for _, o := range []HostObligation{
		{Result: Result{Execution: Execution{ID: "gone", Attempt: 1}, Machine: m.ID, Session: m.Session}},
		{Result: Result{Execution: Execution{ID: "moved-on", Attempt: 2}, Machine: m.ID, Session: m.Session}},
	} {
		if !q.poolCustodyConflicts(waiter, &m, o) {
			t.Fatalf("%s: unknown sizing no longer conflicts; admission changed", o.Result.ID)
		}
		q.s.Machines[m.ID] = &m
		q.s.HostReleases[o.Result.ID] = HostRelease{Job: o.Result.ID, Attempt: o.Result.Attempt, Machine: m.ID, Session: m.Session, CPUOnly: true}
		releases := q.placementReleases(m.ID)
		if len(releases) != 1 || !releases[0].Attempt.UnknownSizing {
			t.Fatalf("%s: planner custody should carry the missing sizing fact: %+v", o.Result.ID, releases)
		}
		delete(q.s.HostReleases, o.Result.ID)
	}
}
