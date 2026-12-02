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
			j, err := q.jobSnapshot(waiter.ID, context.Background())
			if err != nil {
				t.Fatal(err)
			}
			detail := ""
			if j.Hold != nil {
				detail = j.Hold.Detail
			}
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

// A pressure stop in the job's own history is named; without one, no cause is.
func TestPoolCustodyAloneWhyNamesOnlyRecordedPressure(t *testing.T) {
	m := sharedUnifiedMachine()
	plain := &Job{Attempt: 1}
	if why := poolCustodyAloneWhy(plain, &m); strings.Contains(why, "pressure") {
		t.Fatalf("named a cause with no history: %q", why)
	}
	stopped := &Job{Attempt: 1, AttemptHistory: []AttemptOutcome{{Attempt: 1, PriorityStop: &PriorityPreemption{Cause: memoryPressureCause}}}}
	if why := poolCustodyAloneWhy(stopped, &m); !strings.Contains(why, "(an earlier attempt was stopped for memory pressure)") {
		t.Fatalf("omitted the recorded pressure stop: %q", why)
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
	q.s.Jobs["moved-on"] = &Job{ID: "moved-on", Attempt: 3, Machine: m.ID, Session: m.Session}
	for _, o := range []HostObligation{
		{Result: Result{Execution: Execution{ID: "gone", Attempt: 1}, Machine: m.ID, Session: m.Session}},
		{Result: Result{Execution: Execution{ID: "moved-on", Attempt: 2}, Machine: m.ID, Session: m.Session}},
	} {
		if !q.poolCustodyConflicts(waiter, &m, o) {
			t.Fatalf("%s: unknown sizing no longer conflicts; admission changed", o.Result.ID)
		}
		if note := q.poolCustodyHolderNote(waiter, &m, o); !strings.Contains(note, "whether it needs the pool alone is unknown") {
			t.Fatalf("%s: holder note %q claims knowledge the queue lacks", o.Result.ID, note)
		}
	}
}
