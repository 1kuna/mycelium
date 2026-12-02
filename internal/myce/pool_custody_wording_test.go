package myce

import (
	"context"
	"strings"
	"testing"
)

// #2652: a custody wait names the side that needs the pool alone. Admission
// is unchanged: the cold job waits beside measured sharers, and a measured
// job waits behind a cold holder.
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

			first, second := measured, cold
			if mode == "cold-holder" {
				first, second = cold, measured
			}
			holder := submit(t, q, first)
			running := r5Start(t, q, r5Check(t, q, m, r5RAM(116, 116)), holder.ID)
			waiter := submit(t, q, second)
			if got := assignedJob(r5Check(t, q, m, r5RAM(116, 116), running)); got != nil {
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
			want := "this job needs its memory pool alone"
			if mode == "cold-holder" {
				want = "memory pool custody held alone by job " + running.ID
			}
			if !strings.Contains(detail, want) || !strings.Contains(detail, running.ID) {
				t.Fatalf("custody wait %q does not name the exclusive side (%q)", detail, want)
			}
		})
	}
}
