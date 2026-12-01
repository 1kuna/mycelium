package myce

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

func TestStatusReadPlanningEquivalence(t *testing.T) {
	for _, occupied := range []bool{true, false} {
		t.Run(fmt.Sprintf("occupied=%v", occupied), func(t *testing.T) {
			q, _ := candidateCostFixture(t)
			// Keep both CPU and accelerator demand, constrained execution history,
			// occupied workers and learned curves; a smaller backlog is sufficient to
			// compare every response field against the original unindexed projection.
			for id, job := range q.s.Jobs {
				if job.State == "queued" && id > "queued-009" {
					delete(q.s.Jobs, id)
				} else if job.State == "queued" {
					// Equivalent occupied workers otherwise produce arbitrary diagnostic
					// tie winners as the two captures iterate independent maps.
					job.Spec.AllowedMachines = []string{"worker-0"}
				}
				if !occupied && job.State == "running" {
					delete(q.s.Jobs, id)
				}
			}
			q.refreshHostMemory()
			q.refreshHostCPU()
			before, _, err := q.captureObservation("")
			if err != nil {
				t.Fatal(err)
			}
			after, _, err := q.captureObservation("")
			if err != nil {
				t.Fatal(err)
			}
			before.observationLive = nil
			want := before.projectSnapshot(true)
			after.memoryPlanning = newMemoryPlanningCache()
			after.observationScan = after.placementScan()
			after.observationScan.observationOwner = after
			after.observationScan.memory = after.memoryPlanning
			got := after.projectSnapshot(true)
			if !reflect.DeepEqual(want, got) {
				for i := range want.Jobs {
					if len(want.Jobs) == len(got.Jobs) && !reflect.DeepEqual(want.Jobs[i], got.Jobs[i]) {
						w, _ := json.Marshal(want.Jobs[i])
						g, _ := json.Marshal(got.Jobs[i])
						t.Fatalf("immutable planning changed job %s:\nbefore: %s\nafter: %s", want.Jobs[i].ID, w, g)
					}
				}
				t.Fatal("immutable planning changed non-job response fields")
			}
		})
	}
}
