package myce

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestStatusReadPlanningEquivalence(t *testing.T) {
	q, clock := fixture(t)
	first := submit(t, q, cpuSpec(1, 0))
	id := first.ID
	check := func(kind string, age float64) {
		t.Helper()
		var detail Job
		if err := json.Unmarshal([]byte(statusViewResponse(t, q, "/api/jobs/"+id)), &detail); err != nil {
			t.Fatal(err)
		}
		if detail.Hold == nil || detail.Hold.Kind != kind || detail.PlanAgeSeconds == nil || *detail.PlanAgeSeconds != age {
			t.Fatalf("detail differs from %s at %.1fs: hold=%+v code=%q age=%v", kind, age, detail.Hold, detail.DiagnosticCode, detail.PlanAgeSeconds)
		}
		for _, query := range []string{"", "?sections=jobs&project=" + first.Spec.Project, "?detail=full"} {
			status := readStatusOptions(t, q, query)
			if len(status.Jobs) != 1 || status.Jobs[0].ID != id || !reflect.DeepEqual(status.Jobs[0].Hold, detail.Hold) || !reflect.DeepEqual(status.PlanAgeSeconds, detail.PlanAgeSeconds) {
				t.Fatalf("%s: status reason or plan age differs from detail", query)
			}
		}
		wait, err := deliveryClient(t, q).WaitBatch(t.Context(), []string{id}, nil, 0)
		if err != nil || len(wait.Jobs) != 1 || !reflect.DeepEqual(wait.Jobs[0].Hold, detail.Hold) || !reflect.DeepEqual(wait.Jobs[0].PlanAgeSeconds, detail.PlanAgeSeconds) {
			t.Fatalf("wait reason or plan age differs from detail: %+v (%v)", wait, err)
		}
	}

	// An inventory commit changes the reason for an untouched waiting job.
	check("no_eligible_host", 0)
	m := m3Machine()
	if err := setMaintenance(t, q, hostID(&m), "disable"); err != nil {
		t.Fatal(err)
	}
	machineCheck(t, q, m)
	if err := setMaintenance(t, q, hostID(&m), "resume"); err != nil {
		t.Fatal(err)
	}
	check("waiting_for_worker", 0)
	if err := q.update(func() error {
		q.avoidHost(q.touchJob(id), &m, "fixture cooldown", time.Second)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	check("waiting_for_room", 0)
	before := q.publishedPlan.Load()
	clock.Advance(time.Second)
	if !before.validUntil.Equal(clock.Now()) {
		t.Fatalf("validUntil %v, want cooldown expiry %v", before.validUntil, clock.Now())
	}
	check("waiting_for_worker", 0)
	if after := q.publishedPlan.Load(); after == before || after.generation != before.generation {
		t.Fatal("expiry did not replan the same committed generation")
	}

	// A durable commit is already newer than the read plan while its solve
	// is blocked. A read whose deadline expires must report the refresh.
	solved, resume := make(chan struct{}), make(chan struct{})
	q.observeReplan = func() { close(solved); <-resume }
	reply := make(chan error, 1)
	clock.Advance(time.Millisecond)
	go func() { reply <- setMaintenance(t, q, hostID(&m), "disable") }()
	select {
	case <-solved:
	case err := <-reply:
		t.Fatalf("writer did not replan: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	old, _, err := q.jobSnapshotCapture(id, ctx)
	cancel()
	close(resume)
	if writeErr := <-reply; writeErr != nil {
		t.Fatal(writeErr)
	}
	q.observeReplan = nil
	if err != nil || old == nil || old.Hold == nil || old.QueueOrder != 0 || !strings.Contains(JobReason(old), "plan is being refreshed") {
		t.Fatalf("read at refresh deadline: %+v (%v)", old, err)
	}
	check("needs_owner", 0)
}
