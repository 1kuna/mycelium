package myce

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestStatusReadPlanningEquivalence(t *testing.T) {
	q, clock := fixture(t)
	first := submit(t, q, cpuSpec(1, 0))
	check := func(id, kind string, age float64) Job {
		t.Helper()
		var detail Job
		if err := json.Unmarshal([]byte(statusViewResponse(t, q, "/api/jobs/"+id)), &detail); err != nil {
			t.Fatal(err)
		}
		if detail.Hold == nil || detail.Hold.Kind != kind || detail.PlanAgeSeconds == nil || *detail.PlanAgeSeconds != age {
			t.Fatalf("detail has hold %+v and age %v, want %s at %.1fs", detail.Hold, detail.PlanAgeSeconds, kind, age)
		}
		for _, query := range []string{"?view=snapshot", "?sections=jobs&project=" + first.Spec.Project, "?detail=full"} {
			status := readStatusOptions(t, q, query)
			index := slices.IndexFunc(status.Jobs, func(job *Job) bool { return job.ID == id })
			if index < 0 {
				t.Fatalf("%s omitted job %s", query, id)
			}
			if hold := status.Jobs[index].Hold; !reflect.DeepEqual(hold, detail.Hold) {
				t.Fatalf("%s: hold %+v differs from %+v", query, hold, detail.Hold)
			}
			if status.PlanAgeSeconds == nil || *status.PlanAgeSeconds != age {
				t.Fatalf("%s: plan age %v, want %.1fs", query, status.PlanAgeSeconds, age)
			}
		}
		wait, err := deliveryClient(t, q).WaitBatch(t.Context(), []string{id}, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		if state := wait.Jobs[0]; !reflect.DeepEqual(state.Hold, detail.Hold) || state.DiagnosticCode != detail.DiagnosticCode || state.PlanAgeSeconds == nil || *state.PlanAgeSeconds != age {
			t.Fatalf("wait has hold %+v and age %v", state.Hold, state.PlanAgeSeconds)
		}
		return detail
	}

	// An inventory commit changes the reason for an untouched waiting job.
	check(first.ID, "no_eligible_host", 0)
	m := m3Machine()
	if err := setMaintenance(t, q, hostID(&m), "disable"); err != nil {
		t.Fatal(err)
	}
	machineCheck(t, q, m)
	if err := setMaintenance(t, q, hostID(&m), "resume"); err != nil {
		t.Fatal(err)
	}
	check(first.ID, "waiting_for_worker", 0)
	until := clock.Now().Add(time.Second)
	if err := q.update(func() error {
		q.avoidHost(q.touchJob(first.ID), &m, "fixture cooldown", time.Second)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := q.publishedPlan.Load()
	if !before.validUntil.Equal(until) {
		t.Fatalf("validUntil %v, want cooldown expiry %v", before.validUntil, until)
	}
	clock.Advance(time.Second)
	check(first.ID, "waiting_for_room", 1)
	if err := q.updateTransactionMode(context.Background(), func() error { return nil }, false, nil, true); err != nil {
		t.Fatal(err)
	}
	if after := q.publishedPlan.Load(); after == before || after.generation != before.generation {
		t.Fatal("expiry did not replan the same committed generation")
	}
	check(first.ID, "waiting_for_worker", 0)

	// Hold the new solve before indexing and publishing it. Readers still
	// see the preceding generation and its age, including the start index.
	solved, resume := make(chan struct{}), make(chan struct{}, 1)
	q.observeReplan = func() { close(solved); <-resume }
	reply := make(chan error, 1)
	clock.Advance(time.Millisecond)
	go func() { reply <- setMaintenance(t, q, hostID(&m), "disable") }()
	select {
	case <-solved:
	case err := <-reply:
		t.Fatalf("writer did not replan: %v", err)
	}
	old, _, err := q.jobSnapshotCapture(first.ID)
	resume <- struct{}{}
	if writeErr := <-reply; writeErr != nil {
		t.Fatal(writeErr)
	}
	q.observeReplan = nil
	if err != nil || old == nil || old.Hold == nil || old.Hold.Kind != "waiting_for_worker" || old.QueueOrder != 1 || old.PlanAgeSeconds == nil || *old.PlanAgeSeconds != 0.001 {
		t.Fatalf("read during replan: %+v (%v)", old, err)
	}
	check(first.ID, "needs_owner", 0)
	for code, pause := range map[string]JobPause{
		checkpointFloorMissingHold: {CheckpointFloor: &CheckpointFloorMissing{Required: 3, Observed: -1}},
		nativeIsolationSetup:       {NativeIsolation: true, Reason: "native isolation setup refused"},
	} {
		if err := q.update(func() error { q.pauseJob(q.s.Jobs[first.ID], pause); return nil }); err != nil {
			t.Fatal(err)
		}
		if j := check(first.ID, "needs_owner", 0); j.DiagnosticCode != code || j.Hold.Next == "" {
			t.Fatalf("pause lost its diagnosis or action: %+v", j.Hold)
		}
	}
}
