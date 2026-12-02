package myce

import (
	"errors"
	"testing"
	"time"
)

// A report arriving after the single planning pass must propagate through all
// fan-out/dependency edges before the same transaction becomes durable.
func TestQueueMaintenanceClosureRollbackRestart(t *testing.T) {
	q, clock := fixture(t)
	makeJob := func(id string) *Job {
		return &Job{ID: id, State: "queued", Spec: spec("experiment"), Queued: clock.Now(), WaitingSince: clock.Now()}
	}
	producer, wave, sibling, downstream, gather := makeJob("producer"), makeJob("wave"), makeJob("sibling"), makeJob("downstream"), makeJob("gather")
	// This closure exercises variant waves' fail-fast propagation. Plain
	// command pieces instead let independent siblings settle after a failure.
	waveVariants := []Variant{{Target: localTarget("cpu"), Execution: ExecutionSpec{Main: ExecutionMember{Command: []string{"true"}}}}}
	producer.Spec.Work, producer.Spec.Variants = "maintenance", waveVariants
	downstream.Spec.Work, downstream.Spec.Variants = "maintenance", waveVariants
	producer.Spec.FanOut = &FanOut{Pieces: []FanOutPiece{{Key: "piece"}, {Key: "other"}}, MaxConcurrency: 1}
	producer.Spec.Outputs = map[string]string{"out": "results"}
	producer.FanOut = &FanOutProgress{Next: 2, Children: []string{wave.ID, sibling.ID}}
	wave.Batch = &BatchWork{Parent: producer.ID, Pieces: []FanOutPiece{{Key: "piece"}}, Concurrency: 1}
	sibling.Batch = &BatchWork{Parent: producer.ID, Pieces: []FanOutPiece{{Key: "other"}}, Concurrency: 1}
	downstream.Spec.FanOut = &FanOut{Pieces: []FanOutPiece{{Key: "piece"}}, MaxConcurrency: 1}
	downstream.Spec.Outputs = map[string]string{"out": "results"}
	downstream.FanOut = &FanOutProgress{}
	downstream.Spec.After = &PieceDependency{Job: producer.ID, Outputs: map[string]string{"input": "piece/out"}}
	gather.Spec.After = &PieceDependency{Job: downstream.ID, Outputs: map[string]string{"input": "piece/out"}}
	ids := []string{producer.ID, wave.ID, downstream.ID, gather.ID}
	if err := q.update(func() error {
		for _, j := range []*Job{producer, wave, sibling, downstream, gather} {
			q.putJob(j.ID, j)
		}
		q.maintain()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertStates := func(want string) {
		t.Helper()
		wantSibling := "queued"
		if want == "failed" {
			wantSibling = "cancelled"
		}
		if got := q.s.Jobs[sibling.ID]; got.State != wantSibling || wantSibling == "cancelled" && !cancelled(got) {
			t.Fatalf("sibling cancellation lost: %+v", got)
		}
		for _, id := range ids {
			if got := q.s.Jobs[id].State; got != want {
				t.Fatalf("%s state %s, want %s", id, got, want)
			}
		}
	}
	clock.Advance(time.Second)
	// A full pass installs a new pass record; a repeated request in the same
	// transaction keeps it and settles only changed relations.
	onePass := func() error {
		q.maintain()
		first := q.maintenance
		q.touchJob(wave.ID).State = "failed"
		q.maintain()
		if q.maintenance != first {
			t.Fatal("full maintenance ran twice in one transaction")
		}
		return nil
	}
	abort := errors.New("reject propagated decision")
	if err := q.update(func() error {
		_ = onePass()
		assertStates("failed")
		return abort
	}); !errors.Is(err, abort) {
		t.Fatal(err)
	}
	assertStates("queued")
	q = reopenQueue(t, q, clock)
	assertStates("queued")
	if err := q.update(onePass); err != nil {
		t.Fatal(err)
	}
	assertStates("failed")
	q = reopenQueue(t, q, clock)
	assertStates("failed")
	for _, id := range []string{downstream.ID, gather.ID} {
		j := q.s.Jobs[id]
		if j.DiagnosticCode != "upstream_failed" || j.FinishedAt == nil || !j.FinishedAt.Equal(clock.Now()) {
			t.Fatalf("reopen lost dependent decision: %+v", j)
		}
	}
	if q.s.Jobs[producer.ID].Reason != "declared piece failed" {
		t.Fatal("reopen lost parent failure")
	}
}
