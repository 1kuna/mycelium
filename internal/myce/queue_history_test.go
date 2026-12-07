package myce

import (
	"errors"
	"testing"
)

// Cold terminal records still accept durable exclusion and exact-attempt release;
// a failed SQLite write must restore both the job and its keyed retained answer.
func TestRetainedAnswerTransactionRollback(t *testing.T) {
	q, c := fixture(t)
	s := spec("experiment")
	s.SubmissionKey = "retained-rollback"
	j := submit(t, q, s)
	assigned := check(t, q, machine("worker", "fake"), nil).Job
	if err := q.Started(result(assigned, true)); err != nil {
		t.Fatal(err)
	}
	finish(t, q, assigned, true)
	before := storedTestJob(t, q, j.ID)
	if _, err := q.db.Exec(`CREATE TRIGGER reject_retained BEFORE INSERT ON queue_state BEGIN SELECT RAISE(ABORT,'write failure'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := q.CancelJob(j.ID); err == nil {
		t.Fatal("failed write acknowledged cancellation")
	}
	q.mu.RLock()
	cancelled := q.s.Jobs[j.ID].CancelledAt != nil || q.s.Submissions[submissionDigest(s.Project, s.SubmissionKey)].Job.CancelledAt != nil
	q.mu.RUnlock()
	if cancelled {
		t.Fatal("failed cold cancellation escaped rollback")
	}
	if _, err := q.db.Exec(`DROP TRIGGER reject_retained`); err != nil {
		t.Fatal(err)
	}
	if _, err := q.CancelJob(j.ID); err != nil {
		t.Fatal(err)
	}
	q = reopenCancellationQueue(t, q, c)
	got := submit(t, q, s)
	if got.ID != j.ID || got.State != "succeeded" || got.CancelledAt == nil || got.Attempt != before.Attempt {
		t.Fatal("cold answer lost state/attempt/exclusion on restart")
	}
	stale := result(assigned, true)
	stale.Attempt++
	if err := q.Complete(stale); !errors.Is(err, ErrStale) {
		t.Fatalf("stale terminal payload accepted: %v", err)
	}
	if got := job(t, q, j.ID); got.Attempt != before.Attempt || got.State != "succeeded" {
		t.Fatal("stale result changed retained answer")
	}
}
