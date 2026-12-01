package myce

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func queueHistorySeed(t *testing.T, count int) (string, *fakeClock, []Machine) {
	t.Helper()
	q, c := fixture(t)
	// Enroll before loading retained history: enrollment is fixture setup, not
	// part of either measured heartbeat/launch burst. Every measured operation
	// below still sees the complete persisted 1k/10k history.
	workers := make([]Machine, 8)
	for i := range workers {
		workers[i] = machine(fmt.Sprintf("worker-%d", i), "fake")
		check(t, q, workers[i], nil)
	}
	// Approximate the incident's 4.6 MB jobs + 4.7 MB keyed answers per 1k.
	q.mu.Lock()
	q.s.Submissions = map[string]*submissionRecord{}
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("history-%06d", i)
		s := spec("experiment")
		s.SubmissionKey = id
		s.Run.Command = []string{"echo", strings.Repeat("x", 3000)}
		j := &Job{ID: id, Spec: s, State: "succeeded", Queued: c.Now(), FinishedAt: &c.now, ReleaseConfirmed: true}
		q.s.Jobs[id] = j
		q.s.Submissions[submissionDigest(s.Project, id)] = &submissionRecord{Kind: submissionBinding, Project: s.Project, Key: id, JobID: id, Job: j, Created: &c.now}
	}
	q.mu.Unlock()
	// Fixtures seed history once, just like startup loading the existing DB.
	if err := q.update(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	// Consistent SQLite backup of immutable retained history. Each median sample
	// still opens its own database and executes every real burst and commit.
	path := filepath.Join(t.TempDir(), "history.db")
	if _, err := q.db.Exec("VACUUM INTO ?", path); err != nil {
		t.Fatal(err)
	}
	return path, c, workers
}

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
