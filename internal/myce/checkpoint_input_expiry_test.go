package myce

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func checkpointInputExpiryFixture(t *testing.T, q *Queue) (*Job, Spec, Machine) {
	t.Helper()
	fakeCheckpointAvailability(t, q, true)
	worker := cpuMachine("worker", "worker", "cpu", 4, 16)
	worker.Capabilities = append(worker.Capabilities, "shared_inputs_v1")
	worker.SharedInputCache = &SharedInputCapacity{CapacityBytes: 1 << 20, FreeBytes: 1 << 20}
	submit(t, q, cpuSpec(1, 1))
	producer := check(t, q, worker, nil).Job
	if producer == nil {
		t.Fatal("the worker did not receive the producer")
	}
	dir := filepath.Join(producer.Checkpoint, "attempt-1", "nested")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "seed")
	if err := os.WriteFile(path, []byte("seed"), 0600); err != nil {
		t.Fatal(err)
	}
	finish(t, q, producer, true)
	rel, err := filepath.Rel(q.root, path)
	if err != nil {
		t.Fatal(err)
	}
	consumer := cpuSpec(1, 1)
	consumer.Name, consumer.Project = "consumer", "consumer"
	consumer.SharedInputs = map[string]SharedInput{
		"seed": {NAS: filepath.ToSlash(rel), SHA256: strings.Repeat("a", 64), SizeBytes: 4},
	}
	return producer, consumer, worker
}

func TestCheckpointInputExpiryRefusesAlreadyRemovedSource(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)}
	root, db := t.TempDir(), filepath.Join(t.TempDir(), "queue.db")
	q, err := Open(db, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = q.Close() }()
	// Exercise a retained flat checkpoint on the current sharded queue.
	producer, spec, worker := checkpointInputExpiryFixture(t, q)
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q = openShardQueue(t, db, root, clock)
	fakeCheckpointAvailability(t, q, true)
	clock.Advance(DefaultCheckpointExpiryGrace + time.Minute)
	queued := submit(t, q, spec)
	if len(queued.CheckpointInputExpiries) != 0 {
		t.Fatal("a passed historical deadline was treated as a removal")
	}
	now := clock.Now()
	if err := q.update(func() error {
		q.touchJob(producer.ID).CheckpointExpired = &now
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "test"}
	_, err = client.Submit(t.Context(), spec)
	var refusal *HTTPError
	if !errors.As(err, &refusal) || refusal.Status != http.StatusGone || refusal.Code != checkpointInputExpired ||
		!strings.Contains(refusal.Message, "shared_inputs.seed.nas") || !strings.Contains(refusal.Message, "retained NAS path") {
		t.Fatalf("expected a typed actionable submission refusal: %v", err)
	}
	if got := check(t, q, worker, nil).Job; got != nil {
		t.Fatalf("confirmed missing input still reached assignment: %s", got.ID)
	}
	got := job(t, q, queued.ID)
	if got.State != "failed" || got.Attempt != 0 || got.DiagnosticCode != checkpointInputExpired {
		t.Fatalf("queued consumer after confirmed removal: state=%s attempt=%d code=%s", got.State, got.Attempt, got.DiagnosticCode)
	}
}
