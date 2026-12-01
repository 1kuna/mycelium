package myce

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestColdJobRecordKeepsCommittedHistory(t *testing.T) {
	q, clock := fixture(t)
	j := submit(t, q, spec("experiment"))
	reason := strings.Repeat("retained failure evidence ", 360)
	ledgerReason := strings.Repeat("ledger failure evidence ", 420)
	if err := q.update(func() error {
		stored := q.touchJob(j.ID)
		now := clock.Now()
		stored.State, stored.ReleaseConfirmed, stored.FinishedAt = "failed", true, &now
		stored.Reason = reason
		q.appendJobLedger(stored, ledgerAttempt(stored, "result", ledgerReason))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := q.readGeneration
	key := "jobs/" + j.ID
	if q.persisted[key] != nil || q.coldRecords[key].size == 0 || readGet(before.root, key).data != nil {
		t.Fatal("large settled job retained a serialized copy")
	}
	sample := func(g *readGeneration, want string) {
		t.Helper()
		stored, err := g.job(context.Background(), j.ID)
		if err != nil || stored == nil || stored.Reason != want || len(stored.LedgerEntries) != 0 {
			t.Fatalf("published record changed: %v", err)
		}
	}
	sample(before, reason)
	var written int
	q.observeQueueRow = func(query string, args []any) {
		if query == upsertQueueState {
			switch data := args[1].(type) {
			case []byte:
				written += len(data)
			case json.RawMessage:
				written += len(data)
			}
		}
	}
	if err := q.update(func() error {
		current := q.touchJob(j.ID)
		current.Reason = "small receipt"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if written >= len(reason) {
		t.Fatalf("scalars rewrote unchanged split history: %d bytes", written)
	}
	sample(before, reason)
	sample(q.readGeneration, "small receipt")

	expected := errors.New("abort")
	if err := q.update(func() error {
		q.touchJob(j.ID).Reason = "uncommitted"
		return expected
	}); err != expected {
		t.Fatal(err)
	}
	sample(q.readGeneration, "small receipt")
	path, files, checkpoint := strings.TrimSuffix(q.lock.Name(), ".lock"), q.files.root, q.root
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, checkpoint, clock, WithFileStore(files, 100<<30, false))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	sample(reopened.readGeneration, "small receipt")
	page, err := reopened.JobLedger(j.ID, 0, -1, 100)
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Reason != ledgerReason {
		t.Fatalf("lost ledger after restart: %v", err)
	}
}

func TestCompactSettledJobSharesPinnedProjection(t *testing.T) {
	q, clock := fixture(t)
	j := submit(t, q, spec("experiment"))
	key := "jobs/" + j.ID
	if err := q.update(func() error {
		stored := q.touchJob(j.ID)
		now := clock.Now()
		stored.State, stored.ReleaseConfirmed, stored.FinishedAt = "succeeded", true, &now
		stored.ResourceAttemptsDropped = 2
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := q.readGeneration
	published := readGet(before.root, key)
	cold := q.coldRecords[key]
	if cold.size == 0 || cold.size > q.persistencePageBytes || q.persisted[key] != nil || published.data != nil {
		t.Fatal("expected a single-page settled job without resident serialized bytes")
	}
	var durable []byte
	if err := q.db.QueryRow("SELECT data FROM queue_state WHERE key=?", key).Scan(&durable); err != nil || !cold.matches(durable) {
		t.Fatalf("settled digest must match the durable row: %v", err)
	}
	if published.history.inputs != q.records.statusHistory[j.ID].inputs {
		t.Fatal("writer and pinned reader have separate settled projections")
	}
	abort := errors.New("abort")
	if err := q.update(func() error {
		q.touchJob(j.ID).ResourceAttemptsDropped = 4
		return abort
	}); err != abort {
		t.Fatal(err)
	}
	if entry := q.records.statusHistory[j.ID]; entry.source != q.s.Jobs[j.ID] || entry.inputs != published.history.inputs {
		t.Fatal("rollback did not restore the writer index to the pinned projection")
	}
	if err := q.update(func() error {
		q.touchJob(j.ID).ResourceAttemptsDropped = 3
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if old, latest := published.history.inputs.ResourceAttemptsDropped, q.records.statusHistory[j.ID].inputs.ResourceAttemptsDropped; old != 2 || latest != 3 {
		t.Fatalf("pinned and current dropped attempt counts = %v and %v", old, latest)
	}
	var count int
	if err := q.db.QueryRow("SELECT COUNT(*) FROM queue_state WHERE key=?", key).Scan(&count); err != nil || count != 1 {
		t.Fatalf("single-page record was not updated in place: %d, %v", count, err)
	}
	if err := q.update(func() error { q.deleteJob(j.ID); return nil }); err != nil {
		t.Fatal(err)
	}
	if readGet(q.readGeneration.root, key) != nil || readGet(before.root, key) != published {
		t.Fatal("deletion did not retire the job from only the new publication")
	}
}
