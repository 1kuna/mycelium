package myce

import (
	"context"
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
		stored.AdmissionWait = &AdmissionWaitEvidence{Latest: &AdmissionWaitSnapshot{Predicate: "capacity"}}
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
	published, err := before.job(context.Background(), j.ID)
	if err != nil {
		t.Fatal(err)
	}
	evidence := q.s.Jobs[j.ID].AdmissionWait
	if published.AdmissionWait != evidence || q.records.statusHistory[j.ID].inputs.AdmissionWait != evidence {
		t.Fatal("settled projections copied immutable admission evidence")
	}
	reply, err := q.jobSnapshot(j.ID)
	if err != nil {
		t.Fatal(err)
	}
	reply.AdmissionWait.Latest.Predicate = "client change"
	if evidence.Latest.Predicate != "capacity" {
		t.Fatal("mutable receipt shared committed admission evidence")
	}

	sample := func(g *readGeneration, want string) {
		t.Helper()
		stored, err := g.job(context.Background(), j.ID)
		if err != nil || stored == nil || stored.Reason != want || len(stored.LedgerEntries) != 0 {
			t.Fatalf("published record changed: %v", err)
		}
	}
	sample(before, reason)
	var timing queuePersistenceTiming
	q.observePersistence = func(observed queuePersistenceTiming) { timing = observed }
	if err := q.update(func() error {
		current := q.touchJob(j.ID)
		current.Reason = "small receipt"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if timing.Bytes >= int64(len(reason)) {
		t.Fatalf("scalars rewrote unchanged split history: %d bytes", timing.Bytes)
	}
	sample(before, reason)
	sample(q.readGeneration, "small receipt")

	if err := q.update(func() error {
		q.touchJob(j.ID).AdmissionWait = &AdmissionWaitEvidence{Latest: &AdmissionWaitSnapshot{Predicate: "host_memory"}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if published.AdmissionWait.Latest.Predicate != "capacity" {
		t.Fatal("a committed replacement changed the pinned admission generation")
	}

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
		q.touchJobReason(stored)
		now := clock.Now()
		stored.State, stored.ReleaseConfirmed, stored.FinishedAt = "succeeded", true, &now
		stored.Efficiency = &JobEfficiency{WaitSeconds: map[string]float64{"capacity": 2}}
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
		t.Fatalf("settled digest must match the durable row even with a view update: %v", err)
	}
	if published.history.inputs != q.records.statusHistory[j.ID].inputs {
		t.Fatal("writer and pinned reader have separate settled projections")
	}
	abort := errors.New("abort")
	if err := q.update(func() error {
		q.touchJob(j.ID).Efficiency.WaitSeconds["capacity"] = 4
		return abort
	}); err != abort {
		t.Fatal(err)
	}
	if entry := q.records.statusHistory[j.ID]; entry.source != q.s.Jobs[j.ID] || entry.inputs != published.history.inputs {
		t.Fatal("rollback did not restore the writer index to the pinned projection")
	}
	if err := q.update(func() error {
		q.touchJob(j.ID).Efficiency.WaitSeconds["capacity"] = 3
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if old, latest := published.history.inputs.Efficiency.WaitSeconds["capacity"], q.records.statusHistory[j.ID].inputs.Efficiency.WaitSeconds["capacity"]; old != 2 || latest != 3 {
		t.Fatalf("pinned and current wait seconds = %v and %v", old, latest)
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
