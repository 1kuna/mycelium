//go:build queuecore

package myce

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	core "mycelium/internal/queue"
)

func openCoreTestWriter(t *testing.T, project core.Project[coreRecord]) (*core.Queue[coreRecord], *fakeClock, *core.Store) {
	t.Helper()
	root := t.TempDir()
	db, err := openQueueSQLite(filepath.Join(root, "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store := core.NewStore(db, nil)
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	const pageBytes = 4096
	initial, err := loadCoreRecords(t.Context(), db, store, root, pageBytes)
	if err != nil {
		t.Fatal(err)
	}
	writer := core.New(core.Config[coreRecord]{Store: store, Codec: coreCodec(pageBytes, true), Clock: clock, Initial: initial, Project: project})
	t.Cleanup(writer.Close)
	return writer, clock, store
}

func TestQueueCoreLeaveLossAndRetry(t *testing.T) {
	writer, clock, _ := openCoreTestWriter(t, nil)
	ctx := t.Context()
	m := cpuBackfillMachine("worker", 32)
	c, err := prepareCoreContact(keyedFixtureCheckin(Checkin{Machine: m}), clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	current := func(id string) *Job {
		record, _ := writer.View().Get(coreJobKey(id))
		if record == nil {
			t.Fatalf("missing live job %s", id)
		}
		return record.job
	}
	report := func(tx *coreTx) error { return acceptCoreContact(tx, c, time.Minute, time.Minute, false) }
	if err := writer.Write(ctx, func(tx *coreTx) error {
		if err := report(tx); err != nil {
			return err
		}
		for _, id := range []string{"resumable", "batch"} {
			job := &Job{ID: id, State: "running", Queued: tx.Now(), Attempt: 1, Starts: 1, Machine: m.ID, Session: m.Session,
				Spec:   Spec{Resumable: id == "resumable", Priority: "experiment"},
				Copies: []Copy{{Attempt: 1, Machine: m.ID, Session: m.Session}}}
			tx.Set(coreJobKey(id), &coreRecord{job: job})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	old, _ := writer.View().Get(coreMachineKey(m.ID))
	if waiting, err := leaveCoreWorker(ctx, writer, m.ID, false); err != nil || !waiting {
		t.Fatalf("polite leave: waiting=%t, error %v", waiting, err)
	}
	if j := current("resumable"); j.State != "stopping" || j.ReleaseConfirmed || attemptMove(j) != moveLeave {
		t.Fatalf("leave lost the stop or custody fence: %+v", j)
	}
	if current("batch").State != "running" {
		t.Fatal("polite leave interrupted non-resumable work")
	}
	clock.Advance(time.Minute)
	if err := writer.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	silent, _ := writer.View().Get(coreMachineKey(m.ID))
	if !silent.machine.Suspect || silent.machine.Gone || current("batch").Losses != 0 {
		t.Fatal("wall arrival expiry did not distinguish suspicion from confirmed loss")
	}
	if err := writer.Write(ctx, report); err != nil {
		t.Fatal(err)
	}
	lose := func(tx *coreTx) error {
		return applyCoreWorkerLoss(tx, m.ID, old.contact, "machine quiet for 1m0s", DefaultProductionInfrastructureRetries)
	}
	if err := writer.Write(ctx, lose); !errors.Is(err, ErrStale) {
		t.Fatalf("renewed contact accepted earlier loss decision: %v", err)
	}
	fresh, _ := writer.View().Get(coreMachineKey(m.ID))
	if !fresh.machine.Leaving || fresh.machine.Suspect {
		t.Fatal("accepted contact dropped leave or retained suspicion")
	}
	clock.Advance(time.Minute)
	if err := writer.Write(ctx, func(tx *coreTx) error {
		return applyCoreWorkerLoss(tx, m.ID, fresh.contact, "machine quiet for 1m0s", DefaultProductionInfrastructureRetries)
	}); err != nil {
		t.Fatal(err)
	}
	batch, resume := current("batch"), current("resumable")
	if batch.State != "queued" || batch.Losses != 1 || !batch.Copies[0].Recoverable || batch.Copies[0].ReleaseConfirmed ||
		resume.State != "queued" || resume.Losses != 0 || resume.Copies[0].Recoverable || resume.Copies[0].ReleaseConfirmed {
		t.Fatalf("unexpected retry and copy custody: batch %s/%d/%+v, resumable %s/%d/%+v",
			batch.State, batch.Losses, batch.Copies[0], resume.State, resume.Losses, resume.Copies[0])
	}
	if err := writer.Write(ctx, func(tx *coreTx) error { return markCoreStarted(tx, result(batch, true)) }); !errors.Is(err, ErrStale) {
		t.Fatalf("requeued execution accepted stale start: %v", err)
	}
}

func TestQueueCoreAppliesDeadlinesBeforeRequests(t *testing.T) {
	writer, clock, store := openCoreTestWriter(t, nil)
	ctx := context.Background()
	due := clock.Now().Add(time.Minute)
	job := &Job{ID: "waiting", State: "queued", Queued: clock.Now(), Spec: Spec{GiveUpAt: &due}}
	if err := writer.Write(ctx, func(tx *coreTx) error { return putCoreSubmission(tx, job, "") }); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	if err := writer.Write(ctx, func(tx *coreTx) error {
		j, err := coreJobInTx(tx, job.ID)
		if err != nil {
			return err
		}
		if j.State != "failed" || j.FinishedAt == nil || !j.FinishedAt.Equal(due) {
			t.Errorf("request saw job at its give-up time as %s, finished at %v", j.State, j.FinishedAt)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertCoreIndex(t, store, []string{})
}
