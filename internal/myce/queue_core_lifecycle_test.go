//go:build queuecore

package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"mycelium/internal/jobfiles"
	core "mycelium/internal/queue"
)

func openCoreTestWriter(t *testing.T, project core.Project[coreRecord]) (*core.Queue[coreRecord], *fakeClock, *core.Store) {
	t.Helper()
	root := t.TempDir()
	path := filepath.Join(root, "queue.db")
	db, err := openQueueSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	reader, err := openUsageReader(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	store := core.NewStore(db, reader, nil)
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
	peer, err := prepareCoreContact(keyedFixtureCheckin(Checkin{Machine: cpuBackfillMachine("peer", 32)}), clock.Now())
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
		if err := acceptCoreContact(tx, peer, 3*time.Minute, 3*time.Minute, false); err != nil {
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
	if err := writer.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := confirmCoreLosses(ctx, writer, coreLiveness{productionRetries: DefaultProductionInfrastructureRetries}, clock.Now()); err != nil {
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

func TestQueueCoreDeadlineKeepsCustodyAndResumesOwnedPieces(t *testing.T) {
	writer, clock, store := openCoreTestWriter(t, nil)
	ctx := t.Context()
	worker := cpuBackfillMachine("worker", 32)
	checkin, err := prepareCoreContact(keyedFixtureCheckin(Checkin{Machine: worker}), clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	due := clock.Now().Add(time.Minute)
	launch := &Job{
		ID: "launch", State: "running", Queued: clock.Now(),
		Machine: worker.ID, Session: worker.Session, Attempt: 1, Spec: Spec{Priority: "production", StartBy: &due},
		Copies: []Copy{{Machine: worker.ID, Session: worker.Session, Attempt: 1, Recoverable: true}},
	}
	parent := &Job{ID: "parent", State: "paused", Pause: &JobPause{Until: &due}, PauseRevision: 7,
		FanOut: &FanOutProgress{Children: []string{"member", "owner-paused"}}}
	child := &Job{ID: "member", State: "paused", Pause: &JobPause{Parent: parent.ID, Until: &due}, PauseRevision: 3}
	owned := &Job{ID: "owner-paused", State: "paused", Pause: &JobPause{Reason: "owner requested"}, PauseRevision: 5}
	if err := writer.Write(ctx, func(tx *coreTx) error {
		for _, job := range []*Job{launch, parent, child, owned} {
			tx.Set(coreJobKey(job.ID), &coreRecord{job: job})
		}
		return acceptCoreContact(tx, checkin, 2*time.Minute, 2*time.Minute, true)
	}); err != nil {
		t.Fatal(err)
	}
	before := writer.View()
	clock.Advance(time.Minute)
	if err := writer.Write(ctx, func(tx *coreTx) error {
		row, _ := tx.Get(coreJobKey(launch.ID))
		j := row.job
		if j.State != "failed" || j.StopAt == nil || !j.StopAt.Equal(due) || j.ReleaseConfirmed || j.Copies[0].Recoverable {
			t.Errorf("start deadline changed exact custody incorrectly: state %s, stop %v, copy %+v", j.State, j.StopAt, j.Copies[0])
		}
		root, _ := tx.Get(coreRootKey)
		key := releaseKey(HostRelease{Job: j.ID, Machine: j.Machine, Session: j.Session, Attempt: j.Attempt})
		if release := root.root.HostReleases[key]; !release.CleanupFailed || !release.Until.Equal(due) {
			t.Errorf("start deadline missed the retained release: %+v", release)
		}
		for _, job := range []*Job{parent, child} {
			row, _ := tx.Get(coreJobKey(job.ID))
			if row.job.State != "queued" || row.job.Pause != nil || row.job.PauseRevision != job.PauseRevision+1 {
				t.Errorf("pause deadline did not resume %s: state %s, pause %+v", job.ID, row.job.State, row.job.Pause)
			}
		}
		row, _ = tx.Get(coreJobKey(owned.ID))
		if row.job.State != "paused" || row.job.PauseRevision != owned.PauseRevision {
			t.Error("parent timer overrode an independently owned pause")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if old, _ := before.Get(coreJobKey(launch.ID)); old.job.State != "running" || !old.job.Copies[0].Recoverable {
		t.Fatal("deadline modified the previous publication")
	}
	if job, err := readCoreJob(ctx, store, launch.ID); err != nil || job.State != "failed" {
		t.Fatalf("deadline state not durable, error %v", err)
	}
}

func TestQueueCoreCompletesOnlyCurrentAttempt(t *testing.T) {
	writer, clock, store := openCoreTestWriter(t, nil)
	ctx := t.Context()
	m := cpuBackfillMachine("worker", 32)
	checkin, err := prepareCoreContact(keyedFixtureCheckin(Checkin{Machine: m}), clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	job := &Job{
		ID: "result", State: "running", Queued: clock.Now(),
		Machine: m.ID, Session: m.Session, Attempt: 2,
		Copies: []Copy{
			{Attempt: 1, Machine: m.ID, Session: m.Session},
			{Attempt: 2, Machine: m.ID, Session: m.Session},
		},
		Spec:          Spec{Project: "test", Priority: "experiment", Outputs: map[string]string{"output": "output"}},
		FileTransport: true,
	}
	consumer := &Job{ID: "consumer", State: "queued", Queued: clock.Now(), Spec: Spec{
		Project: job.Spec.Project, Priority: job.Spec.Priority,
		After: &PieceDependency{Job: job.ID, Outputs: map[string]string{"input": "output"}},
	}}
	blobs, err := jobfiles.OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("accepted producer output")
	ref := FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), SizeBytes: int64(len(data))}
	if err := blobs.Put(ctx, ref, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Write(ctx, func(tx *coreTx) error {
		tx.Set(coreJobKey(job.ID), &coreRecord{job: job})
		tx.Set(coreJobKey(consumer.ID), &coreRecord{job: consumer})
		return acceptCoreContact(tx, checkin, time.Minute, time.Minute, true)
	}); err != nil {
		t.Fatal(err)
	}
	config := coreResultConfig{coreCheckinConfig: coreCheckinConfig{clock: clock}, files: newCoreFiles(blobs, false)}
	current := result(job, true)
	current.OutputRefs = FileManifest{"output": ref}
	blocked, _ := writer.View().Get(coreJobKey(consumer.ID))
	stale := current
	stale.Attempt--
	if err := completeCore(ctx, writer, store, config, stale); !errors.Is(err, ErrStale) {
		t.Fatalf("superseded payload got %v", err)
	}
	row, _ := writer.View().Get(coreJobKey(job.ID))
	if j := row.job; j.State != "running" || !j.Copies[0].ReleaseConfirmed || j.Copies[1].ReleaseConfirmed {
		t.Fatalf("superseded release changed live execution: %s, copies %+v", j.State, j.Copies)
	}
	stale = current
	stale.Session = "another-session"
	if err := completeCore(ctx, writer, store, config, stale); !errors.Is(err, ErrStale) {
		t.Fatalf("other session got %v", err)
	}
	if latest, _ := writer.View().Get(coreJobKey(job.ID)); latest != row {
		t.Fatal("unknown session changed the live row")
	}
	if latest, _ := writer.View().Get(coreJobKey(consumer.ID)); latest != blocked || dependencyReady(latest.job) {
		t.Fatal("stale completion changed the consumer")
	}
	if err := completeCore(ctx, writer, store, config, current); err != nil {
		t.Fatal(err)
	}
	finished, err := readCoreJob(ctx, store, job.ID)
	if err != nil || finished == nil || finished.State != "succeeded" || !finished.ReleaseConfirmed {
		t.Fatalf("current result was not durable: %+v, %v", finished, err)
	}
	bound, err := readCoreJob(ctx, store, consumer.ID)
	if err != nil || bound == nil || !dependencyReady(bound) || bound.Dependency.Execution != current.Execution || bound.Dependency.Files["input"] != ref {
		t.Fatalf("consumer did not bind the durable result: %+v, %v", bound, err)
	}
	if err := completeCore(ctx, writer, store, config, current); err != nil {
		t.Fatalf("terminal result replay got %v", err)
	}
}

func TestQueueCoreFanOutSettlesAcrossRestart(t *testing.T) {
	ctx := t.Context()
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	open := func() *coreRuntime {
		t.Helper()
		runtime, err := openCoreRuntime(ctx, filepath.Join(dir, "queue.db"), dir, clock, corePlanningConfig{}, nil, nil, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = runtime.Close() })
		return runtime
	}
	runtime := open()
	machine := cpuBackfillMachine("worker", 32)
	checkin, err := prepareCoreContact(keyedFixtureCheckin(Checkin{Machine: machine}), clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	parent := &Job{ID: "parent", State: "queued", Queued: clock.Now(), Spec: Spec{
		Project: "test", Priority: "experiment", FanOut: &FanOut{Pieces: []FanOutPiece{{Key: "a"}, {Key: "b"}}},
		Outputs: map[string]string{"output": "output"},
	}, FanOut: &FanOutProgress{Next: 2, Children: []string{"a", "b"}}}
	child := func(id string) *Job {
		return &Job{ID: id, State: "running", Queued: clock.Now(), Machine: machine.ID, Session: machine.Session, Attempt: 1,
			Spec: Spec{Project: parent.Spec.Project, Priority: parent.Spec.Priority}, Batch: &BatchWork{Parent: parent.ID, Pieces: []FanOutPiece{{Key: id}}},
			Copies: []Copy{{Machine: machine.ID, Session: machine.Session, Attempt: 1}}, OutputFiles: map[string]string{"output": id + "/output"}}
	}
	a, b := child("a"), child("b")
	consumer := func(id, piece, output string) *Job {
		return &Job{ID: id, State: "queued", Queued: clock.Now(), Spec: Spec{Project: parent.Spec.Project, Priority: parent.Spec.Priority,
			After: &PieceDependency{Job: parent.ID, Piece: piece, Outputs: map[string]string{"input": output}}}}
	}
	partial, whole := consumer("partial", "a", "output"), consumer("whole", "", "b/output")
	if err := runtime.writer.Write(ctx, func(tx *coreTx) error {
		for _, job := range []*Job{a, b, parent, partial, whole} {
			tx.Set(coreJobKey(job.ID), &coreRecord{job: job})
		}
		return acceptCoreContact(tx, checkin, time.Minute, time.Minute, true)
	}); err != nil {
		t.Fatal(err)
	}
	complete := func(j *Job) {
		t.Helper()
		config := coreResultConfig{coreCheckinConfig: coreCheckinConfig{clock: clock}}
		if err := completeCore(ctx, runtime.writer, runtime.store, config, result(j, true)); err != nil {
			t.Fatal(err)
		}
	}
	complete(a)
	view := runtime.writer.View()
	partialRow, _ := view.Get(coreJobKey(partial.ID))
	wholeRow, _ := view.Get(coreJobKey(whole.ID))
	if !dependencyReady(partialRow.job) || partialRow.job.Dependency.Execution != (Execution{ID: a.ID, Attempt: a.Attempt}) || dependencyReady(wholeRow.job) {
		t.Fatal("partial result did not release exactly the piece consumer")
	}
	if row, _ := view.Get(coreJobKey(a.ID)); row != nil {
		t.Fatal("settled piece remains in the live job index")
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	runtime = open()
	complete(b)
	finished, err := readCoreJob(ctx, runtime.store, parent.ID)
	if err != nil || finished == nil || finished.State != "succeeded" || len(finished.OutputFiles) != 2 {
		t.Fatalf("parent lost a piece across restart: %+v, %v", finished, err)
	}
	wholeRow, _ = runtime.writer.View().Get(coreJobKey(whole.ID))
	if !dependencyReady(wholeRow.job) || wholeRow.job.Dependency.Inputs["input"] != "b/output" {
		t.Fatal("whole consumer did not receive the accepted output")
	}
}
