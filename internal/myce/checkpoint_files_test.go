package myce

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func fileGenerationAssignment(t *testing.T, q *Queue) (Job, string) {
	t.Helper()
	s := spec("experiment")
	s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	m := machine("file-writer", "fake")
	m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
	check(t, q, m, nil)
	queued := submit(t, q, s)
	j := check(t, q, m, nil).Job
	if j == nil || j.ID != queued.ID {
		t.Fatal("file checkpoint assignment missing", j)
	}
	stateDir := t.TempDir()
	j.Checkpoint = filepath.Join(stateDir, "local-checkpoints", j.ID, strconv.Itoa(j.Attempt))
	if err := os.MkdirAll(attemptCheckpoint(*j), 0700); err != nil {
		t.Fatal(err)
	}
	return *j, stateDir
}

func writeFileGeneration(t *testing.T, j Job, generation int64) FileCheckpoint {
	t.Helper()
	source := `
import os
from mycelium import Checkpoint
checkpoint = Checkpoint()
n = int(os.environ["TEST_CHECKPOINT_GENERATION"])
with checkpoint.save_files(expected_bytes=3 << 20) as folder:
    (folder / "model.bin").write_bytes(bytes([n, 0xff]) * (1 << 20))
    (folder / "nested").mkdir()
    (folder / "nested" / "optimizer.json").write_bytes(bytes([0, n]) * (1 << 19) + b"\x00")
assert checkpoint.load_files() == folder
`
	cmd := exec.Command("python3", "-c", source)
	clientPath, err := filepath.Abs("../../clients/python/src")
	if err != nil {
		t.Fatal(err)
	}
	cmd.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1", "PYTHONPATH="+clientPath,
		"MYCE_CHECKPOINT_DIR="+attemptCheckpoint(j), "MYCE_CHECKPOINT_PROTOCOL="+localFilesProtocol,
		"TEST_CHECKPOINT_GENERATION="+strconv.FormatInt(generation, 10))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, string(output))
	}
	save, err := readFileGeneration(attemptCheckpoint(j))
	if err != nil || save.Generation != generation || len(save.Files) != 3 ||
		save.Files[generationDirectory(generation)+"/model.bin"].SizeBytes != 2<<20 ||
		save.Files[generationDirectory(generation)+"/nested/optimizer.json"].SizeBytes <= 1<<20 {
		t.Fatal("binary multi-file publication missing", save, err)
	}
	return save
}

func TestLocalFilesMirrorResumeAndWorkerMigration(t *testing.T) {
	q, clock := fixture(t)
	j, writerState := fileGenerationAssignment(t, q)
	w := localWorker(t, q, j)
	w.CheckpointRoot = q.root

	// Leave the configured NAS unavailable during the actual payload save.
	// Neither the helper nor the worker's ingress requires a NAS mount.
	offline := q.root + "-offline"
	if err := os.Rename(q.root, offline); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := os.Stat(offline); err == nil {
			_ = os.Rename(offline, q.root)
		}
	}()
	first := writeFileGeneration(t, j, 1)
	if _, err := os.Stat(q.root); !os.IsNotExist(err) {
		t.Fatal("the save accessed or recreated the NAS path", err)
	}
	if _, err := w.publishFileCheckpoint(j, t.TempDir()); !errors.Is(err, errCheckpointMirrorPending) {
		t.Fatal("queue should have staged a pending mirror", err)
	}
	if bestFileCheckpoint(job(t, q, j.ID)) != nil {
		t.Fatal("unmirrored generation advanced the durable floor")
	}
	if _, err := os.Stat(filepath.Join(attemptCheckpoint(j), checkpointAck)); !os.IsNotExist(err) {
		t.Fatal("unmirrored generation acknowledged", err)
	}
	if err := os.Rename(offline, q.root); err != nil {
		t.Fatal(err)
	}

	// Interrupt the real publisher at the second large file, after the first
	// file is synced. The retry must reuse the staged file.
	model := generationDirectory(1) + "/model.bin"
	optimizer := first.Files[generationDirectory(1)+"/nested/optimizer.json"]
	blob := q.files.blob(optimizer)
	held := filepath.Join(t.TempDir(), "interruption")
	if err := os.Rename(blob, held); err != nil {
		t.Fatal(err)
	}
	advanceDelivery(t, q)
	await(t, func() bool {
		advanceDelivery(t, q)
		return job(t, q, j.ID).CheckpointMirrors[checkpointMirrorKey(j.Attempt, 1)].Delivery.State == "failed"
	})
	m := job(t, q, j.ID).CheckpointMirrors[checkpointMirrorKey(j.Attempt, 1)]
	dest := filepath.Join(m.Prefix, j.ID, strconv.Itoa(j.Attempt))
	stage := filepath.Join(q.root, filepath.Dir(dest), ".delivery-1")
	staged, err := os.Stat(filepath.Join(stage, model))
	if err != nil {
		t.Fatal("first synced mirror file did not survive", err)
	}
	if err = os.Rename(held, blob); err != nil {
		t.Fatal(err)
	}
	clock.Advance(deliveryRetryDelay)
	await(t, func() bool {
		advanceDelivery(t, q)
		return !checkpointMirrorsPending(job(t, q, j.ID))
	})
	replayed, err := os.Stat(filepath.Join(q.root, dest, model))
	if err != nil || !os.SameFile(staged, replayed) {
		t.Fatal("mirror rebuilt the staged file on replay", err)
	}
	if accepted, err := w.publishFileCheckpoint(j, t.TempDir()); err != nil || accepted != 1 {
		t.Fatal("first generation was not acknowledged", accepted, err)
	}

	second := writeFileGeneration(t, j, 2)
	if _, err = w.publishFileCheckpoint(j, t.TempDir()); !errors.Is(err, errCheckpointMirrorPending) {
		t.Fatal("second mirror was not staged", err)
	}
	if got := bestFileCheckpoint(job(t, q, j.ID)); got.Generation != 1 {
		t.Fatal("pending save displaced the accepted floor", got)
	}
	await(t, func() bool {
		advanceDelivery(t, q)
		return !checkpointMirrorsPending(job(t, q, j.ID))
	})
	if accepted, err := w.publishFileCheckpoint(j, t.TempDir()); err != nil || accepted != 2 {
		t.Fatal("second generation was not acknowledged", accepted, err)
	}
	if _, err = os.Stat(filepath.Join(attemptCheckpoint(j), generationDirectory(1))); !os.IsNotExist(err) {
		t.Fatal("superseded worker bytes still retained", err)
	}

	// Keep the accepted floor in the queue store. The verified mirror covers
	// earlier generations and can restore a blob reclaimed by an older release.
	q.mu.RLock()
	refs := q.captureFileReferences(true, nil, nil, false)
	q.mu.RUnlock()
	for _, ref := range second.Files {
		if refs[ref.SHA256].collectionEligible() {
			t.Fatal("an active resume floor could be collected", ref)
		}
	}
	release := result(&j, false)
	release.ReleaseOnly = true
	if err = q.Complete(release); err != nil {
		t.Fatal(err)
	}
	if err = q.update(func() error { q.requeue(q.touchJob(j.ID), "test move", false); return nil }); err != nil {
		t.Fatal(err)
	}
	nextMachine := machine("file-reader", "fake")
	nextMachine.Capabilities = append(nextMachine.Capabilities, localFilesProtocol)
	next := check(t, q, nextMachine, nil).Job
	if next == nil || next.ResumeFiles == nil || next.ResumeFiles.Generation != 2 || next.Progress != 2 {
		t.Fatal("next worker did not inherit the accepted floor", next)
	}
	check(t, q, nextMachine, next)
	if got := job(t, q, j.ID).Progress; got != 2 {
		t.Fatal("resumed attempt heartbeat regressed the floor", got)
	}
	restore := func() {
		t.Helper()
		next.Checkpoint = t.TempDir()
		other := localWorker(t, q, *next)
		restored, err := other.prepareFileCheckpoint(*next, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		for name, ref := range second.Files {
			if err := verifyFile(t.Context(), filepath.Join(restored, name), ref); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.Rename(q.root, offline); err != nil {
		t.Fatal(err)
	}
	restore()
	if err := os.Rename(offline, q.root); err != nil {
		t.Fatal(err)
	}
	for name, ref := range second.Files {
		path := q.files.blob(ref)
		if name == generationMarker {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data[0] ^= 1
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
		} else if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	restore()
	if _, err := w.publishFileCheckpoint(j, t.TempDir()); !stale(err) {
		t.Fatal("replaced attempt replay was not rejected", err)
	}
	// Early retention requires both queue authority and local proof that
	// the released folder contains only the accepted generation.
	partial := filepath.Join(attemptCheckpoint(j), generationDirectory(3))
	if err = os.Mkdir(partial, 0700); err != nil {
		t.Fatal(err)
	}
	if err = w.retainWorkerFiles(context.Background(), writerState, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(partial); err != nil {
		t.Fatal("retention removed an unpublished generation", err)
	}
	if err = w.retainWorkerFiles(context.Background(), writerState, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(j.Checkpoint); !os.IsNotExist(err) {
		t.Fatal("superseded verified folder still occupies worker disk", err)
	}
}

func TestLocalFilesQueueStoreAndLateMirrorFence(t *testing.T) {
	for _, nas := range []bool{false, true} {
		name := "queue-store"
		if nas {
			name = "late-mirror"
		}
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{now: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
			q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), clock,
				WithCheckpointAvailability(func() bool { return true }), WithFileStore(t.TempDir(), 128<<20, !nas))
			if err != nil {
				t.Fatal(err)
			}
			defer q.Close()
			j, _ := fileGenerationAssignment(t, q)
			w := localWorker(t, q, j)
			save := writeFileGeneration(t, j, 1)
			accepted, err := w.publishFileCheckpoint(j, t.TempDir())
			if nas && !errors.Is(err, errCheckpointMirrorPending) || !nas && (err != nil || accepted != 1) {
				t.Fatal(accepted, err)
			}
			if err = q.update(func() error { q.requeue(q.touchJob(j.ID), "test loss", true); return nil }); err != nil {
				t.Fatal(err)
			}
			m := machine("another-worker", "fake")
			m.Capabilities = append(m.Capabilities, localFilesProtocol)
			next := check(t, q, m, nil).Job
			if next == nil || next.Attempt <= j.Attempt {
				t.Fatal("no replacement assignment", next)
			}
			if nas {
				await(t, func() bool {
					advanceDelivery(t, q)
					return !checkpointMirrorsPending(job(t, q, j.ID))
				})
				if bestFileCheckpoint(job(t, q, j.ID)) != nil {
					t.Fatal("late mirror advanced the replaced attempt's durable floor")
				}
				return
			}
			next.Checkpoint = t.TempDir()
			restored, err := localWorker(t, q, *next).prepareFileCheckpoint(*next, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			for name, ref := range save.Files {
				if err = verifyFile(context.Background(), filepath.Join(restored, name), ref); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestLocalFilesPublicationAllowsUnrelatedFileRetirement(t *testing.T) {
	q, clock, client := retentionFixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 64<<20, true); err != nil {
		t.Fatal(err)
	}
	j, _ := fileGenerationAssignment(t, q)
	save := writeFileGeneration(t, j, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for name, ref := range save.Files {
		if err := client.UploadJobInput(ctx, filepath.Join(attemptCheckpoint(j), name), ref); err != nil {
			t.Fatal(err)
		}
	}
	_, orphan := retentionJobInput(t, client, "unrelated expired upload")
	clock.Advance(testFileRetention + time.Nanosecond)
	paused := make(chan struct{})
	resume := make(chan struct{})
	q.files.syncDir = func(dir string) error {
		close(paused)
		select {
		case <-resume:
			return syncWorkerDir(dir)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan error, 1)
	joined := make(chan struct{})
	defer func() {
		cancel()
		<-joined
	}()
	go func() {
		defer close(joined)
		done <- client.Call(ctx, "POST", "/api/files/checkpoint", checkpointPublication{Result: result(&j, true), Checkpoint: save}, nil)
	}()
	select {
	case <-paused:
	case err := <-done:
		t.Fatalf("checkpoint publication did not reach its durability barrier: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	err := q.reclaimPublishedFilesContext(ctx)
	_, orphanErr := os.Lstat(q.files.blob(orphan))
	close(resume)
	if publishErr := <-done; publishErr != nil {
		t.Fatal(publishErr)
	}
	if err != nil || !errors.Is(orphanErr, os.ErrNotExist) {
		t.Fatalf("checkpoint delayed unrelated retirement: %v %v", err, orphanErr)
	}
	for name, ref := range save.Files {
		if err := q.files.verify(ctx, ref); err != nil {
			t.Fatalf("retirement removed checkpoint file %s: %v", name, err)
		}
	}
}

func TestLocalFilesExpiredStopRetainsPublicationFence(t *testing.T) {
	q, clock := fixture(t)
	j, _ := fileGenerationAssignment(t, q)
	if err := q.Leave(j.Machine, false); err != nil {
		t.Fatal(err)
	}
	clock.Advance(StopGrace + time.Second)
	// The worker stays connected. Cross the legacy queue deadline without
	// introducing simultaneous worker loss.
	if err := q.update(func() error {
		q.touchMachine(j.Machine).LastSeen = clock.Now()
		q.maintain()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	stopping := job(t, q, j.ID)
	if stopping.State != "stopping" || stopping.Attempt != j.Attempt || stopping.ReleaseConfirmed {
		t.Fatalf("old stop deadline abandoned the save: %+v", stopping)
	}
	q.mu.RLock()
	d := q.stoppingAttemptDirective(stopping)
	q.mu.RUnlock()
	if !d.SaveAndExit || d.Kill {
		t.Fatalf("expired cooperative stop forced a kill: %+v", d)
	}

	writeFileGeneration(t, j, 1)
	w := localWorker(t, q, j)
	if _, err := w.publishFileCheckpoint(j, t.TempDir()); !errors.Is(err, errCheckpointMirrorPending) {
		t.Fatal("stopping attempt lost its publication fence", err)
	}
	await(t, func() bool {
		advanceDelivery(t, q)
		return !checkpointMirrorsPending(job(t, q, j.ID))
	})
	if got, err := w.publishFileCheckpoint(j, t.TempDir()); err != nil || got != 1 {
		t.Fatal("save past the old deadline was not accepted", got, err)
	}
}

func TestLocalFilesStopPublishesOnlyAcknowledgementRequestedByWriter(t *testing.T) {
	root, spool := t.TempDir(), t.TempDir()
	receipt := filepath.Join(spool, "stop.json")
	if err := saveWorkerJSON(spool, "stop.json", int64(1)); err != nil {
		t.Fatal(err)
	}
	marker := FileRef{SHA256: "marker", SizeBytes: 123}
	save := FileCheckpoint{Generation: 2, Files: FileManifest{generationMarker: marker}}
	check := func(want bool) {
		t.Helper()
		got, err := mayPublishRunningGeneration(root, receipt, save)
		if err != nil || got != want {
			t.Fatal("running publication decision:", got, err)
		}
	}
	check(false)
	request := checkpointAcknowledgement{localFilesProtocol, save.Generation, marker}
	data, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, checkpointAwait), data, 0600); err != nil {
		t.Fatal(err)
	}
	check(true)
	save.Generation++
	check(false)
}

func captureCheckpoint(root, parent string, observers ...*storageObserver) (string, FileCheckpoint, error) {
	return captureLegacyCheckpoint(context.Background(), root, parent, implicitCheckpointLayout, observers...)
}

func (w Worker) publishFileCheckpoint(j Job, parent string) (int64, error) {
	return w.publishFileCheckpointContext(context.Background(), j, parent)
}
