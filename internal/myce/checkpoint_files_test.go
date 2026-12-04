package myce

import (
	"context"
	"errors"
	"maps"
	"net/http"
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
			restored, err := localWorker(t, q, *next).prepareFileCheckpoint(t.Context(), *next, t.TempDir())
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

func TestLocalFilesNewGenerationWhileOlderMirrorUploads(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), clock,
		WithCheckpointAvailability(func() bool { return true }), WithFileStore(t.TempDir(), 128<<20, false))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q.deliveryPublish = func(j Job, store *FileStore, root string, progress func()) error {
		if j.mirror.Generation == 1 && j.mirror.Attempts == 1 {
			<-ctx.Done()
			return errDeliveryDestination
		}
		return publishOutputDelivery(j, store, root, progress)
	}
	j, _ := fileGenerationAssignment(t, q)
	w := localWorker(t, q, j)
	offer := func(generation int64) FileCheckpoint {
		t.Helper()
		save := writeFileGeneration(t, j, generation)
		if _, err := w.publishFileCheckpoint(j, t.TempDir()); !errors.Is(err, errCheckpointMirrorPending) {
			t.Fatalf("offer generation %d: want pending NAS verification, got %v", generation, err)
		}
		return save
	}
	older := offer(1)
	advanceDelivery(t, q)
	if mirror := job(t, q, j.ID).CheckpointMirrors[checkpointMirrorKey(j.Attempt, 1)]; mirror.Delivery.State != "publishing" {
		t.Fatalf("generation 1 delivery state = %s, want publishing", mirror.Delivery.State)
	}
	clock.Advance(time.Second)
	newer := offer(2)
	if got := bestFileCheckpoint(job(t, q, j.ID)); got != nil {
		t.Fatalf("unverified checkpoint advanced the accepted generation: %+v", got)
	}
	changed := w.fileCheckpointPublication(j, newer, false)
	changed.Checkpoint.Files = maps.Clone(newer.Files)
	changed.Checkpoint.Files[generationMarker] = older.Files[generationMarker]
	var apiErr *HTTPError
	if err := w.Client.Call(t.Context(), http.MethodPost, "/api/files/checkpoint/status", changed, nil); !errors.As(err, &apiErr) || apiErr.Code != "checkpoint_generation_conflict" {
		t.Fatalf("changed manifest for pending generation 2: %v", err)
	}

	finishDelivery := func(generation int64) {
		t.Helper()
		active := q.deliveryActive
		if active == nil || active.job.mirror.Generation != generation {
			t.Fatalf("expected active delivery of generation %d", generation)
		}
		select {
		case err := <-active.done:
			active.done <- err
		case <-time.After(10 * time.Second):
			t.Fatalf("generation %d delivery did not finish", generation)
		}
		advanceDelivery(t, q)
	}
	assertNewest := func() {
		t.Helper()
		got := bestFileCheckpoint(job(t, q, j.ID))
		if got == nil || got.Generation != 2 || !maps.Equal(got.Files, newer.Files) {
			t.Fatalf("newest accepted checkpoint = %+v, want generation 2", got)
		}
	}
	// Generation 1's transfer fails and backs off, so generation 2 verifies first.
	cancel()
	finishDelivery(1)
	finishDelivery(2)
	assertNewest()
	clock.Advance(deliveryRetryDelay)
	advanceDelivery(t, q)
	finishDelivery(1)
	if verifiedFileGenerationMirror(job(t, q, j.ID), older) == nil {
		t.Fatal("generation 1 did not finish its late NAS delivery")
	}
	if err := q.publishCheckpoint(t.Context(), w.fileCheckpointPublication(j, older, false)); !errors.Is(err, ErrStale) {
		t.Fatalf("late offer of generation 1: %v", err)
	}
	assertNewest()
}

func (w Worker) publishFileCheckpoint(j Job, parent string) (int64, error) {
	return w.publishFileCheckpointContext(context.Background(), j, parent)
}
