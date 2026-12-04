package myce

import (
	"context"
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

func TestLocalFirstCheckpointTransferAlerts(t *testing.T) {
	for _, tc := range []struct {
		name    string
		limit   int64
		refused bool
	}{
		{name: "waiting for durable delivery", limit: 128 << 20},
		{name: "file store refused the upload", limit: 1 << 20, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := fixture(t)
			if err := q.ConfigureFileStore(t.TempDir(), tc.limit, false); err != nil {
				t.Fatal(err)
			}
			j, spool := fileGenerationAssignment(t, q)
			w := localWorker(t, q, j)
			writeFileGeneration(t, j, 1)
			_, err := w.publishRunningFileCheckpoint(t.Context(), j, spool)
			if tc.refused {
				var api *HTTPError
				if !errors.As(err, &api) || api.Code != "file_store_capacity" {
					t.Fatalf("expected a real capacity refusal, got %v", err)
				}
			} else if !errors.Is(err, errCheckpointMirrorPending) {
				t.Fatalf("expected a pending checkpoint publication, got %v", err)
			}
			m := w.Machine
			diagnostic := filePublicationDiagnostic(err, "checkpoint transfer pending")
			// Reports from concurrent attempts can arrive in either order.
			m.FileTransferError = preferTransferError("another publication pending", diagnostic)
			if reversed := preferTransferError(diagnostic, "another publication pending"); m.FileTransferError != reversed {
				t.Fatalf("transfer status depends on attempt order: %q vs %q", m.FileTransferError, reversed)
			}
			check(t, q, m, &j)
			if err := q.Tick(); err != nil {
				t.Fatal(err)
			}
			q.mu.Lock()
			defer q.mu.Unlock()
			want := 0
			if tc.refused {
				want = 1
				if events := alertsOf(q, "staging_cache_refused"); len(events) != 1 || events[0].Reason != "worker_transfer_refused" {
					t.Fatalf("expected worker_transfer_refused, got %+v", events)
				}
			}
			requireIncident(t, q, "staging_cache_refused", "cache/"+m.ID, want, tc.refused)
		})
	}
}

func (w Worker) publishFileCheckpoint(j Job, parent string) (int64, error) {
	return w.publishFileCheckpointContext(context.Background(), j, parent)
}
