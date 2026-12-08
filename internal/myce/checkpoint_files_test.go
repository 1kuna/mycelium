package myce

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	tus "github.com/tus/tusd/v2/pkg/handler"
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
				WithCheckpointAvailability(func() bool { return true }), WithFileStore(t.TempDir(), !nas))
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

type interruptedUploadBody struct{ io.Reader }

func (b interruptedUploadBody) Read(p []byte) (int, error) {
	n, _ := io.ReadFull(b.Reader, p)
	return n, os.ErrDeadlineExceeded
}

type releaseUploadOnLockKey struct{}
type releaseUploadLocker struct{ tus.Locker }
type releaseUploadLock struct{ lock tus.Lock }

func (l releaseUploadLocker) NewLock(id string) (tus.Lock, error) {
	lock, err := l.Locker.NewLock(id)
	return releaseUploadLock{lock}, err
}

func (l releaseUploadLock) Lock(ctx context.Context, release func()) error {
	err := l.lock.Lock(ctx, release)
	if err == nil && ctx.Value(releaseUploadOnLockKey{}) != nil {
		release()
	}
	return err
}

func (l releaseUploadLock) Unlock() error { return l.lock.Unlock() }

func TestLocalFirstCheckpointTransferAlerts(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		status     int
		offset     int
	}{
		{"interrupted body", "file_upload_interrupted", http.StatusRequestTimeout, 16},
		{"competing release", "status_unavailable", http.StatusServiceUnavailable, 0},
		{"capacity refusal", "file_store_capacity", http.StatusInsufficientStorage, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := fixture(t)
			refused := tc.status == http.StatusInsufficientStorage
			if err := q.ConfigureFileStore(t.TempDir(), false); err != nil {
				t.Fatal(err)
			}
			if refused { // The volume sits at its disk floor.
				q.files.diskProbe = func(string) (DiskReading, error) {
					return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: cacheFreeFloor(1 << 40)}, nil
				}
			}
			j, spool := fileGenerationAssignment(t, q)
			writeFileGeneration(t, j, 1)
			if tc.status == http.StatusServiceUnavailable {
				q.files.locks = releaseUploadLocker{q.files.locks}
			}
			var patches, firstStatus atomic.Int32
			var checkedOffset, resumed atomic.Bool
			api := (API{Queue: q, Token: "test"}).Handler()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead && r.Header.Get("Tus-Resumable") != "" && firstStatus.Load() != 0 {
					checkedOffset.Store(true)
				}
				if r.Method == http.MethodPatch {
					switch patches.Add(1) {
					case 1:
						if tc.status == http.StatusServiceUnavailable {
							r = r.WithContext(context.WithValue(r.Context(), releaseUploadOnLockKey{}, true))
						} else {
							r.Body = io.NopCloser(interruptedUploadBody{io.LimitReader(r.Body, int64(tc.offset))})
						}
						reply := httptest.NewRecorder()
						api.ServeHTTP(reply, r)
						if reply.Header().Get("X-Myce-Error-Code") == tc.code {
							firstStatus.Store(int32(reply.Code))
						}
						maps.Copy(w.Header(), reply.Header())
						w.WriteHeader(reply.Code)
						_, _ = w.Write(reply.Body.Bytes())
						return
					case 2:
						resumed.Store(checkedOffset.Load() && r.Header.Get("Upload-Offset") == strconv.Itoa(tc.offset))
					}
				}
				api.ServeHTTP(w, r)
			}))
			defer server.Close()

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			w := Worker{Client: Client{URL: server.URL, Token: "test"}, Machine: machine(j.Machine, "fake")}
			s := &workerStore{dir: spool, fileProgress: checkpointIO[int64]{timeout: -1}}
			err := w.observeRunningFileCheckpoint(ctx, s, j)
			if refused {
				var response *HTTPError
				if !errors.As(err, &response) || response.Status != tc.status || response.Code != tc.code {
					t.Fatalf("expected HTTP %d %s, got %v", tc.status, tc.code, err)
				}
			} else if !errors.Is(err, errCheckpointMirrorPending) || firstStatus.Load() != int32(tc.status) || !resumed.Load() {
				t.Fatalf("expected HTTP %d %s and a PATCH at offset %d after HEAD, got status %d, resumed=%t, error=%v",
					tc.status, tc.code, tc.offset, firstStatus.Load(), resumed.Load(), err)
			}
			w.Machine.FileTransfer = s.state.FileTransfer.fileTransferOutcome
			if _, err := w.fixtureCheckin(ctx, Checkin{Machine: w.Machine, Running: &Execution{ID: j.ID, Attempt: j.Attempt}}); err != nil || q.Tick() != nil {
				t.Fatal("check-in then tick:", err)
			}
			q.mu.Lock()
			defer q.mu.Unlock()
			// The machine row carries the worker's refusal.
			if got := q.s.Machines[j.Machine].FileTransfer.State == fileTransferRefused; got != refused {
				t.Fatalf("machine file transfer refused=%t, want %t", got, refused)
			}
		})
	}
}

func TestLocalFilesNewGenerationWhileOlderMirrorUploads(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), clock,
		WithCheckpointAvailability(func() bool { return true }), WithFileStore(t.TempDir(), false))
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
		return publishOutputDelivery(j, store, root, progress, nil)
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
	middle := offer(2)
	clock.Advance(time.Second)
	newer := offer(3)
	if got := bestFileCheckpoint(job(t, q, j.ID)); got != nil {
		t.Fatalf("unverified checkpoint advanced the accepted generation: %+v", got)
	}
	changed := w.fileCheckpointPublication(j, newer, false)
	changed.Checkpoint.Files = maps.Clone(newer.Files)
	changed.Checkpoint.Files[generationMarker] = older.Files[generationMarker]
	var apiErr *HTTPError
	if err := w.Client.Call(t.Context(), http.MethodPost, "/api/files/checkpoint/status", changed, nil); !errors.As(err, &apiErr) || apiErr.Code != "checkpoint_generation_conflict" {
		t.Fatalf("changed manifest for pending generation 3: %v", err)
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
		if got == nil || got.Generation != 3 || !maps.Equal(got.Files, newer.Files) {
			t.Fatalf("newest accepted checkpoint = %+v, want generation 3", got)
		}
	}
	// The in-flight transfer finishes first. Of the queued saves, the newest
	// verifies first, even though generation 2 has waited longer.
	cancel()
	finishDelivery(1)
	finishDelivery(3)
	assertNewest()
	finishDelivery(2)
	if verifiedFileGenerationMirror(job(t, q, j.ID), middle) == nil {
		t.Fatal("generation 2 did not finish its late NAS delivery")
	}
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
