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
	"strings"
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

type interruptedUploadBody struct {
	io.Reader
	err error
}

func (b interruptedUploadBody) Read(p []byte) (int, error) {
	n, _ := io.ReadFull(b.Reader, p)
	return n, b.err
}

type releaseUploadOnLockKey struct{}

type releaseUploadLocker struct{ tus.Locker }

func (l releaseUploadLocker) NewLock(id string) (tus.Lock, error) {
	lock, err := l.Locker.NewLock(id)
	return releaseUploadLock{lock}, err
}

type releaseUploadLock struct{ lock tus.Lock }

func (l releaseUploadLock) Lock(ctx context.Context, requestUnlock func()) error {
	err := l.lock.Lock(ctx, requestUnlock)
	if err == nil && ctx.Value(releaseUploadOnLockKey{}) != nil {
		requestUnlock()
	}
	return err
}

func (l releaseUploadLock) Unlock() error { return l.lock.Unlock() }

func TestLocalFirstCheckpointTransferAlerts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     int64
		code      string
		info      []byte
		interrupt error
		release   bool
	}{
		{name: "waiting for durable delivery", limit: 128 << 20},
		{name: "short upload resumes without an alert", limit: 128 << 20, interrupt: io.ErrUnexpectedEOF},
		{name: "upload body timeout resumes without an alert", limit: 128 << 20, interrupt: os.ErrDeadlineExceeded},
		{name: "upload lock release before authorization resumes without an alert", limit: 128 << 20, release: true},
		{name: "file store refused the upload", limit: 1, code: "file_store_capacity"},
		{name: "upload store unavailable", limit: 128 << 20, code: "file_upload_unavailable", info: []byte("{")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := fixture(t)
			root := t.TempDir()
			if err := q.ConfigureFileStore(root, tc.limit, false); err != nil {
				t.Fatal(err)
			}
			if tc.release {
				q.files.locks = releaseUploadLocker{q.files.locks}
			}
			j, spool := fileGenerationAssignment(t, q)
			save := writeFileGeneration(t, j, 1)
			if tc.info != nil {
				for _, ref := range save.Files {
					if err := os.WriteFile(filepath.Join(root, "uploads", ref.SHA256+".info"), tc.info, 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			retry, releaseRetry := context.WithCancel(t.Context())
			var posts atomic.Int32
			prefix, status, code := 16, http.StatusRequestTimeout, "file_upload_interrupted"
			if tc.release {
				prefix, status, code = 0, http.StatusServiceUnavailable, "status_unavailable"
			}
			var patches, interruptedStatus atomic.Int32
			var resumed, bodyRead, offsetChecked atomic.Bool
			api := (API{Queue: q, Token: "test"}).Handler()
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if tc.code == "file_store_capacity" && r.Method == http.MethodPost && r.URL.Path == "/api/files/uploads/" && posts.Add(1) == 2 {
					<-retry.Done()
				}
				if tc.release && r.Method == http.MethodHead && r.Header.Get("Tus-Resumable") != "" && interruptedStatus.Load() != 0 {
					offsetChecked.Store(true)
				}
				if (tc.interrupt != nil || tc.release) && r.Method == http.MethodPatch {
					switch patches.Add(1) {
					case 1:
						if tc.release {
							r = r.WithContext(context.WithValue(r.Context(), releaseUploadOnLockKey{}, true))
							r.Body = io.NopCloser(uploadBodyGate{Reader: r.Body, beforeRead: func() { bodyRead.Store(true) }})
						} else {
							r.Body = io.NopCloser(interruptedUploadBody{io.LimitReader(r.Body, int64(prefix)), tc.interrupt})
						}
						reply := httptest.NewRecorder()
						api.ServeHTTP(reply, r)
						if reply.Header().Get("X-Myce-Error-Code") == code || tc.release && strings.Contains(reply.Body.String(), `"code":"`+code+`"`) {
							interruptedStatus.Store(int32(reply.Code))
						}
						maps.Copy(rw.Header(), reply.Header())
						rw.WriteHeader(reply.Code)
						_, _ = rw.Write(reply.Body.Bytes())
						return
					case 2:
						resumed.Store(r.Header.Get("Upload-Offset") == strconv.Itoa(prefix) && (!tc.release || offsetChecked.Load()))
					}
				}
				api.ServeHTTP(rw, r)
			}))
			defer server.Close()
			defer releaseRetry()
			w := Worker{Client: Client{URL: server.URL, Token: "test"}, Machine: machine(j.Machine, "fake")}
			s := &workerStore{dir: spool, fileProgress: checkpointIO[int64]{timeout: -1}}
			observe := func() error { return w.observeRunningFileCheckpoint(t.Context(), s, j) }
			expectRefusal := func(err error, status int) {
				t.Helper()
				var api *HTTPError
				if !errors.As(err, &api) || api.Code != tc.code || api.Status != status {
					t.Fatalf("expected HTTP %d %s, got %v", status, tc.code, err)
				}
			}
			incident := func(want int, active bool) {
				t.Helper()
				m := w.Machine
				// A pending concurrent publication must leave a refusal visible.
				pending := fileTransferOutcome{State: fileTransferPending}
				m.FileTransfer = preferFileTransfer(pending, s.fileTransfer)
				if reversed := preferFileTransfer(s.fileTransfer, pending); m.FileTransfer != reversed {
					t.Fatalf("transfer outcome depends on attempt order: %+v vs %+v", m.FileTransfer, reversed)
				}
				// Even legacy refusal wording cannot override a typed pending outcome.
				m.FileTransferError = fileTransferRefusedReason
				check(t, q, m, &j)
				if err := q.Tick(); err != nil {
					t.Fatal(err)
				}
				q.mu.Lock()
				defer q.mu.Unlock()
				requireIncident(t, q, "staging_cache_refused", "cache/"+m.ID, want, active)
				if want > 0 {
					if events := alertsOf(q, "staging_cache_refused"); len(events) != 1 || events[0].Reason != "worker_transfer_refused" {
						t.Fatalf("expected worker_transfer_refused, got %+v", events)
					}
				}
			}
			switch err := observe(); tc.code {
			case "":
				incident(0, false)
				if !errors.Is(err, errCheckpointMirrorPending) {
					t.Fatalf("expected a pending checkpoint publication, got %v (PATCHes=%d, first status=%d, transfer=%+v)", err, patches.Load(), interruptedStatus.Load(), s.fileTransfer)
				}
				if (tc.interrupt != nil || tc.release) && (interruptedStatus.Load() != int32(status) || !resumed.Load()) {
					t.Fatalf("expected real upload handler to return %d %s and resume at offset %d, status=%d resumed=%t", status, code, prefix, interruptedStatus.Load(), resumed.Load())
				}
				if tc.release && (bodyRead.Load() || !offsetChecked.Load()) {
					t.Fatalf("expected release before body read and a fresh offset check, body read=%t offset checked=%t", bodyRead.Load(), offsetChecked.Load())
				}
			case "file_upload_unavailable":
				expectRefusal(err, http.StatusServiceUnavailable)
				incident(1, true)
			case "file_store_capacity":
				expectRefusal(err, http.StatusInsufficientStorage)
				incident(1, true)
				s.fileProgress.timeout = localObservationBudget
				if err := observe(); !errors.Is(err, errCheckpointIOPending) || !s.fileProgress.inFlight() {
					t.Fatalf("expected the retry to outlive observation, got %v", err)
				}
				incident(1, true)
				releaseRetry()
				s.fileProgress.waitPending()
				s.fileProgress.timeout = -1
				expectRefusal(observe(), http.StatusInsufficientStorage)
				incident(1, true)
				if posts.Load() != 2 {
					t.Fatalf("expected the same retry to complete, got %d upload requests", posts.Load())
				}
				if err := q.ConfigureFileStore(root, 128<<20, true); err != nil {
					t.Fatal(err)
				}
				if err := observe(); err != nil || s.fileGeneration != 1 {
					t.Fatalf("expected the checkpoint to publish after recovery, generation=%d, error=%v", s.fileGeneration, err)
				}
				incident(1, false)
			}
		})
	}
}

func TestDirectCheckpointCapacityRefusalAlert(t *testing.T) {
	q, _ := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1, false); err != nil {
		t.Fatal(err)
	}
	j, spool := fileGenerationAssignment(t, q)
	w := localWorker(t, q, j)
	w.CheckpointRoot = t.TempDir() // A local path without the queue's destination alias.
	w.MountRoots = func(context.Context) ([]string, error) { return nil, nil }
	if err := q.Started(Result{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session}); err != nil {
		t.Fatal(err)
	}
	writeFileGeneration(t, j, 1)
	s := &workerStore{dir: spool, fileProgress: checkpointIO[int64]{timeout: -1}}
	err := w.observeRunningFileCheckpoint(t.Context(), s, j)
	if !errors.Is(err, errDeliveryDestination) {
		t.Fatalf("expected the direct copy to reject the missing NAS alias, got %v", err)
	}
	want := fileTransferOutcome{State: fileTransferRefused, HTTPStatus: http.StatusInsufficientStorage, Code: "file_store_capacity"}
	if s.fileTransfer != want {
		t.Fatalf("direct checkpoint lost its capacity refusal: got %+v, want %+v", s.fileTransfer, want)
	}
	w.Machine.FileTransfer = s.fileTransfer
	w.Machine.FileTransferError = "waiting for publication"
	checkin := Checkin{Machine: w.Machine, Running: &Execution{ID: j.ID, Attempt: j.Attempt}}
	if _, err := w.fixtureCheckin(t.Context(), checkin); err != nil {
		t.Fatal(err)
	}
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	requireIncident(t, q, "staging_cache_refused", "cache/"+j.Machine, 1, true)
	if got := q.s.Machines[j.Machine].FileTransfer; got != want {
		t.Fatalf("queue received %+v, want %+v", got, want)
	}
}

func TestDevTerminalOutputCapacityRefusalAlert(t *testing.T) {
	root := t.TempDir()
	var preflightStatus, acceptedCheckins atomic.Int32
	var lostRefusalCheckin atomic.Bool
	want := fileTransferOutcome{State: fileTransferRefused, HTTPStatus: http.StatusInsufficientStorage, Code: "file_store_capacity"}
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
		Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "files"), FileStoreLimit: 1,
		Workers: 1, GPU: "fake", MemoryGB: 8, Token: "output-refusal-fixture", Interval: 30 * time.Millisecond,
		configureWorker: func(w *Worker) {
			w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/api/workers/checkin" && readFileTransferOutcome(r.Header.Get(fileTransferOutcomeHeader)) == want &&
					lostRefusalCheckin.CompareAndSwap(false, true) {
					return nil, io.ErrUnexpectedEOF
				}
				response, err := http.DefaultTransport.RoundTrip(r)
				if err == nil {
					switch r.URL.Path {
					case "/api/files/preflight":
						preflightStatus.Store(int32(response.StatusCode))
					case "/api/workers/checkin":
						if response.StatusCode == http.StatusOK {
							acceptedCheckins.Add(1)
						}
					}
				}
				return response, err
			})}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	if err := d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(root, "input.txt")
	if err := os.WriteFile(input, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	client := d.Client()
	ref, err := client.UploadLocalFile(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	s := spec("experiment")
	s.Resumable = false
	s.Files = FileManifest{"input.txt": ref}
	s.Outputs = map[string]string{"out/": "results"}
	s.Run.Command = []string{"sh", "-c", "mkdir -p out && printf hello >out/result.txt"}
	var submitted Job
	if err = client.Call(ctx, http.MethodPost, "/api/jobs", s, &submitted); err != nil {
		t.Fatal(err)
	}
	completed, err := client.Wait(ctx, submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != "failed" || completed.ExecutionCause == nil || completed.ExecutionCause.Finalization == nil ||
		completed.ExecutionCause.Finalization.Error != "limit_exceeded" || preflightStatus.Load() != http.StatusInsufficientStorage {
		t.Fatalf("expected terminal output capacity refusal, state=%s cause=%+v preflight=%d",
			completed.State, completed.ExecutionCause, preflightStatus.Load())
	}
	afterCompletion := acceptedCheckins.Load()
	await(t, func() bool { return acceptedCheckins.Load() >= afterCompletion+3 })
	if err := d.Queue.Tick(); err != nil {
		t.Fatal(err)
	}
	d.Queue.mu.Lock()
	defer d.Queue.mu.Unlock()
	if events := alertsOf(d.Queue, "staging_cache_refused"); firings(d.Queue, "staging_cache_refused") != 1 || len(events) != 1 || events[0].Reason != "worker_transfer_refused" {
		t.Fatalf("expected one transfer refusal alert after the actor retired, got %+v", events)
	}
	if !lostRefusalCheckin.Load() {
		t.Fatal("expected a check-in with the typed terminal refusal")
	}
}

func TestFilePublicationOutcomes(t *testing.T) {
	missing := &uploadPendingError{&HTTPError{Status: http.StatusNotFound}}
	for _, tc := range []struct {
		name  string
		err   error
		state fileTransferState
	}{
		{name: "upload reconciliation", err: missing, state: fileTransferPending},
		{name: "canceled reconciliation", err: &clientRetryStopped{last: missing, stop: context.Canceled}, state: fileTransferPending},
		{name: "expired reconciliation", err: &clientRetryStopped{last: missing, stop: context.DeadlineExceeded}, state: fileTransferPending},
		{name: "upload lock contention", err: &HTTPError{Status: http.StatusLocked, Code: "file_upload_locked"}, state: fileTransferPending},
		{name: "upload interrupted", err: &HTTPError{Status: http.StatusRequestTimeout, Code: "file_upload_interrupted"}, state: fileTransferPending},
		{name: "upload offset mismatch", err: &HTTPError{Status: http.StatusConflict, Code: "file_upload_offset_mismatch"}, state: fileTransferPending},
		{name: "upload state conflict", err: &HTTPError{Status: http.StatusConflict, Code: "file_upload_conflict"}, state: fileTransferRefused},
		{name: "stale attempt", err: &HTTPError{Status: http.StatusConflict, Code: "request_stale"}, state: fileTransferPending},
		{name: "queue authentication rejected", err: &HTTPError{Status: http.StatusUnauthorized, Code: "authentication_required"}, state: fileTransferRefused},
		{name: "invalid status query", err: &HTTPError{Status: http.StatusBadRequest, Code: "status_unavailable"}, state: fileTransferFailed},
		{name: "untyped conflict", err: &HTTPError{Status: http.StatusConflict}, state: fileTransferFailed},
		{name: "untyped insufficient storage", err: &HTTPError{Status: http.StatusInsufficientStorage}, state: fileTransferFailed},
		{name: "local write failed", err: &os.PathError{Op: "write", Err: os.ErrPermission}, state: fileTransferFailed},
		{name: "local copy reservation refused", err: &stagingCapacityError{capacity: "disk_free_floor"}, state: fileTransferRefused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := filePublicationOutcome(tc.err); got.State != tc.state {
				t.Fatalf("outcome=%+v, want state %d for %v", got, tc.state, tc.err)
			}
			if tc.state == fileTransferFailed && retryTransient(tc.err) {
				t.Fatalf("unexpected retry for %v", tc.err)
			}
		})
	}
}

func TestUploadHeadResponseClassification(t *testing.T) {
	for _, tc := range []struct {
		err   error
		code  string
		state fileTransferState
		retry bool
	}{
		{context.Canceled, "status_unavailable", fileTransferPending, true},
		{&HTTPError{Status: http.StatusServiceUnavailable, Code: "request_capacity_unavailable"}, "request_capacity_unavailable", fileTransferPending, true},
		{queueStopping(), "queue_stopping", fileTransferPending, true},
		{sharedFileStoreUnready(), "shared_file_store_unready", fileTransferPending, true},
		{sharedQueueControlRetry(), "shared_queue_control_retry", fileTransferPending, true},
		{ErrStale, "request_stale", fileTransferPending, false},
		{queueAuthenticationRequired(), "authentication_required", fileTransferRefused, false},
	} {
		t.Run(tc.code, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if requests.Add(1) == 3 {
					w.WriteHeader(http.StatusOK)
					return
				}
				respondError(w, tc.err)
			}))
			defer server.Close()
			client := Client{URL: server.URL, Pause: func(ctx context.Context, _ time.Duration) error { return ctx.Err() }}
			request := func(c Client) *http.Response {
				t.Helper()
				response, err := c.fileRequest(t.Context(), http.MethodHead, "/api/files/uploads/session", nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { response.Body.Close() })
				return response
			}
			response := request(client.WithoutRetries())
			err := fileTransferError(response, "fixture upload HEAD", time.Time{})
			var api *HTTPError
			if !errors.As(err, &api) || api.Code != tc.code || retryTransient(err) != tc.retry || filePublicationOutcome(err).State != tc.state {
				t.Fatalf("HEAD reply = %v, outcome=%+v, retry=%t", err, filePublicationOutcome(err), retryTransient(err))
			}
			if got := request(client); (got.StatusCode == http.StatusOK) != tc.retry {
				t.Fatalf("paced HEAD got HTTP %d after %d requests, want retry=%t", got.StatusCode, requests.Load()-1, tc.retry)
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
