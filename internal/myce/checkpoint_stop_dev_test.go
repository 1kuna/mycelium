package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestDevStoppedCheckpointPublicationReleasesAdmission(t *testing.T) {
	t.Run("published-within-grace", func(t *testing.T) { testDevStoppedCheckpointPublication(t, 0, false) })
	t.Run("expires-without-save", func(t *testing.T) { testDevStoppedCheckpointPublication(t, 0, true) })
	t.Run("expires-with-accepted-save", func(t *testing.T) { testDevStoppedCheckpointPublication(t, 1, true) })
}

func testDevStoppedCheckpointPublication(t *testing.T, accepted int64, expires bool) {
	root := t.TempDir()
	clock := &fakeClock{now: time.Now()}
	blocked, resume := make(chan struct{}), make(chan struct{})
	startUpload := sync.OnceFunc(func() { close(blocked) })
	resumeUpload := sync.OnceFunc(func() { close(resume) })
	var checkins atomic.Int32
	var lastCheckin atomic.Int64
	var blockUpload atomic.Bool
	var refusedPublication atomic.Bool
	finalGeneration := make(chan checkpointPublication, 1)
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
		Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "file-store"),
		Token: "dev-fixture", GPU: "fake", MemoryGB: 8, Workers: 1, Interval: 50 * time.Millisecond,
		configureWorker: func(w *Worker) {
			w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
				if expires && blockUpload.Load() && r.URL.Path == "/api/files/checkpoint/status" && r.GetBody != nil {
					body, err := r.GetBody()
					if err != nil {
						return nil, err
					}
					var p checkpointPublication
					err = json.NewDecoder(body).Decode(&p)
					_ = body.Close()
					if err != nil {
						return nil, err
					}
					if p.Checkpoint.Generation == accepted+1 {
						select {
						case finalGeneration <- p:
						default:
						}
					}
				}
				finalUpload := blockUpload.Load() && r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/files/uploads/")
				if finalUpload {
					startUpload()
					select {
					case <-resume:
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
				}
				var checkinAt time.Time
				if r.URL.Path == "/api/workers/checkin" {
					select {
					case <-blocked:
						checkinAt = clock.Now()
					default:
					}
				}
				resp, err := http.DefaultTransport.RoundTrip(r)
				if finalUpload && err == nil && resp.StatusCode == http.StatusConflict {
					refusedPublication.Store(true)
				}
				if !checkinAt.IsZero() && err == nil && resp.StatusCode == http.StatusOK {
					lastCheckin.Store(checkinAt.UnixNano())
					checkins.Add(1)
				}
				return resp, err
			})}
		},
	}, func(q *Queue) {
		dev := q.clock.(*devClock)
		dev.mu.Lock()
		dev.base = clock
		dev.mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		resumeUpload()
		_ = os.WriteFile(filepath.Join(root, "exit"), nil, 0600)
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err = d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	pythonPath, err := filepath.Abs("../../clients/python/src")
	if err != nil {
		t.Fatal(err)
	}
	s := spec("experiment")
	s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	s.Run.Env = map[string]string{"PYTHONPATH": pythonPath, "PYTHONDONTWRITEBYTECODE": "1"}
	resumeGeneration := accepted + 1
	if expires {
		resumeGeneration = accepted
	}
	s.Run.Command = []string{"python3", "-c", `
import os, sys, time
from pathlib import Path
from mycelium import Checkpoint, StopSignal

checkpoint = Checkpoint()
root = Path(sys.argv[1])
accepted = int(sys.argv[2])
if int(os.environ["MYCE_ATTEMPT"]) > 1:
    assert checkpoint.load(0) == int(sys.argv[3])
else:
    with StopSignal() as stop:
        if accepted:
            checkpoint.save(accepted)
        (root / "ready").touch()
        while not stop.requested:
            time.sleep(.01)
        checkpoint.save(accepted + 1)
        (root / "saved").touch()
        while not (root / "exit").exists():
            time.sleep(.01)
`, root, strconv.FormatInt(accepted, 10), strconv.FormatInt(resumeGeneration, 10)}
	first := submit(t, d.Queue, s)
	await(t, func() bool { _, err := os.Stat(filepath.Join(root, "ready")); return err == nil })
	if accepted > 0 {
		await(t, func() bool { return job(t, d.Queue, first.ID).Progress == accepted })
	}
	run := job(t, d.Queue, first.ID)
	blockUpload.Store(true)
	demand := submit(t, d.Queue, spec("production"))
	await(t, func() bool { _, err := os.Stat(filepath.Join(root, "saved")); return err == nil })
	if next := job(t, d.Queue, demand.ID); next.Attempt != 0 {
		t.Fatalf("waiting job was admitted while the payload still owned the host: %+v", next)
	}
	if err = os.WriteFile(filepath.Join(root, "exit"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatalf("final checkpoint did not reach the upload barrier: %v", ctx.Err())
	}
	clock.Advance(time.Second)
	await(t, func() bool { return checkins.Load() >= 2 })
	t.Run("admission", func(t *testing.T) {
		next := job(t, d.Queue, demand.ID)
		if next.Attempt == 0 || next.Machine != run.Machine {
			t.Fatalf("waiting job received %d attempts while final upload was stalled: state=%s reason=%q", next.Attempt, next.State, next.Reason)
		}
		if finished, err := d.Client().Wait(ctx, demand.ID); err != nil || finished.State != "succeeded" {
			t.Fatalf("waiting job did not run during publication: %+v, %v", finished, err)
		}
	})
	t.Run("custody", func(t *testing.T) {
		pending := job(t, d.Queue, run.ID)
		if pending.State != "stopping" || !pending.ReleaseConfirmed || pending.Attempt != run.Attempt || pending.Progress != accepted {
			t.Fatalf("want released execution with pending file custody: state=%s released=%t attempt=%d progress=%d", pending.State, pending.ReleaseConfirmed, pending.Attempt, pending.Progress)
		}
	})
	if expires {
		// Keep the host checking in while preventing an offer from masking the
		// stale fence with an advanced attempt number.
		if _, err := d.Queue.ChangeHostMaintenance("dev-host", HostMaintenanceRequest{Action: "drain"}); err != nil {
			t.Fatal(err)
		}
		pending := job(t, d.Queue, run.ID)
		copy := currentAttemptCopy(pending)
		if copy == nil || copy.ReleasedAt == nil {
			t.Fatal("stopped attempt did not record release time")
		}
		for clock.Now().Before(copy.ReleasedAt.Add(StopGrace)) {
			clock.Advance(time.Second)
			step := clock.Now().UnixNano()
			await(t, func() bool { return lastCheckin.Load() >= step })
		}
		settled := job(t, d.Queue, run.ID)
		if settled.State != "queued" || settled.Attempt != run.Attempt || settled.Progress != accepted || settled.Losses != 0 || settled.InfrastructureRetries != 0 {
			t.Fatalf("stalled upload did not requeue from the accepted save: state=%s attempt=%d progress=%d losses=%d retries=%d", settled.State, settled.Attempt, settled.Progress, settled.Losses, settled.InfrastructureRetries)
		}
		select {
		case late := <-finalGeneration:
			if late.Attempt != run.Attempt || late.Checkpoint.Generation != accepted+1 {
				t.Fatalf("the wrong generation reached the barrier: %+v", late)
			}
			if err := d.Queue.publishCheckpoint(ctx, late); !errors.Is(err, ErrStale) {
				t.Fatalf("queue accepted the expired checkpoint: %v", err)
			}
			if _, err := d.Queue.directCheckpoint(ctx, checkpointDirectRequest{checkpointPublication: late, Commit: true}); !errors.Is(err, ErrStale) {
				t.Fatalf("direct NAS publication crossed the expired fence: %v", err)
			}
			if err := d.Queue.CompleteContext(ctx, result(run, true)); !errors.Is(err, ErrStale) {
				t.Fatalf("late completion crossed the expired fence: %v", err)
			}
		default:
			t.Fatal("final generation was not observed")
		}
		resumeUpload()
		await(t, refusedPublication.Load)
		if stalled := job(t, d.Queue, run.ID); stalled.Attempt != run.Attempt || stalled.Progress != accepted {
			t.Fatalf("late file transfer changed the queued attempt: attempt=%d progress=%d", stalled.Attempt, stalled.Progress)
		}
		if _, err := d.Queue.ChangeHostMaintenance("dev-host", HostMaintenanceRequest{Action: "resume"}); err != nil {
			t.Fatal(err)
		}
	}
	resumeUpload()
	finished, err := d.Client().Wait(ctx, run.ID)
	if err != nil || finished.State != "succeeded" || finished.Attempt != run.Attempt+1 || finished.InfrastructureRetries != 0 || finished.Losses != 0 {
		t.Fatalf("final checkpoint did not resume cleanly: %+v, %v", finished, err)
	}
	final := bestFileCheckpoint(finished)
	if !slices.ContainsFunc(finished.Copies, func(c Copy) bool { return c.Attempt == run.Attempt && c.ReleaseConfirmed }) {
		t.Fatal("old attempt's release was lost")
	}
	if resumeGeneration == 0 {
		if final != nil {
			t.Fatalf("unaccepted generation remained after expiry: %d", final.Generation)
		}
		return
	}
	if final == nil || final.Generation != resumeGeneration {
		t.Fatal("accepted checkpoint was lost")
	}
	late := checkpointPublication{Result: result(run, false), Checkpoint: *final}
	if err = d.Queue.publishCheckpoint(ctx, late); !errors.Is(err, ErrStale) {
		t.Fatalf("superseded generation was accepted: %v", err)
	}
}

func TestDevLocalFilesStopExitsBeforeUploadAndResumesOnPeer(t *testing.T) {
	root := t.TempDir()
	nas := filepath.Join(root, "checkpoints")
	var clock Clock
	var publicationObserved, uploadedWhileAlive atomic.Bool
	var secondChunkCalls atomic.Int32
	stallChunk := make(chan struct{})
	resumeChunk := make(chan struct{})
	unblockStall := sync.OnceFunc(func() { close(stallChunk) })
	unblockResume := sync.OnceFunc(func() { close(resumeChunk) })
	// Release intercepted requests before dev shutdown waits for publication.
	defer unblockStall()
	defer unblockResume()
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
		Checkpoints: nas, FileStore: filepath.Join(root, "file-store"), NASCheckpoints: true,
		Token: "dev-fixture", GPU: "fake", MemoryGB: 8, Workers: 2, Interval: 50 * time.Millisecond,
		EnvironmentCacheLimit: 1 << 30,
		configureWorker: func(w *Worker) {
			w.Clock = clock
			w.AcceleratorStopGrace = time.Second
			w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/api/files/checkpoint/status" {
					publicationObserved.Store(true)
					data, err := os.ReadFile(filepath.Join(root, "ready"))
					pid, parseErr := strconv.Atoi(string(data))
					if err == nil && parseErr == nil && syscall.Kill(pid, 0) == nil {
						uploadedWhileAlive.Store(true)
					}
				}
				if r.Method == http.MethodPatch && r.Header.Get("Upload-Offset") == strconv.Itoa(fileUploadChunkSize) {
					switch secondChunkCalls.Add(1) {
					case 1:
						select {
						case <-stallChunk:
							return nil, errFileTransferStalled
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
					case 2:
						select {
						case <-resumeChunk:
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
					}
				}
				return http.DefaultTransport.RoundTrip(r)
			})}
		},
	}, func(q *Queue) {
		clock = q.clock
		// Fast-forward the mirror retry timer without simulating worker
		// loss. The fault under test is the NAS link, not queue contact.
		q.lossTimeouts = [3]time.Duration{StopGrace, StopGrace, StopGrace}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	permitSave := filepath.Join(root, "permit-save")
	permitExit := filepath.Join(root, "permit-exit")
	t.Cleanup(func() {
		_ = os.WriteFile(permitSave, nil, 0600)
		_ = os.WriteFile(permitExit, nil, 0600)
		if _, err := os.Stat(nas + "-offline"); err == nil {
			_ = os.Rename(nas+"-offline", nas)
		}
	})

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	if err = d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	client := d.Client()
	call := func(method, path string, in, out any) {
		t.Helper()
		if err := client.Call(ctx, method, path, in, out); err != nil {
			t.Fatal(err)
		}
	}
	writeGate := func(path string) {
		t.Helper()
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	exists := func(name string) bool {
		_, err := os.Stat(filepath.Join(root, name))
		return err == nil
	}
	pythonPath, err := filepath.Abs("../../clients/python/src")
	if err != nil {
		t.Fatal(err)
	}
	s := spec("experiment")
	s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	s.Needs.MemoryGB = 1
	s.Run.Env = map[string]string{"PYTHONPATH": pythonPath, "PYTHONDONTWRITEBYTECODE": "1"}
	s.Run.Command = []string{"python3", "-c", `
import os
import sys
import time
from pathlib import Path
from mycelium import Checkpoint, StopSignal

root = Path(sys.argv[1])
checkpoint = Checkpoint()
assert "MYCE_TOKEN" not in os.environ
saved = checkpoint.load_files()
if int(os.environ["MYCE_ATTEMPT"]) > 1:
    assert saved is not None
if saved is not None:
    assert (saved / "state.bin").read_bytes() == b"final-save" * 1000000
    (root / "resumed").touch()
else:
    with StopSignal() as stop:
        (root / "ready").write_text(str(os.getpid()))
        while not stop.requested:
            time.sleep(.01)
        (root / "stopping").touch()
        while not (root / "permit-save").exists():
            time.sleep(.01)
        with checkpoint.save_files(expected_bytes=10 << 20) as folder:
            (folder / "state.bin").write_bytes(b"final-save" * 1000000)
        while not (root / "permit-exit").exists():
            time.sleep(.01)
`, root}
	var submitted Job
	call("POST", "/api/jobs", s, &submitted)
	read := func() *Job {
		t.Helper()
		current, err := client.GetJob(ctx, submitted.ID)
		if err != nil {
			t.Fatal(err)
		}
		if current.State == "failed" {
			t.Fatalf("checkpoint journey failed: %s", current.Reason)
		}
		return current
	}
	await(t, func() bool { return exists("ready") && read().StartedAt != nil })
	first := read()
	call("POST", "/api/workers/"+first.Machine+"/leave", map[string]bool{"now": false}, nil)
	await(t, func() bool { return exists("stopping") })
	call("POST", "/api/dev/clock/advance", map[string]float64{"seconds": 2}, nil)
	if err = os.Rename(nas, nas+"-offline"); err != nil {
		t.Fatal(err)
	}

	writeGate(permitSave)
	await(t, func() bool {
		j := read()
		return j.State == "stopping" && j.LocalCheckpointGeneration == 1
	})
	if j := read(); len(j.CheckpointMirrors) != 0 || j.Progress > 0 || j.ReleaseConfirmed || j.Attempt != first.Attempt {
		t.Fatalf("publication or replacement before exit: %+v", j)
	}
	writeGate(permitExit)

	publication := func(lastError string) *ResultUploadProgress {
		var status CompactStatus
		call("GET", "/api/status", nil, &status)
		for _, host := range status.Hyphas {
			for _, p := range host.ResultPublications {
				if p.ID != first.ID || p.Attempt != first.Attempt || p.LastError != lastError || p.Upload == nil {
					continue
				}
				if p.PublishedBytes == 0 && p.Upload.AcceptedBytes == 0 {
					// The first chunk has not landed yet under load; keep waiting.
					// Lost bytes still fail: acceptance never returns.
					return nil
				}
				if p.PublishedBytes != 0 || p.Upload.AcceptedBytes != fileUploadChunkSize {
					t.Fatalf("partial bytes were lost or mistaken for a verified blob: %+v (%+v)", p, p.Upload)
				}
				want := "accepted_bytes=" + strconv.Itoa(fileUploadChunkSize)
				if !strings.Contains(strings.Join(status.Lines(false), "\n"), want) {
					t.Fatalf("status text omitted %s", want)
				}
				return p.Upload
			}
		}
		return nil
	}
	var moving *ResultUploadProgress
	await(t, func() bool {
		moving = publication("")
		return moving != nil && moving.BlobETASeconds > 0
	})
	unblockStall()
	await(t, func() bool {
		stalled := publication(uploadStalled)
		return stalled != nil && stalled.BlobETASeconds == 0 && stalled.IdleSeconds > moving.IdleSeconds
	})
	unblockResume()

	await(t, func() bool {
		j := read()
		mirror := j.CheckpointMirrors[checkpointMirrorKey(first.Attempt, 1)]
		// Advance the retry clock after the failed publish records its deadline.
		return j.State == "stopping" && mirror != nil && mirror.Delivery.State == "failed" &&
			!mirror.Delivery.NextAttemptAt.IsZero()
	})
	if j := read(); j.Attempt != first.Attempt || j.Progress > 0 || j.InfrastructureRetries != 0 || exists("resumed") {
		t.Fatalf("stall changed attempt or advanced durable progress: %+v", j)
	}
	if err = os.Rename(nas+"-offline", nas); err != nil {
		t.Fatal(err)
	}
	call("POST", "/api/dev/clock/advance", map[string]float64{"seconds": deliveryRetryDelay.Seconds()}, nil)

	completed, err := client.Wait(ctx, submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != "succeeded" || completed.Attempt != first.Attempt+1 || completed.Machine == first.Machine ||
		completed.Progress != 1 || completed.Losses != 0 || completed.InfrastructureRetries != 0 || !exists("resumed") {
		t.Fatalf("peer did not consume the final checkpoint: %+v", completed)
	}
	if !publicationObserved.Load() || uploadedWhileAlive.Load() {
		t.Fatal("did not observe final checkpoint publication strictly after writer exit")
	}
	// The old writer must still be rejected, even if it retries bytes that
	// successfully landed after the graceful exit.
	final := bestFileCheckpoint(completed)
	if final == nil {
		t.Fatal("accepted checkpoint missing")
	}
	late := checkpointPublication{Result: Result{Execution: Execution{ID: first.ID, Attempt: first.Attempt}, Machine: first.Machine, Session: first.Session}, Checkpoint: *final}
	if err = d.Queue.publishCheckpoint(ctx, late); !errors.Is(err, ErrStale) {
		t.Fatal("replaced generation replay was accepted", err)
	}
}
