package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/jobfiles"
)

func TestReleasedAttemptCanCommitDeferredNASMigration(t *testing.T) {
	q, clock := fixture(t)
	m := machine("writer", "fake")
	m.Capabilities = append(m.Capabilities, checkpointMigrationCapability, localFilesProtocol, saveAndExitCapability)
	run := startedProduction(t, q, m, spec("experiment"))
	ctx := t.Context()
	workerJob := *run
	workerJob.Checkpoint = t.TempDir()
	workerJob.LegacyCheckpointLayout, workerJob.CheckpointMigration = implicitCheckpointLayout, true
	legacy, local := checkpointAppDirectory(workerJob), attemptCheckpoint(workerJob)
	if err := os.MkdirAll(legacy, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacy, "save.json"), []byte(`{"myce_checkpoint":{"generation":3},"value":1}`), 0600); err != nil {
		t.Fatal(err)
	}
	stage, save, err := captureLegacyCheckpoint(ctx, legacy, local, implicitCheckpointLayout)
	if err != nil {
		t.Fatal(err)
	}
	if err := jobfiles.InstallLegacy(ctx, local, stage, implicitCheckpointLayout, jobFileGeneration(save), 3); err != nil {
		t.Fatal(err)
	}
	generation, err := readFileGeneration(local)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.update(func() error {
		j := q.touchJob(run.ID)
		noteCheckpointTarget(j, &m, j.Attempt, save.Generation)
		j.CheckpointMigration = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	w := localWorker(t, q, workerJob) // The queue has a NAS root, but this worker has no mount.
	_, err = w.publishCompatibleCheckpoint(ctx, workerJob)
	if !errors.Is(err, errDeliveryDestination) {
		t.Fatalf("publication without worker NAS mount: %v", err)
	}
	// A detached launch carries only a generic Result after the error is
	// folded into its runtime cause. Read the typed evidence from its snapshot.
	dir, id := t.TempDir(), ID()
	custodian := &workerStore{state: workerState{Job: &workerJob, Session: run.Session}}
	custodian.state.Result = custodianStartFailure(custodian, workerJob, err, func() {})
	snapshot := custodianSnapshot{Protocol: custodianProtocol, ID: id, Finished: true, State: custodian.state}
	if err := saveWorkerJSON(dir, custodianName(id, "snapshot"), snapshot); err != nil {
		t.Fatal(err)
	}
	reader := &attemptCustodian{dir: dir, id: id}
	if err := reader.read(workerJob); err != nil {
		t.Fatal(err)
	}
	supervisor := &workerStore{}
	reader.updateStore(supervisor)
	report := AttemptReport{Execution: Execution{ID: run.ID, Attempt: run.Attempt}, Session: run.Session,
		Started: true, fileTransfer: supervisor.state.FileTransfer}
	if _, err := w.checkin(ctx, Checkin{Machine: w.Machine, Attempts: []AttemptReport{report}}); err != nil {
		t.Fatal(err)
	}
	status, err := w.Client.GetJob(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	failure, verified := status.CheckpointConversionFailure, status.LastVerifiedCheckpoint
	if failure == nil || failure.Phase != "publish" || failure.Reason != "storage_unreachable" ||
		failure.AttemptedGeneration == nil || *failure.AttemptedGeneration != 3 {
		t.Errorf("deferred migration failure = %+v", failure)
	}
	if verified == nil || verified.Generation != 3 || verified.At != nil {
		t.Errorf("last verified NAS generation = %+v", verified)
	}
	request := checkpointDirectRequest{checkpointPublication: checkpointPublication{
		Result: result(run, false), Checkpoint: generation, Migration: true,
	}}
	plan, err := q.directCheckpoint(ctx, request)
	if err != nil || plan.State != jobfiles.GenerationUpload {
		t.Fatalf("deferred migration plan: %+v, %v", plan, err)
	}
	dest := filepath.Join(q.root, directCheckpointPath(plan.Prefix, request.Execution))
	for name := range generation.Files {
		data, err := os.ReadFile(filepath.Join(local, name))
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dest, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	if err := q.update(func() error {
		j := q.touchJob(run.ID)
		j.CheckpointConversionFailure = nil // Complete can arrive before the next report.
		if !q.moveAttempt(j, moveOrder{cause: maintenanceStopCause, why: "fixture stop during NAS migration"}) {
			return errors.New("could not stop the migrating attempt")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	release := result(run, false)
	release.ReleaseOnly, release.PublicationPending, release.Interrupted = true, true, true
	release.fileTransfer = supervisor.state.FileTransfer
	if err := w.Client.Call(ctx, "POST", "/api/workers/complete", release, nil); err != nil {
		t.Fatal(err)
	}
	if failure := job(t, q, run.ID).CheckpointConversionFailure; failure == nil || failure.Phase != "publish" {
		t.Fatalf("release lost conversion failure: %+v", failure)
	}
	for elapsed := time.Second; elapsed <= StopGrace+time.Second; elapsed += time.Second {
		clock.Advance(time.Second)
		machineCheck(t, q, m)
	}
	request.Commit = true
	if plan, err := q.directCheckpoint(ctx, request); err != nil || plan.State != jobfiles.GenerationAccepted {
		t.Fatalf("deferred migration commit: %+v, %v", plan, err)
	}
	machineCheck(t, q, m)
	pending := job(t, q, run.ID)
	if pending.State != "stopping" || !pending.ReleaseConfirmed || pending.Attempt != run.Attempt ||
		pending.CheckpointMigration || !pending.Spec.localFiles() || pending.ResumeFiles == nil || pending.ResumeFiles.Generation != 3 {
		t.Fatalf("migration changed stopped-attempt custody: state=%s released=%t attempt=%d migrating=%t resume=%v",
			pending.State, pending.ReleaseConfirmed, pending.Attempt, pending.CheckpointMigration, pending.ResumeFiles)
	}
	verified = pending.LastVerifiedCheckpoint
	if pending.CheckpointConversionFailure != nil || verified == nil || verified.Generation != 3 || verified.At == nil || !verified.At.Equal(clock.Now()) {
		t.Fatalf("after acceptance: failure = %+v, last verified = %+v", pending.CheckpointConversionFailure, verified)
	}
}

func TestCheckpointMigrationAndNewSavesExceedStoreHeadroom(t *testing.T) {
	root := t.TempDir()
	nas := filepath.Join(root, "checkpoints")
	committing := make(chan checkpointDirectRequest, 1)
	resumeCommit := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resumeCommit) })
	var intercepted atomic.Bool
	dev, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
		Checkpoints: nas, FileStore: filepath.Join(root, "files"),
		NASCheckpoints: true, Workers: 2, GPU: "cpu", Token: "direct-checkpoint-fixture", Interval: 30 * time.Millisecond,
		configureWorker: func(w *Worker) {
			w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == checkpointDirectEndpoint && !intercepted.Load() {
					body, err := r.GetBody()
					if err != nil {
						return nil, err
					}
					var request checkpointDirectRequest
					err = errors.Join(json.NewDecoder(body).Decode(&request), body.Close())
					if err != nil {
						return nil, err
					}
					if request.Commit && request.Migration && intercepted.CompareAndSwap(false, true) {
						committing <- request
						select {
						case <-resumeCommit:
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
					}
				}
				return http.DefaultTransport.RoundTrip(r)
			})}
		},
	}, func(q *Queue) { // The store's volume has 1 MiB above its disk floor.
		q.files.diskProbe = func(string) (DiskReading, error) {
			return DiskReading{Volume: "store-fixture", TotalBytes: 1 << 40, FreeBytes: cacheFreeFloor(1<<40) + 1<<20}, nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		unblock()
		if err := dev.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	if err := dev.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	client := dev.client
	spec := Spec{Name: "large-legacy-checkpoint", Project: "scenarios", Resumable: true,
		Run: RunSpec{Env: map[string]string{"TEST_GATES": root}, Command: []string{"python3", "-c", `
import json, os, signal, sys, time
from pathlib import Path

checkpoint = Path(os.environ["MYCE_CHECKPOINT_DIR"])
gates = Path(os.environ["TEST_GATES"])
attempt = os.environ["MYCE_ATTEMPT"]
marker = checkpoint / "save.json"
payload = checkpoint / "payload.bin"
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

def save(n, value):
    tmp = payload.with_suffix(".tmp")
    with tmp.open("wb") as stream:
        stream.write(value * (2 << 20))
        stream.flush()
        os.fsync(stream.fileno())
    tmp.replace(payload)
    tmp = marker.with_suffix(".tmp")
    with tmp.open("w") as stream:
        json.dump({"myce_checkpoint": {"generation": n}}, stream)
        stream.flush()
        os.fsync(stream.fileno())
    tmp.replace(marker)

if not marker.exists():
    save(3, b"a")
    (gates / "legacy-ready").touch()
else:
    restored = json.loads(marker.read_text())["myce_checkpoint"]["generation"]
    assert restored in (3, 4)
    assert payload.read_bytes() == (b"a" if restored == 3 else b"b") * (2 << 20)
    (gates / f"restored-{attempt}-{restored}").touch()
    if restored == 4:
        sys.exit(0)
    while not (gates / f"save-{attempt}").exists():
        time.sleep(.01)
    save(4, b"b")
while True:
    time.sleep(.01)
`}}}
	var receipt Job
	call := func(method, path string, in, out any) {
		t.Helper()
		if err := client.Call(ctx, method, path, in, out); err != nil {
			t.Fatal(err)
		}
	}
	q := dev.Queue
	retained, err := submitRetained(q, spec)
	if err != nil {
		t.Fatal(err)
	}
	receipt = *retained
	current := func() Job { return storedTestJob(t, q, receipt.ID) }
	waitJob := func(matched func(Job) bool) Job {
		t.Helper()
		var j Job
		await(t, func() bool {
			j = current()
			if terminal(j.State) {
				t.Fatalf("attempt %d settled early: %s (%s)", j.Attempt, j.State, j.Reason)
			}
			return matched(j)
		})
		return j
	}
	exists := func(name string) bool {
		_, err := os.Stat(filepath.Join(root, name))
		return err == nil
	}
	lose := func(old Job, cause string) {
		t.Helper()
		if err := q.update(func() error {
			j := q.touchJob(old.ID)
			if j.Attempt != old.Attempt || j.Session != old.Session || j.State != "running" {
				return ErrStale
			}
			q.settleGone(j, cause, "machine quiet for checkpoint regression fixture")
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	legacy := waitJob(func(j Job) bool { return j.StartedAt != nil && exists("legacy-ready") })
	path := "/api/jobs/" + legacy.ID
	call(http.MethodPost, path+"/pause", yieldRequest(&legacy), nil)
	paused := waitJob(func(j Job) bool { return j.State == "paused" })
	if paused.CheckpointTarget == nil || paused.CheckpointTarget.Generation != 3 || paused.Spec.localFiles() {
		t.Fatal("legacy NAS generation 3 was not retained")
	}
	call(http.MethodPost, path+"/resume", ResumeJobRequest{IfRevision: paused.PauseRevision}, nil)

	var inFlight checkpointDirectRequest
	select {
	case inFlight = <-committing:
	case <-ctx.Done():
		j := current()
		t.Fatalf("migration never reached NAS commit: attempt %d %s (%s)", j.Attempt, j.State, j.Reason)
	}
	first := waitJob(func(j Job) bool {
		return j.Attempt == inFlight.Attempt && j.StartedAt != nil && exists(fmt.Sprintf("restored-%d-3", j.Attempt))
	})
	if first.Spec.localFiles() || bestFileCheckpoint(&first) != nil || first.CheckpointTarget.Generation != 3 {
		t.Fatal("staged NAS bytes advanced the resume point before acceptance")
	}
	var plan checkpointDirectPlan
	call(http.MethodPost, checkpointDirectEndpoint, checkpointDirectRequest{checkpointPublication: inFlight.checkpointPublication}, &plan)
	for name, ref := range inFlight.Checkpoint.Files {
		if !strings.HasSuffix(name, "/payload.bin") {
			continue
		}
		path := filepath.Join(nas, directCheckpointPath(plan.Prefix, inFlight.Execution), name)
		if err := verifyFile(ctx, path, ref); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, make([]byte, ref.SizeBytes), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var api *HTTPError
	if err := client.Call(ctx, http.MethodPost, checkpointDirectEndpoint, inFlight, nil); !errors.As(err, &api) || api.Code != "checkpoint_mirror_unavailable" {
		t.Fatalf("same-size corrupt NAS bytes were not refused: %v", err)
	}
	lose(first, causeWorkerLoss)
	if err := client.Call(ctx, http.MethodPost, checkpointDirectEndpoint, inFlight, nil); !stale(err) {
		t.Fatalf("late commit for lost attempt: %v", err)
	}
	unblock()

	replacement := waitJob(func(j Job) bool {
		return j.Attempt > first.Attempt && j.StartedAt != nil && j.Spec.localFiles() && exists(fmt.Sprintf("restored-%d-3", j.Attempt))
	})
	if replacement.Losses != 1 || replacement.ResumeFiles == nil || replacement.ResumeFiles.Generation != 3 {
		t.Fatal("loss before publication did not restore the legacy fallback")
	}
	if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("save-%d", replacement.Attempt)), nil, 0600); err != nil {
		t.Fatal(err)
	}
	newSave := waitJob(func(j Job) bool {
		best := bestFileCheckpoint(&j)
		return j.Attempt == replacement.Attempt && j.State == "running" && best != nil && best.Generation == 4
	})
	accepted := bestFileCheckpoint(&newSave)
	mirror := verifiedFileGenerationMirror(&newSave, *accepted)
	if mirror == nil || mirror.Delivery.Attempt != replacement.Attempt {
		t.Fatal("new generation missing verified NAS custody for its writer")
	}
	for name, ref := range accepted.Files {
		if err := verifyFile(ctx, filepath.Join(nas, directCheckpointPath(mirror.Prefix, mirror.Delivery.Execution), name), ref); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(q.files.BlobPath(ref.SHA256)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("direct generation used queue store for %s: %v", name, err)
		}
	}
	// A confirmed fault fences the prior execution even if its test worker
	// is still connected to deliver the release receipt.
	lose(newSave, causeDeviceFault)
	finished, err := client.Wait(ctx, legacy.ID)
	if err != nil {
		j := current()
		t.Fatalf("wait for generation 4: attempt %d %s (%s): %v", j.Attempt, j.State, j.Reason, err)
	}
	if finished.State != "succeeded" || finished.Attempt <= newSave.Attempt || finished.Losses != 2 ||
		!exists(fmt.Sprintf("restored-%d-4", finished.Attempt)) {
		t.Fatalf("generation 4 resume: attempt %d state %s losses %d (%s)", finished.Attempt, finished.State, finished.Losses, finished.Reason)
	}
}
