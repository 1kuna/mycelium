package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/internal/jobfiles"
)

func TestLegacyCheckpointInFlightCannotPublishAfterMigration(t *testing.T) {
	q, _ := fixture(t)
	client := retentionClient(t, q)
	_, ref := retentionUpload(t, client, `{"myce_checkpoint":{"generation":1},"value":7}`)
	s := spec("experiment")
	s.Resumable = true
	saved := submit(t, q, s)
	assigned := check(t, q, machine("worker", "fake"), nil).Job
	if assigned == nil || assigned.ID != saved.ID || !assigned.FileTransport {
		t.Fatal("missing legacy file-backed assignment")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	verified, resume := make(chan struct{}), make(chan struct{})
	q.files.SyncDir = func(string) error {
		close(verified)
		select {
		case <-resume:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan error, 1)
	go func() {
		done <- q.publishCheckpoint(ctx, checkpointPublication{
			Result:     Result{Machine: assigned.Machine, Session: assigned.Session, Execution: Execution{ID: assigned.ID, Attempt: assigned.Attempt}},
			Checkpoint: FileCheckpoint{Generation: 1, Files: FileManifest{"save.json": ref}},
		})
	}()
	select {
	case <-verified:
	case err := <-done:
		t.Fatalf("legacy publication stopped before verification: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := q.update(func() error {
		j := q.touchJob(assigned.ID)
		j.Spec.CheckpointPolicy = "local_files"
		j.LegacyCheckpointLayout = implicitCheckpointLayout
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	close(resume)
	if err := <-done; !errors.Is(err, ErrStale) {
		t.Fatalf("legacy publication crossed the format transition: %v", err)
	}
	if got := bestFileCheckpoint(job(t, q, saved.ID)); got != nil {
		t.Fatalf("legacy publication changed the floor: %v", got)
	}
	t.Run("replacement leaves verified save usable", func(t *testing.T) {
		// Continue the now-migrated attempt with a legacy writer that declares
		// its payload digest. Replacing the file during capture must fail closed.
		if err := q.update(func() error {
			q.touchJob(assigned.ID).LegacyCheckpointLayout = "local_first"
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		j := *job(t, q, assigned.ID)
		j.Checkpoint = t.TempDir()
		root, view := attemptCheckpoint(j), checkpointAppDirectory(j)
		if err := os.MkdirAll(view, 0700); err != nil {
			t.Fatal(err)
		}
		write := func(name string, data []byte) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(view, name), data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		save := func(n int64) string {
			t.Helper()
			name := fmt.Sprintf("generation-%d.json", n)
			write(name, fmt.Appendf(nil, `{"myce_checkpoint":{"generation":%d},"value":%d}`, n, n))
			ref, err := IdentifyFile(filepath.Join(view, name))
			if err != nil {
				t.Fatal(err)
			}
			marker, err := json.Marshal(checkpointGeneration{Protocol: localFirstProtocol,
				Checkpoint: FileCheckpoint{Generation: n, Files: FileManifest{name: ref}}})
			if err != nil {
				t.Fatal(err)
			}
			write(generationMarker, marker)
			return name
		}
		// Restore the normal durability barrier after the original test's fence.
		q.files.SyncDir = nil
		w := localWorker(t, q, j)
		save(1)
		if published, err := w.publishCompatibleCheckpoint(ctx, j); err != nil || published != 1 {
			t.Fatalf("first publication = %d, %v", published, err)
		}
		before := job(t, q, j.ID).LastVerifiedCheckpoint

		name := save(2)
		write(name+".tmp", []byte(`{"myce_checkpoint":{"generation":2},"value":3}`))
		replaced := false
		copyCtx := jobfiles.WithCopyProgress(ctx, func() {
			if !replaced {
				if err := os.Rename(filepath.Join(view, name+".tmp"), filepath.Join(view, name)); err != nil {
					t.Fatal(err)
				}
				replaced = true
			}
		})
		_, err := w.publishCompatibleCheckpoint(copyCtx, j)
		if !replaced || !errors.Is(err, jobfiles.ErrIntegrity) {
			t.Fatalf("replaced = %v, conversion error = %v", replaced, err)
		}
		report := AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session,
			Started: true, checkpointConversionFailure: checkpointConversionFailure(err)}
		if _, err := w.checkin(ctx, Checkin{Machine: w.Machine, Attempts: []AttemptReport{report}}); err != nil {
			t.Fatal(err)
		}
		status, err := w.Client.GetJobForStatus(ctx, j.ID)
		if err != nil {
			t.Fatal(err)
		}
		failure, verified := status.CheckpointConversionFailure, status.LastVerifiedCheckpoint
		if failure == nil || failure.Phase != "copy" || failure.Reason != "identity_mismatch" ||
			failure.AttemptedGeneration == nil || *failure.AttemptedGeneration != 2 ||
			verified == nil || verified.Generation != 1 || verified.At == nil || before == nil || before.At == nil || !verified.At.Equal(*before.At) {
			t.Fatalf("failure = %+v, last verified = %+v", failure, verified)
		}
		if entries, err := filepath.Glob(filepath.Join(root, "generation-*")); err != nil || len(entries) != 1 || filepath.Base(entries[0]) != "generation-1" {
			t.Fatalf("generation directories after failure = %v, %v", entries, err)
		}
		accepted := bestFileCheckpoint(job(t, q, j.ID))
		if save, err := readFileGeneration(root); err != nil || save.Generation != 1 || accepted == nil || accepted.Generation != 1 {
			t.Fatalf("resume point changed after failure: local=%+v, accepted=%+v, err=%v", save, accepted, err)
		}
		save(3)
		if published, err := w.publishCompatibleCheckpoint(ctx, j); err != nil || published != 3 {
			t.Fatalf("later publication = %d, %v", published, err)
		}
		after := job(t, q, j.ID)
		if after.LastVerifiedCheckpoint == nil || after.LastVerifiedCheckpoint.Generation != 3 || after.CheckpointConversionFailure != nil {
			t.Fatalf("later verified save = %+v, failure = %+v", after.LastVerifiedCheckpoint, after.CheckpointConversionFailure)
		}
	})

}

func TestCheckpointMigrationResumesBothLegacyLayouts(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	module, err := filepath.Abs("../../clients/python/src")
	if err != nil {
		t.Fatal(err)
	}
	for _, policy := range []string{implicitCheckpointLayout, "local_first"} {
		t.Run(policy, func(t *testing.T) {
			root := t.TempDir()
			dev, err := startTestDev(t, DevConfig{
				Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
				Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "files"),
				NASCheckpoints: policy == implicitCheckpointLayout, Workers: 2, GPU: "cpu", Token: "migration-fixture", Interval: 20 * time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer dev.Close()
			ctx := t.Context()
			client := dev.Client()
			spec := Spec{Name: "legacy-save", Project: "scenarios", Resumable: true, CheckpointPolicy: policy,
				Outputs: map[string]string{"result.txt": "results"}}
			input := filepath.Join(root, "source.txt")
			if err := os.WriteFile(input, []byte("fixture"), 0600); err != nil {
				t.Fatal(err)
			}
			ref, err := IdentifyFile(input)
			if err != nil {
				t.Fatal(err)
			}
			if err := client.UploadJobInput(ctx, input, ref); err != nil {
				t.Fatal(err)
			}
			spec.Files = FileManifest{"source.txt": ref}
			if policy == implicitCheckpointLayout {
				spec.CheckpointPolicy = ""
			}
			spec.Run.Env = map[string]string{"PYTHONPATH": module, "PYTHONDONTWRITEBYTECODE": "1"}
			spec.Run.Command = []string{python, "-c", `
import time
from pathlib import Path
from mycelium import Checkpoint, StopSignal

assert Path("source.txt").read_text() == "fixture"
checkpoint = Checkpoint()
step = checkpoint.load(None)
if step is None or step == 7:
    with StopSignal() as stop:
        saved = 7 if step is None else 8
        checkpoint.save(saved)
        print(f"saved-progress:{saved}", flush=True)
        while not stop.requested:
            time.sleep(.02)
else:
    assert step == 8
    checkpoint.save(9)
    Path("result.txt").write_text("resumed:9")
`}
			var receipt Job
			if err := client.Call(ctx, http.MethodPost, "/api/jobs", spec, &receipt); err != nil {
				t.Fatal(err)
			}
			path := "/api/jobs/" + receipt.ID
			pauseAfterSave := func(ready string) Job {
				t.Helper()
				await(t, func() bool {
					var logs []struct {
						Text string `json:"text"`
					}
					if err := client.Call(ctx, http.MethodGet, path+"/logs", nil, &logs); err != nil {
						t.Fatal(err)
					}
					for _, line := range logs {
						if strings.Contains(line.Text, ready) {
							return true
						}
					}
					return false
				})
				var running, paused Job
				if err := client.Call(ctx, http.MethodGet, path, nil, &running); err != nil {
					t.Fatal(err)
				}
				if err := client.Call(ctx, http.MethodPost, path+"/pause", yieldRequest(&running), nil); err != nil {
					t.Fatal(err)
				}
				await(t, func() bool {
					if err := client.Call(ctx, http.MethodGet, path, nil, &paused); err != nil {
						t.Fatal(err)
					}
					return paused.State == "paused"
				})
				return paused
			}
			resume := func(paused Job) {
				t.Helper()
				if err := client.Call(ctx, http.MethodPost, path+"/resume", ResumeJobRequest{IfRevision: paused.PauseRevision}, nil); err != nil {
					t.Fatal(err)
				}
			}
			paused := pauseAfterSave("saved-progress:7")
			if legacy := storedTestJob(t, dev.Queue, receipt.ID); legacy.Spec.localFiles() {
				t.Fatal("job had already left the legacy writer before it was paused")
			}
			resume(paused)

			migrated := pauseAfterSave("saved-progress:8")
			storedMigration := storedTestJob(t, dev.Queue, receipt.ID)
			if !storedMigration.Spec.localFiles() || storedMigration.LegacyCheckpointLayout != policy || migrated.Attempt <= paused.Attempt {
				t.Fatalf("no migrated attempt: policy %q, layout %q, attempt %d", storedMigration.Spec.CheckpointPolicy, storedMigration.LegacyCheckpointLayout, migrated.Attempt)
			}
			if storedMigration.ResumeFiles == nil {
				t.Fatal("small migration did not select its accepted generation")
			}
			if err := dev.Queue.files.verify(ctx, storedMigration.ResumeFiles.Files[generationMarker]); err != nil {
				t.Fatalf("small migration did not use the queue store: %v", err)
			}
			predecessor := machine("previous-worker", "fake")
			predecessor.Capabilities = []string{localFilesProtocol}
			dev.Queue.mu.RLock()
			canRestore := dev.Queue.checkpointReady(&storedMigration, &predecessor)
			dev.Queue.mu.RUnlock()
			if canRestore {
				t.Fatal("a worker without the legacy layout adapter was eligible for the migrated job")
			}
			// A queue rollback can persist a job record without the additive
			// layout field. The next worker must recover it from verified bytes.
			if err := dev.Queue.update(func() error {
				dev.Queue.touchJob(receipt.ID).LegacyCheckpointLayout = ""
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			resume(migrated)
			finished, err := client.Wait(ctx, receipt.ID)
			if err != nil || finished.State != "succeeded" {
				stored := storedTestJob(t, dev.Queue, receipt.ID)
				for _, mirror := range stored.CheckpointMirrors {
					t.Logf("generation %d: mirror %s (%s)", mirror.Checkpoint.Generation, mirror.Delivery.State, mirror.Delivery.Cause)
				}
				t.Fatalf("resumed execution is %s on attempt %d: %v", stored.State, stored.Attempt, err)
			}
			stored := storedTestJob(t, dev.Queue, receipt.ID)
			if stored.ResumeFiles == nil || stored.Attempt <= migrated.Attempt {
				t.Fatalf("resume after legacy metadata removal had no accepted input on attempt %d", stored.Attempt)
			}
			if accepted := bestFileCheckpoint(&stored); accepted == nil || accepted.Generation <= stored.ResumeFiles.Generation {
				t.Fatal("continued progress did not reach the verified store")
			}
			dest := filepath.Join(root, "accepted")
			if err := client.DownloadResult(ctx, receipt.ID, "result.txt", dest); err != nil {
				t.Fatal(err)
			}
			if data, err := os.ReadFile(dest); err != nil || string(data) != "resumed:9" {
				t.Fatalf("accepted result = %q (%v)", data, err)
			}
		})
	}
}
