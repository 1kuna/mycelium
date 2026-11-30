package myce

import (
	"context"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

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
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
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
if step is None:
    with StopSignal() as stop:
        checkpoint.save(7)
        print("saved-progress", flush=True)
        while not stop.requested:
            time.sleep(.02)
else:
    assert step == 7
    checkpoint.save(8)
    Path("result.txt").write_text("resumed:8")
`}
			var receipt Job
			if err := client.Call(ctx, http.MethodPost, "/api/jobs", spec, &receipt); err != nil {
				t.Fatal(err)
			}
			path := "/api/jobs/" + receipt.ID
			await(t, func() bool {
				var logs []struct {
					Text string `json:"text"`
				}
				if err := client.Call(ctx, http.MethodGet, path+"/logs", nil, &logs); err != nil {
					t.Fatal(err)
				}
				for _, line := range logs {
					if strings.Contains(line.Text, "saved-progress") {
						return true
					}
				}
				return false
			})
			var running Job
			if err := client.Call(ctx, http.MethodGet, path, nil, &running); err != nil {
				t.Fatal(err)
			}
			if err := client.Call(ctx, http.MethodPost, path+"/pause", yieldRequest(&running), nil); err != nil {
				t.Fatal(err)
			}
			var paused Job
			await(t, func() bool {
				if err := client.Call(ctx, http.MethodGet, path, nil, &paused); err != nil {
					t.Fatal(err)
				}
				return paused.State == "paused"
			})
			if paused.Spec.localFiles() {
				t.Fatal("job had already left the legacy writer before it was paused")
			}
			if err := client.Call(ctx, http.MethodPost, path+"/resume", ResumeJobRequest{IfRevision: paused.PauseRevision}, nil); err != nil {
				t.Fatal(err)
			}
			finished, err := client.Wait(ctx, receipt.ID)
			if err != nil || finished.State != "succeeded" {
				stored := storedTestJob(t, dev.Queue, receipt.ID)
				for _, mirror := range stored.CheckpointMirrors {
					t.Logf("generation %d: mirror %s (%s)", mirror.Checkpoint.Generation, mirror.Delivery.State, mirror.Delivery.Cause)
				}
				t.Fatalf("resumed execution is %s on attempt %d: %v", stored.State, stored.Attempt, err)
			}
			stored := storedTestJob(t, dev.Queue, receipt.ID)
			if !stored.Spec.localFiles() || stored.LegacyCheckpointLayout != policy || stored.ResumeFiles == nil || stored.Attempt <= paused.Attempt {
				t.Fatalf("no migrated attempt: policy %q, layout %q, resume %v, attempt %d", stored.Spec.CheckpointPolicy, stored.LegacyCheckpointLayout, stored.ResumeFiles, stored.Attempt)
			}
			if accepted := bestFileCheckpoint(&stored); accepted == nil || accepted.Generation <= stored.ResumeFiles.Generation {
				t.Fatal("continued progress did not reach the verified store")
			}
			dest := filepath.Join(root, "accepted")
			if err := client.DownloadResult(ctx, receipt.ID, "result.txt", dest); err != nil {
				t.Fatal(err)
			}
			if data, err := os.ReadFile(dest); err != nil || string(data) != "resumed:8" {
				t.Fatalf("accepted result = %q (%v)", data, err)
			}
		})
	}
}
