package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestModelSnapshotResumeAcrossUpgrade(t *testing.T) {
	for _, tc := range []struct {
		name            string
		legacy, evicted bool
		receiptLost     bool
		corrupted       bool
	}{
		{name: "recorded identity"},
		{name: "legacy custody", legacy: true},
		{name: "recorded identity evicted", evicted: true},
		{name: "cached digest differs", corrupted: true},
		{name: "legacy receipt missing", legacy: true, receiptLost: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := fixture(t)
			hub := newFakeHub(t)
			files := map[string]string{
				"config.json": tinyConfig, "model.safetensors": tinyWeights,
				"vocab.json": "vocab", "tokenizer.json": "tokenizer",
				"extra.json": "extra", "README.md": "readme",
			}
			hub.add("org/tiny", tinyRevision, files)
			cache := t.TempDir()
			oldWorker := hubWorker(t, cache, hub.URL)
			w := recoveryWorker(t)
			w.Machine.Capabilities = append(w.Machine.Capabilities, modelSnapshotsCapability, modelSnapshotResumeCapability)
			w.Machine.HostID = "resume-host"
			w.Machine.Devices = inventoryReviewDevices()[:1]
			w.InventoryProbe = func(context.Context) ([]MachineDevice, error) { return w.Machine.Devices, nil }
			oldWorker.Machine = w.Machine
			w.CheckpointRoot = q.root
			w.checkpointPrepare = prepareCheckpoint
			w.control = &processControl{clock: w.Clock}
			w.Client = Client{URL: "http://queue.invalid", Token: "test", HTTP: &http.Client{
				Transport: handlerTestTransport((API{Queue: q, Token: "test"}).Handler()),
			}}
			root, err := w.openStore()
			if err != nil {
				t.Fatal(err)
			}
			defer root.close()
			s := spec("experiment")
			s.ModelSnapshots = map[string]ModelSnapshot{"base": {Repo: "org/tiny", Revision: tinyRevision, Files: []string{"config.json", "model.safetensors"}}}
			s.Run.Command = []string{"sh", "-ec", `
				test -s "$MYCE_CHECKPOINT_DIR/state.json"
				test "$(ls -1 "$MYCE_MODEL_BASE" | wc -l)" -eq 6
				test "$(cat "$MYCE_MODEL_BASE/tokenizer.json")" = tokenizer
				touch "$MYCE_CHECKPOINT_DIR/resumed"
			`}
			submitted := submit(t, q, s)
			first := check(t, q, w.Machine, nil).Job
			if first == nil || first.ID != submitted.ID {
				t.Fatal("no initial assignment")
			}
			legacyOwner, err := newAttemptStore(root, *first)
			if err != nil {
				t.Fatal(err)
			}
			// Emulate the old Hub resolver's superset under the filtered
			// declaration and retain its exact, attempt-owned cache receipt.
			receiptOwner := legacyOwner
			if tc.legacy {
				legacyOwner.state.Custodian = ID()
				receiptOwner = &workerStore{dir: root.dir, stateName: custodianName(legacyOwner.state.Custodian, "state")}
			}
			full := snapshotJob("org/tiny")
			paths, releases, err := oldWorker.acquireModelSnapshots(context.WithValue(t.Context(), sharedInputOwnerKey{}, receiptOwner), full)
			if err != nil {
				t.Fatal(err)
			}
			for _, release := range releases {
				release()
			}
			fullDir := paths["MYCE_MODEL_BASE"]
			keyDir := filepath.Dir(fullDir)
			id := filepath.Base(keyDir)
			input, _ := oldWorker.modelIndex.lookup(snapshotIdentity(full.Spec.ModelSnapshots["base"]))
			data, err := json.Marshal(modelSnapshotRecord{Snapshot: s.ModelSnapshots["base"], Input: input})
			if err != nil {
				t.Fatal(err)
			}
			if err := writeFileAtomic(filepath.Join(keyDir, legacyModelSnapshotRecordName), data); err != nil {
				t.Fatal(err)
			}
			filtered := snapshotJob("org/tiny")
			filtered.Spec.ModelSnapshots = s.ModelSnapshots
			filteredDir, err := acquireOnce(t, oldWorker, filtered)
			if err != nil || filteredDir == fullDir {
				t.Fatalf("fresh selection reused the legacy superset: %q, %v", filteredDir, err)
			}

			start := result(first, false)
			start.ResolvedModelSnapshots = map[string]string{"base": id}
			if err := q.Started(start); err != nil {
				t.Fatal(err)
			}
			if tc.legacy {
				if err := q.update(func() error {
					q.touchJob(first.ID).ResolvedModelSnapshots = nil // Older queue never recorded this field.
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			writeSave(t, attemptCheckpoint(*first), "7")
			legacyOwner.state.Result = &start
			if err := legacyOwner.recordLocalRelease(attemptRecordFor(first, w.Machine.ID)); err != nil {
				t.Fatal(err)
			}
			legacyOwner.state.Job, legacyOwner.state.Result = nil, nil
			if err := legacyOwner.save(); err != nil {
				t.Fatal(err)
			}
			if tc.receiptLost {
				if err := os.Remove(filepath.Join(root.dir, receiptOwner.sharedInputCustodyFile())); err != nil {
					t.Fatal(err)
				}
			}
			finishInterrupted(t, q, first)
			paused, err := q.PauseJob(first.ID, PauseJobRequest{Reason: "worker upgrade"})
			if err != nil {
				t.Fatal(err)
			}
			if tc.evicted {
				if err := RemoveOwnedTree(keyDir); err != nil {
					t.Fatal(err)
				}
			}
			if tc.corrupted {
				path := filepath.Join(fullDir, "tokenizer.json")
				if err := os.Chmod(path, 0644); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte("corrupted"), 0444); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0444); err != nil {
					t.Fatal(err)
				}
			}
			restarted := hubWorker(t, cache, hub.URL)
			w.ModelHubURL, w.modelSnapshots, w.modelIndex = hub.URL, restarted.modelSnapshots, restarted.modelIndex
			if _, err := q.ResumeJob(first.ID, paused.PauseRevision); err != nil {
				t.Fatal(err)
			}
			next := check(t, q, w.Machine, nil).Job
			if next == nil || next.Attempt != first.Attempt+1 {
				t.Fatal("no resume assignment")
			}
			if !tc.legacy {
				mismatch := result(next, false)
				mismatch.ResolvedModelSnapshots = map[string]string{"base": filepath.Base(filepath.Dir(filteredDir))}
				if err := q.Started(mismatch); !errors.Is(err, ErrStale) {
					t.Fatalf("queue accepted different model manifest: %v", err)
				}
			}
			store, err := newAttemptStore(root, *next)
			if err != nil {
				t.Fatal(err)
			}
			actor := &attemptSupervisor{store: store, job: *next, worker: w, connected: true, wake: make(chan struct{}, 1), done: make(chan struct{})}
			ctx, cancel := context.WithCancel(t.Context())
			go actor.run(ctx)
			defer func() { cancel(); <-actor.done }()
			await(t, func() bool {
				_, _, finished, err := actor.snapshot()
				if err != nil {
					t.Fatal(err)
				}
				return finished
			})
			var got Job
			if err := w.Client.Call(t.Context(), "GET", "/api/jobs/"+first.ID, nil, &got); err != nil {
				t.Fatal(err)
			}
			if tc.evicted || tc.receiptLost || tc.corrupted {
				hold := got.Hold
				if got.State != "paused" || got.StartedAt != nil || hold == nil || hold.Kind != modelSnapshotResumeHold ||
					!strings.Contains(hold.Detail, "base") || !strings.Contains(hold.Next, "myce resume "+first.ID) ||
					!strings.Contains(hold.Next, "new submission key") || !tc.legacy && !strings.Contains(hold.Detail, id) ||
					got.ExecutionRelease != "confirmed" || got.InfrastructureRetries != next.InfrastructureRetries {
					t.Fatalf("resume did not hold before launch: state=%s hold=%+v cause=%+v", got.State, hold, got.ExecutionCause)
				}
				if _, err := os.Stat(filepath.Join(attemptCheckpoint(*next), "resumed")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("held payload wrote a marker: %v", err)
				}
				return
			}
			if got.State != "succeeded" || got.ResolvedModelSnapshots["base"] != id ||
				len(got.AttemptHistory) == 0 || got.AttemptHistory[len(got.AttemptHistory)-1].ResolvedModelSnapshots["base"] != id {
				t.Fatalf("resume lost the exact identity: state=%s manifests=%v cause=%+v", got.State, got.ResolvedModelSnapshots, got.ExecutionCause)
			}
			for name, want := range input.Manifest {
				if actual, err := IdentifyFile(filepath.Join(fullDir, name)); err != nil || actual != want {
					t.Fatalf("different file %s: got %+v, want %+v, error %v", name, actual, want, err)
				}
			}
		})
	}
}

func TestLegacyFileCheckpointModelWriter(t *testing.T) {
	j := &Job{
		CheckpointTarget: &CheckpointOrigin{Attempt: 1, Generation: 7},
		FileCheckpoints:  map[int]FileCheckpoint{1: {Generation: 7}, 2: {Generation: 7}},
	}
	if got := fileCheckpointModelWriter(j); got != 1 {
		t.Fatalf("checkpoint copy replaced the accepted model writer: got attempt %d", got)
	}
	j.CheckpointTarget = nil
	if got := fileCheckpointModelWriter(j); got != 0 {
		t.Fatalf("ambiguous writers established provenance: got attempt %d", got)
	}
	j.FileCheckpoints[2] = FileCheckpoint{Generation: 8}
	if got := fileCheckpointModelWriter(j); got != 2 {
		t.Fatalf("unique newest checkpoint lost its writer: got attempt %d", got)
	}
}
