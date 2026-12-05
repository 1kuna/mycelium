package myce

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func modelReclaimFixture(t *testing.T) (Worker, *Queue, func(string) SharedInput) {
	t.Helper()
	q, clock := fixture(t)
	server := httptest.NewServer((API{Queue: q, Token: "fixture"}).Handler())
	t.Cleanup(server.Close)
	probe := func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: 1 << 39, BlockBytes: 4096}, nil
	}
	w := Worker{Clock: clock, Client: Client{URL: server.URL, Token: "fixture"}, DiskProbe: probe,
		diskBudget: newWorkerDiskBudget(clock, probe), CacheLimit: 1 << 20, StateDir: t.TempDir()}
	if err := w.initFileTransfers(t.Context(), &workerStore{dir: w.StateDir}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := RemoveOwnedTree(w.modelSnapshots.cache.Root); err != nil {
			t.Error(err)
		}
	})
	source, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return w, q, func(name string) SharedInput {
		const revision = "1234567890123456789012345678901234567890"
		path := name + "/weights"
		ref := sharedFixtureFile(t, source, path, strings.Repeat(name, 64<<10/len(name)))
		model := &ModelSnapshot{Repo: "fixture/" + name, Revision: revision, Files: []string{"weights"}}
		return SharedInput{NAS: "snapshots/" + revision, Manifest: FileManifest{"weights": ref},
			sources: map[string]string{"weights": filepath.Join(source, path)}, model: model, hub: true}
	}
}

func stageModelForReclaim(t *testing.T, w Worker, input SharedInput) func() {
	t.Helper()
	_, release, err := w.acquireResolvedSnapshot(t.Context(), Job{ModelLimits: &ModelLimits{}}, input, "")
	if err != nil {
		t.Fatal(err)
	}
	return release
}

func tightenModelCache(t *testing.T, w Worker, incoming SharedInput) {
	t.Helper()
	used, err := w.modelSnapshots.cache.DiskUsage()
	if err != nil {
		t.Fatal(err)
	}
	w.modelSnapshots.cache.Limit = used + incoming.bytes()/2
}

func TestModelCacheAdmissionWithRoom(t *testing.T) {
	w, q, input := modelReclaimFixture(t)
	resident, incoming := input("resident"), input("incoming")
	t.Cleanup(stageModelForReclaim(t, w, resident))
	s := spec("experiment")
	s.ModelSnapshots = map[string]ModelSnapshot{"weights": *incoming.model}
	j := submit(t, q, s)
	m := machine("room", "fake")
	m.Capabilities = append(m.Capabilities, modelSnapshotsCapability, modelSnapshotResumeCapability)
	m.ModelSnapshotBytes = map[string]uint64{snapshotIdentity(*incoming.model): uint64(incoming.bytes())}
	m.DiskVolumes = []DiskVolume{{ID: "fixture", Roots: []string{"data", "file-cache"}, TotalBytes: 1 << 40, FreeBytes: 1 << 39, SampledAt: w.Clock.Now()}}
	offer := check(t, q, m, nil).Job
	if offer == nil || offer.ID != j.ID || offer.Attempt != 1 {
		t.Fatalf("expected first offer for the submitted job, got %+v, hold %+v", offer, job(t, q, j.ID).Hold)
	}
	stageModelForReclaim(t, w, incoming)()
	for _, entry := range []SharedInput{resident, incoming} {
		if _, err := os.Stat(filepath.Join(w.modelSnapshots.cache.Root, entry.key(), "ready.json")); err != nil {
			t.Fatalf("admission with room must stage the incoming entry and keep the resident: %v", err)
		}
	}
}

func TestModelCacheAdmissionReclaimsRefetchableSnapshot(t *testing.T) {
	for _, local := range []string{"absent", "partial", "different_manifest", "corrupt_blob", "exact", "hub_changed"} {
		t.Run(local, func(t *testing.T) { testModelCacheAdmissionResume(t, local) })
	}
}

func testModelCacheAdmissionResume(t *testing.T, local string) {
	w, q, input := modelReclaimFixture(t)
	pinned, idle, incoming := input("pinned"), input("idle"), input("incoming")
	stageModelForReclaim(t, w, pinned)()
	cache := w.modelSnapshots.cache.Root
	owner := workerStore{dir: t.TempDir()}
	unpin, err := owner.pinSharedInput(cache, pinned.key())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unpin)
	q.clock.(*fakeClock).Advance(time.Second)
	stageModelForReclaim(t, w, idle)()
	paused := Job{ID: "paused", State: "paused", Attempt: 1, ReleaseConfirmed: true, Spec: Spec{
		Resumable: true, ModelSnapshots: map[string]ModelSnapshot{"weights": *idle.model}},
		ResolvedModelSnapshots: map[string]string{"weights": idle.key()}, ModelLimits: &ModelLimits{}}
	q.mu.Lock()
	q.s.Jobs["queued"] = &Job{ID: "queued", State: "queued", Spec: Spec{ModelSnapshots: map[string]ModelSnapshot{"weights": *idle.model}}}
	q.s.Jobs["paused"] = &paused
	q.mu.Unlock()
	tightenModelCache(t, w, incoming)

	stageModelForReclaim(t, w, incoming)()
	if _, err := os.Stat(filepath.Join(cache, idle.key())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refetchable snapshot still present: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cache, pinned.key())); err != nil {
		t.Fatalf("pinned snapshot: %v", err)
	}
	// The paused attempt can refetch the exact manifest it recorded.
	var requests atomic.Int32
	hub := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		switch req.URL.Path {
		case "/api/models/" + idle.model.Repo + "/revision/" + idle.model.Revision:
			ref := idle.Manifest["weights"]
			if local == "hub_changed" {
				ref = incoming.Manifest["weights"]
			}
			err := json.NewEncoder(res).Encode(map[string]any{"sha": idle.model.Revision, "siblings": []any{
				map[string]any{"rfilename": "weights", "lfs": map[string]any{"sha256": ref.SHA256, "size": ref.SizeBytes}},
			}})
			if err != nil {
				t.Error(err)
			}
		case "/" + idle.model.Repo + "/resolve/" + idle.model.Revision + "/weights":
			http.ServeFile(res, req, idle.sources["weights"])
		default:
			http.NotFound(res, req)
		}
	}))
	t.Cleanup(hub.Close)
	w.ModelHubURL = hub.URL
	if local != "absent" && local != "hub_changed" {
		w.ModelRoot, err = filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		repo := filepath.Join(w.ModelRoot, modelHubDirectory, "models--fixture--idle")
		snapshot := filepath.Join(repo, "snapshots", idle.model.Revision)
		contents, err := os.ReadFile(idle.sources["weights"])
		if err != nil {
			t.Fatal(err)
		}
		switch local {
		case "partial":
			sharedFixtureFile(t, snapshot, "config.json", "{}")
		case "different_manifest":
			sharedFixtureFile(t, snapshot, "weights", "different weights")
		case "corrupt_blob":
			name := idle.Manifest["weights"].SHA256
			sharedFixtureFile(t, repo, filepath.Join("blobs", name), strings.Repeat("x", len(contents)))
			if err := os.MkdirAll(snapshot, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join("..", "..", "blobs", name), filepath.Join(snapshot, "weights")); err != nil {
				t.Fatal(err)
			}
		case "exact":
			sharedFixtureFile(t, snapshot, "weights", string(contents))
		}
	}
	paths, releases, err := w.acquireModelSnapshots(t.Context(), paused)
	if local == "hub_changed" {
		var missing *ModelSnapshotResumeMissing
		if !errors.As(err, &missing) || missing.Identity != idle.key() || requests.Load() != 1 {
			t.Fatalf("different Hub manifest must be refused before fetching its blob (%d requests): %v", requests.Load(), err)
		}
		return
	}
	if err != nil {
		t.Fatalf("resume from exact manifest (%d Hub requests): %v", requests.Load(), err)
	}
	defer releases[0]()
	if err := verifyFile(t.Context(), filepath.Join(paths["MYCE_MODEL_WEIGHTS"], "weights"), idle.Manifest["weights"]); err != nil {
		t.Fatal(err)
	}
	want := int32(2)
	if local == "exact" {
		want = 0
	}
	if got := requests.Load(); got != want {
		t.Errorf("Hub requests = %d, want %d", got, want)
	}
}

func TestModelCacheAdmissionRequiresVerifiedNASRecovery(t *testing.T) {
	for _, source := range []string{"verified", "corrupt", "expanded"} {
		t.Run(source, func(t *testing.T) {
			w, q, input := modelReclaimFixture(t)
			idle, incoming := input("idle"), input("incoming")
			idle.model.Files = nil
			w.ModelRoot = t.TempDir()
			w.modelSnapshots.modelRoot = w.ModelRoot
			hub := httptest.NewServer(http.HandlerFunc(http.NotFound))
			t.Cleanup(hub.Close)
			w.ModelHubURL = hub.URL
			repo := filepath.Join(w.ModelRoot, modelHubDirectory, "models--fixture--idle")
			snapshot := filepath.Join(repo, "snapshots", idle.model.Revision)
			weights := strings.Repeat("idle", 16<<10)
			ref := sharedFixtureFile(t, snapshot, "weights", weights)
			paused := Job{ID: "paused", State: "paused", Attempt: 1, ReleaseConfirmed: true,
				Spec:                 Spec{Resumable: true, ModelSnapshots: map[string]ModelSnapshot{"weights": *idle.model}},
				ModelLimits:          &ModelLimits{},
				stagedModelSnapshots: map[string]string{}}
			resume := func() {
				t.Helper()
				paths, releases, err := w.acquireModelSnapshots(t.Context(), paused)
				if err != nil {
					t.Fatalf("acquire exact snapshot: %v", err)
				}
				defer releases[0]()
				if err := verifyFile(t.Context(), filepath.Join(paths["MYCE_MODEL_WEIGHTS"], "weights"), ref); err != nil {
					t.Fatal(err)
				}
			}
			resume()
			key := paused.stagedModelSnapshots["weights"]
			paused.ResolvedModelSnapshots = map[string]string{"weights": key}
			q.mu.Lock()
			q.s.Jobs[paused.ID] = &paused
			q.mu.Unlock()
			switch source {
			case "corrupt":
				if err := os.WriteFile(filepath.Join(snapshot, "weights"), []byte("changed"), 0600); err != nil {
					t.Fatal(err)
				}
			case "expanded":
				// The old member still verifies, but exact resume would
				// now resolve a different unfiltered manifest.
				sharedFixtureFile(t, snapshot, "config.json", "{}")
			}
			resume()
			tightenModelCache(t, w, incoming)
			_, release, err := w.acquireResolvedSnapshot(t.Context(), Job{ModelLimits: &ModelLimits{}}, incoming, "")
			if release != nil {
				release()
			}
			path := filepath.Join(w.modelSnapshots.cache.Root, key, "ready.json")
			if source == "verified" {
				if err != nil {
					t.Fatalf("admission with verified NAS recovery: %v", err)
				}
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("recoverable snapshot still present: %v", err)
				}
				// Admission fit one entry. Make room to prove NAS resume
				// can stage the evicted manifest independently.
				w.modelSnapshots.cache.Limit = w.CacheLimit
			} else if err == nil || !strings.Contains(err.Error(), key+"="+reclaimRecovery) {
				t.Fatalf("expected per-entry recovery refusal, got %v", err)
			}
			resume()
		})
	}
}

func TestModelCacheAdmissionExplainsProtectedSnapshots(t *testing.T) {
	w, q, input := modelReclaimFixture(t)
	reader, pinned, noRecovery, linked, incoming := input("reader"), input("pinned"), input("unknown"), input("linked"), input("incoming")
	filtered, otherRepo := input("filtered"), input("other-repo")
	t.Cleanup(stageModelForReclaim(t, w, reader))
	stageModelForReclaim(t, w, pinned)()
	stageModelForReclaim(t, w, noRecovery)()
	stageModelForReclaim(t, w, linked)()
	stageModelForReclaim(t, w, filtered)()
	stageModelForReclaim(t, w, otherRepo)()
	cache := w.modelSnapshots.cache.Root
	owner := workerStore{dir: t.TempDir()}
	unpin, err := owner.pinSharedInput(cache, pinned.key())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unpin)
	ready := filepath.Join(cache, noRecovery.key(), "ready.json")
	if err := os.Chmod(ready, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ready, []byte(`{"files":{}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(filepath.Dir(ready), "recovery.json")); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	q.s.Jobs["legacy-pause"] = &Job{ID: "legacy-pause", State: "paused", Attempt: 1, ReleaseConfirmed: true,
		Spec: Spec{Resumable: true, ModelSnapshots: map[string]ModelSnapshot{"weights": *linked.model}}}
	for _, fixture := range []struct {
		input SharedInput
		model ModelSnapshot
	}{
		{filtered, ModelSnapshot{Repo: filtered.model.Repo, Revision: filtered.model.Revision}},
		{otherRepo, ModelSnapshot{Repo: "fixture/alternative", Revision: otherRepo.model.Revision, Files: otherRepo.model.Files}},
	} {
		key := fixture.input.key()
		q.s.Jobs[key] = &Job{ID: key, State: "paused", Attempt: 1, ReleaseConfirmed: true,
			Spec:                   Spec{Resumable: true, ModelSnapshots: map[string]ModelSnapshot{"weights": fixture.model}},
			ResolvedModelSnapshots: map[string]string{"weights": key}}
	}
	q.mu.Unlock()
	tightenModelCache(t, w, incoming)

	_, _, err = w.acquireResolvedSnapshot(t.Context(), Job{ModelLimits: &ModelLimits{}}, incoming, "")
	var fault *runtimeError
	if !errors.As(err, &fault) || fault.diagnostic.Staging == nil || fault.diagnostic.Staging.Capacity != "model_snapshot_cache" {
		t.Fatalf("expected cache admission refusal, got %v", err)
	}
	if !strings.Contains(err.Error(), "reclaim_reclaimed_bytes=0") {
		t.Errorf("missing reclaim accounting in %v", err)
	}
	for _, check := range []struct {
		input  SharedInput
		reason string
	}{
		{reader, "local_use"}, {pinned, "durable_pin"}, {noRecovery, "recovery_unverified"}, {linked, "queue_reference"},
		{filtered, "queue_reference"}, {otherRepo, "queue_reference"},
	} {
		if !strings.Contains(fault.diagnostic.Staging.String(), check.input.key()+"="+check.reason) {
			t.Errorf("missing %s for %s in %v", check.reason, check.input.key(), err)
		}
		if _, err := os.Stat(filepath.Join(cache, check.input.key())); err != nil {
			t.Errorf("protected snapshot %s was removed: %v", check.input.key(), err)
		}
	}
}

func TestCacheAdmissionKeepsEntryBackedOnlyByQueue(t *testing.T) {
	w, q, input := modelReclaimFixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	_, ref := retentionUpload(t, w.Client, strings.Repeat("weights", 8192))
	stored := SharedInput{SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}
	s := spec("experiment")
	s.SharedInputs = map[string]SharedInput{"weights": stored}
	j := submit(t, q, s)
	if err := q.Cancel(j.ID); err != nil {
		t.Fatal(err)
	}
	// An old completed entry has only queue file-store provenance. The
	// cancelled job still retains the queue blob at the time of admission.
	stageModelForReclaim(t, w, stored)()
	incoming := input("incoming")
	tightenModelCache(t, w, incoming)
	_, release, err := w.acquireResolvedSnapshot(t.Context(), Job{ModelLimits: &ModelLimits{}}, incoming, "")
	if release != nil {
		release()
	}
	if err == nil || !strings.Contains(err.Error(), stored.key()+"="+reclaimRecovery) {
		t.Fatalf("expected queue-backed entry to block admission, got %v", err)
	}
	path := filepath.Join(w.modelSnapshots.cache.Root, stored.key(), "data")
	if err := verifyFile(t.Context(), path, ref); err != nil {
		t.Fatalf("queue-backed entry was lost: %v", err)
	}
}

func TestCacheAdmissionReportsEveryLocalBlocker(t *testing.T) {
	var evidence CacheReclaimEvidence
	for i := range reclaimExamples + 1 {
		evidence.record(fmt.Sprintf("%064x", i), 4096, false, cacheReclaimBlock(reclaimPin))
	}
	last := fmt.Sprintf("%064x", reclaimExamples)
	if !strings.Contains(evidence.String(), last+"="+reclaimPin) {
		t.Fatalf("local refusal omitted blocker %s", last)
	}
	status := safeCacheReclaim(&evidence)
	if len(status.Entries) != reclaimExamples || status.Skipped[reclaimPin].Entries != reclaimExamples+1 {
		t.Fatalf("expected bounded status with complete totals, got %+v", status)
	}
}

func TestQueueSweepReclaimsUnreferencedRetiredResidentCache(t *testing.T) {
	w, q, _ := modelReclaimFixture(t)
	w.CacheRoot = filepath.Join(w.StateDir, "model-cache")
	if err := PrepareStateRoots(w.CacheRoot); err != nil {
		t.Fatal(err)
	}
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	const data, orphanData = "resident weights", "unreferenced duplicate"
	_, kept := retentionUpload(t, w.Client, data)
	_, orphan := retentionUpload(t, w.Client, orphanData)
	s := spec("experiment")
	s.Files = FileManifest{"weights": kept}
	submit(t, q, s)
	old := w.Clock.Now().Add(-2 * testFileRetention)
	for _, ref := range []FileRef{kept, orphan} {
		if err := os.Chtimes(q.files.blob(ref), old, old); err != nil {
			t.Fatal(err)
		}
	}
	cached := "0123456789abcdef-" + kept.SHA256 + ".model"
	unreferenced := "0123456789abcdef-" + orphan.SHA256 + ".model"
	localOnly := "0123456789abcdef-" + digestBytes([]byte("only copy")) + ".model"
	mismatch := "0123456789abcdef-" + digestBytes([]byte("different bytes")) + ".model"
	sharedFixtureFile(t, w.CacheRoot, cached, data)
	sharedFixtureFile(t, w.CacheRoot, unreferenced, orphanData)
	sharedFixtureFile(t, w.CacheRoot, localOnly, "only copy")
	sharedFixtureFile(t, w.CacheRoot, mismatch, "unknown file")
	sharedFixtureFile(t, w.CacheRoot, "operator-file", data)
	install := t.TempDir()
	queue := ServiceConfig{Config: filepath.Join(install, "queue", "config.json"), HostID: "fixture", Queue: w.Client.URL}
	worker, err := json.Marshal(ServiceConfig{Role: "worker", HostID: queue.HostID, Queue: queue.Queue, ModelCache: w.CacheRoot})
	if err != nil {
		t.Fatal(err)
	}
	sharedFixtureFile(t, install, "worker/config.json", string(worker))
	q.retiredModelCache = colocatedModelCache(queue)
	if err := q.sweepFileStore(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{unreferenced, localOnly} {
		if _, err := os.Stat(filepath.Join(w.CacheRoot, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("unreferenced entry %s survived above the disk floor: %v", name, err)
		}
	}
	if _, err := os.Stat(q.files.blob(orphan)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("unreferenced queue copy survived queue sweep: %v", err)
	}
	if err := verifyFile(t.Context(), q.files.blob(kept), kept); err != nil {
		t.Errorf("kept queue copy after both sweeps: %v", err)
	}
	for _, name := range []string{cached, mismatch, "operator-file", FormatMarker} {
		if _, err := os.Stat(filepath.Join(w.CacheRoot, name)); err != nil {
			t.Errorf("sweep removed %s: %v", name, err)
		}
	}
	if err := w.Client.Call(t.Context(), "POST", "/api/workers/disk-demand", workerDiskDemandRequest{}, nil); err != nil {
		t.Fatalf("queue unavailable after sweep: %v", err)
	}
}

func TestQueueSweepFencesRetiredResidentReferenceChanges(t *testing.T) {
	for _, change := range []string{"accepted", "expired"} {
		t.Run(change, func(t *testing.T) {
			w, q, _ := modelReclaimFixture(t)
			root := filepath.Join(w.StateDir, "model-cache")
			if err := PrepareStateRoots(root); err != nil {
				t.Fatal(err)
			}
			if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
				t.Fatal(err)
			}
			const contents = "resident weights"
			_, ref := retentionUpload(t, w.Client, contents)
			name := "0123456789abcdef-" + ref.SHA256 + ".model"
			sharedFixtureFile(t, root, name, contents)
			s := spec("experiment")
			s.Files = FileManifest{"weights": ref}
			clock := w.Clock.(*fakeClock)
			blob := q.files.blob(ref)
			if change == "expired" {
				j := submit(t, q, s)
				if err := q.Cancel(j.ID); err != nil {
					t.Fatal(err)
				}
				old := clock.Now().Add(-2 * testFileRetention)
				if err := os.Chtimes(blob, old, old); err != nil {
					t.Fatal(err)
				}
				clock.Advance(testFileRetention - time.Second)
			}
			q.mu.RLock()
			kept, revision := q.keptFiles(), q.fileReferenceRevision
			q.mu.RUnlock()
			if kept[ref.SHA256] != (change == "expired") {
				t.Fatal("unexpected initial reference state")
			}
			if change == "expired" {
				clock.Advance(2 * time.Second)
				if err := q.Tick(); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(blob); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("queue blob did not expire: %v", err)
				}
			} else {
				// Commit a real reference after the negative verdict,
				// just as when the old HTTP response was buffered.
				submit(t, q, s)
			}
			if err := q.trimRetiredModelCache(t.Context(), root, kept, revision); err != nil {
				t.Fatal(err)
			}
			if err := verifyFile(t.Context(), filepath.Join(root, name), ref); err != nil {
				t.Fatalf("worker lost its resident copy: %v", err)
			}
		})
	}
}
