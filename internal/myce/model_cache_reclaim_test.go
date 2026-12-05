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

func TestModelCacheEvictsOnlyUnreferencedEntries(t *testing.T) {
	for _, tc := range []struct {
		name, state, reason                      string
		exact, pinned, reader, partial, trimOnly bool
	}{
		{name: "unreferenced"},
		{name: "trim unreferenced", trimOnly: true},
		{name: "finished", state: "succeeded"},
		{name: "queued", state: "queued", reason: reclaimReferenced},
		{name: "queued partial", state: "queued", partial: true, reason: reclaimReferenced},
		{name: "running", state: "running", exact: true, reason: reclaimReferenced},
		{name: "released paused with missing Hub", state: "paused", exact: true, reason: reclaimReferenced},
		{name: "legacy paused", state: "paused", reason: reclaimReferenced},
		{name: "durable pin", pinned: true, reason: reclaimPin},
		{name: "active reader", state: "running", reader: true, reason: reclaimLocalUse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, q, input := modelReclaimFixture(t)
			resident, incoming := input("resident"), input("incoming")
			const weights = "weights"
			ref := resident.Manifest[weights]
			var missing atomic.Bool
			var hubCalls atomic.Int32
			hub := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
				hubCalls.Add(1)
				if missing.Load() {
					http.NotFound(res, req)
					return
				}
				switch req.URL.Path {
				case "/api/models/" + resident.model.Repo + "/revision/" + resident.model.Revision:
					_ = json.NewEncoder(res).Encode(map[string]any{"sha": resident.model.Revision, "siblings": []any{
						map[string]any{"rfilename": weights, "lfs": map[string]any{"sha256": ref.SHA256, "size": ref.SizeBytes}},
					}})
				case "/" + resident.model.Repo + "/resolve/" + resident.model.Revision + "/weights":
					http.ServeFile(res, req, resident.sources[weights])
				default:
					http.NotFound(res, req)
				}
			}))
			defer hub.Close()
			w.ModelHubURL = hub.URL
			j := Job{ID: ID(), State: tc.state, Attempt: 1, ReleaseConfirmed: tc.state != "running",
				ModelLimits: &ModelLimits{}, Spec: Spec{Resumable: true, ModelSnapshots: map[string]ModelSnapshot{weights: *resident.model}}}
			_, initial, err := w.acquireModelSnapshots(t.Context(), j)
			if err != nil || hubCalls.Load() != 2 {
				t.Fatalf("stage snapshot from the Hub (%d calls): %v", hubCalls.Load(), err)
			}
			missing.Store(true)
			if tc.reader {
				defer initial[0]()
			} else {
				initial[0]()
			}
			key := resident.key()
			if tc.exact {
				j.ResolvedModelSnapshots = map[string]string{weights: key}
				if tc.state == "running" {
					// An exact reference keeps the bytes even across declarations.
					j.Spec.ModelSnapshots[weights] = ModelSnapshot{Repo: "fixture/alias", Revision: resident.model.Revision}
				}
			}
			if tc.state != "" {
				q.mu.Lock()
				q.s.Jobs[j.ID] = &j
				q.mu.Unlock()
			}
			cache := w.modelSnapshots.cache.Root
			entry := key
			if tc.partial {
				entry = identityHash("input-stage:"+key) + ".partial"
				if err := os.Rename(filepath.Join(cache, key), filepath.Join(cache, entry)); err != nil {
					t.Fatal(err)
				}
			}
			if tc.pinned {
				owner := workerStore{dir: t.TempDir(), state: workerState{Job: &j}}
				unpin, err := owner.pinSharedInput(cache, key)
				if err != nil {
					t.Fatal(err)
				}
				defer unpin()
			}
			if tc.trimOnly || tc.reason != "" && !(tc.state == "paused" && tc.exact) {
				set, err := w.modelSnapshots.budgetCandidates(t.Context())
				if err != nil || len(set.entries) != 1 {
					t.Fatalf("trim candidates: %d, %v", len(set.entries), err)
				}
				removed, err := set.entries[0].evict(t.Context(), pressureEviction)
				var want error
				if tc.reason != "" {
					want = cacheReclaimBlock(tc.reason)
				}
				if removed != tc.trimOnly || !errors.Is(err, want) {
					t.Fatalf("trim removed %t, got %v, want %v", removed, err, want)
				}
				if tc.trimOnly {
					if _, err := os.Stat(filepath.Join(cache, key)); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("unreferenced entry survived trim: %v", err)
					}
					return
				}
			}
			tightenModelCache(t, w, incoming)
			_, release, err := w.acquireResolvedSnapshot(t.Context(), Job{ModelLimits: &ModelLimits{}}, incoming, "")
			if release != nil {
				release()
			}
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("unreferenced cache entry blocked admission: %v", err)
				}
				if _, err := os.Stat(filepath.Join(cache, key)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unreferenced entry survived admission: %v", err)
				}
				return
			}
			var fault *runtimeError
			if !errors.As(err, &fault) || fault.diagnostic.Staging == nil || fault.diagnostic.Staging.Capacity != "model_snapshot_cache" {
				t.Fatalf("expected cache admission refusal, got %v", err)
			}
			detail := fault.diagnostic.Staging.String()
			if !strings.Contains(detail, entry+"="+tc.reason) || !strings.Contains(detail, "[jobs="+j.ID+"]") {
				t.Fatalf("refusal omitted the entry or owning job: %s", detail)
			}
			if err := verifyFile(t.Context(), filepath.Join(cache, entry, "data", weights), ref); err != nil {
				t.Fatalf("referenced snapshot was lost: %v", err)
			}
			if tc.state == "paused" && tc.exact {
				result, header := cacheReclaimCompletion(Result{ExecutionCause: &fault.diagnostic})
				attachCacheReclaimCompletion(&result, string(header))
				if detail := result.ExecutionCause.Staging.String(); !strings.Contains(detail, entry+"="+tc.reason) || !strings.Contains(detail, "[jobs="+j.ID+"]") {
					t.Fatalf("completion omitted the blocker: %s", detail)
				}
				paths, releases, err := w.acquireModelSnapshots(t.Context(), j)
				if err != nil {
					t.Fatalf("resume exact manifest with Hub unavailable: %v", err)
				}
				defer releases[0]()
				if err := verifyFile(t.Context(), filepath.Join(paths["MYCE_MODEL_WEIGHTS"], weights), ref); err != nil {
					t.Fatal(err)
				}
			}
			if got := hubCalls.Load(); got != 2 {
				t.Fatalf("eviction or cached resume asked the Hub: %d calls", got)
			}
		})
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
