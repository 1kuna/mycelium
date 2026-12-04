package myce

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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
		diskBudget: newWorkerDiskBudget(clock, probe), CacheLimit: 1 << 20}
	if err := w.initFileTransfers(t.Context(), &workerStore{dir: t.TempDir()}); err != nil {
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

func TestModelCacheAdmissionReclaimsRefetchableSnapshot(t *testing.T) {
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
	q.mu.Lock()
	q.s.Jobs["queued"] = &Job{ID: "queued", State: "queued", Spec: Spec{ModelSnapshots: map[string]ModelSnapshot{"weights": *idle.model}}}
	q.s.Jobs["paused"] = &Job{ID: "paused", State: "paused", Attempt: 1, ReleaseConfirmed: true, Spec: Spec{
		Resumable: true, ModelSnapshots: map[string]ModelSnapshot{"weights": *idle.model}},
		ResolvedModelSnapshots: map[string]string{"weights": idle.key()}}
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
	hub := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/models/" + idle.model.Repo + "/revision/" + idle.model.Revision:
			ref := idle.Manifest["weights"]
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
	path, release, err := w.acquireModelSnapshot(t.Context(), Job{ModelLimits: &ModelLimits{}}, *idle.model, idle.key())
	if err != nil {
		t.Fatalf("resume from refetched model: %v", err)
	}
	defer release()
	if err := verifyFile(t.Context(), filepath.Join(path, "weights"), idle.Manifest["weights"]); err != nil {
		t.Fatal(err)
	}
}

func TestModelCacheAdmissionExplainsProtectedSnapshots(t *testing.T) {
	w, q, input := modelReclaimFixture(t)
	reader, pinned, noRecovery, linked, incoming := input("reader"), input("pinned"), input("unknown"), input("linked"), input("incoming")
	t.Cleanup(stageModelForReclaim(t, w, reader))
	stageModelForReclaim(t, w, pinned)()
	stageModelForReclaim(t, w, noRecovery)()
	stageModelForReclaim(t, w, linked)()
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
	} {
		if !strings.Contains(fault.diagnostic.Staging.String(), check.input.key()+"="+check.reason) {
			t.Errorf("missing %s for %s in %v", check.reason, check.input.key(), err)
		}
		if _, err := os.Stat(filepath.Join(cache, check.input.key())); err != nil {
			t.Errorf("protected snapshot %s was removed: %v", check.input.key(), err)
		}
	}
}

func TestWorkerSweepReclaimsVerifiedRetiredResidentCache(t *testing.T) {
	w, _, _ := modelReclaimFixture(t)
	w.StateDir = t.TempDir()
	w.CacheRoot = filepath.Join(w.StateDir, "model-cache")
	if err := PrepareStateRoots(w.CacheRoot); err != nil {
		t.Fatal(err)
	}
	const data = "resident weights"
	hash := digestBytes([]byte(data))
	cached := "0123456789abcdef-" + hash + ".model"
	unverified := "0123456789abcdef-" + digestBytes([]byte("only copy")) + ".model"
	sharedFixtureFile(t, w.CacheRoot, cached, data)
	sharedFixtureFile(t, w.CacheRoot, unverified, "only copy")
	sharedFixtureFile(t, w.CacheRoot, "operator-file", data)
	queue := w.Client
	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		if req.Method == "HEAD" && req.URL.Path == sharedInputBlobRecoveryPath &&
			req.URL.Query().Get("hash") == hash {
			res.WriteHeader(http.StatusNoContent)
			return
		}
		res.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	w.Client.URL = server.URL
	rt, err := startModels(w, w.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.close()
	sweep := workerDiskSweep{w: w, report: WorkerHygieneCollection{NextAt: w.Clock.Now().Add(time.Hour)}}
	if err := sweep.run(t.Context(), w.StateDir, w.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(w.CacheRoot, cached)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("verified retired resident copy was not reclaimed above the disk floor: %v", err)
	}
	for _, name := range []string{unverified, "operator-file", FormatMarker} {
		if _, err := os.Stat(filepath.Join(w.CacheRoot, name)); err != nil {
			t.Errorf("sweep removed %s: %v", name, err)
		}
	}
	if err := queue.Call(t.Context(), "POST", "/api/workers/disk-demand", workerDiskDemandRequest{}, nil); err != nil {
		t.Fatalf("queue unavailable after sweep: %v", err)
	}
}
