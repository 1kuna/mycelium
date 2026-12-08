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

func modelReclaimFixture(t *testing.T) (Worker, *Queue, func(string, int) SharedInput) {
	t.Helper()
	q, clock := fixture(t)
	server := httptest.NewServer((API{Queue: q, Token: "fixture"}).Handler())
	t.Cleanup(server.Close)
	probe := func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: 256 << 30, BlockBytes: 4096}, nil
	}
	w := Worker{Clock: clock, Client: Client{URL: server.URL, Token: "fixture"}, DiskProbe: probe,
		diskBudget: newWorkerDiskBudget(clock, probe), StateDir: t.TempDir()}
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
	return w, q, func(name string, size int) SharedInput {
		const revision = "1234567890123456789012345678901234567890"
		path := name + "/weights"
		ref := sharedFixtureFile(t, source, path, strings.Repeat(name, size/len(name)+1)[:size])
		model := &ModelSnapshot{Repo: "fixture/" + name, Revision: revision, Files: []string{"weights"}}
		return SharedInput{NAS: "snapshots/" + revision, Manifest: FileManifest{"weights": ref},
			sources: map[string]string{"weights": filepath.Join(source, path)}, model: model}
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

// setModelCacheHeadroom leaves headroom bytes above the disk floor. Free space
// follows the snapshot cache's own usage, so eviction makes room.
func setModelCacheHeadroom(t *testing.T, w Worker, headroom int64) {
	t.Helper()
	const total = 1 << 40
	cache := w.modelSnapshots
	base, err := cache.cache.DiskUsage()
	if err != nil {
		t.Fatal(err)
	}
	probe := func(string) (DiskReading, error) {
		used, err := cache.cache.DiskUsage()
		if err != nil {
			return DiskReading{}, err
		}
		free := int64(diskFreeFloor(total)) + headroom + base - used
		return DiskReading{Volume: "fixture", TotalBytes: total, FreeBytes: uint64(max(0, free)), BlockBytes: 4096}, nil
	}
	cache.diskProbe, w.diskBudget.probe = probe, probe
}

func TestModelCacheAdmissionWithRoom(t *testing.T) {
	w, q, input := modelReclaimFixture(t)
	resident, incoming := input("resident", 64<<10), input("incoming", 64<<10)
	t.Cleanup(stageModelForReclaim(t, w, resident))
	s := spec("experiment")
	s.ModelSnapshots = map[string]ModelSnapshot{"weights": *incoming.model}
	j := submit(t, q, s)
	m := machine("room", "fake")
	m.Capabilities = append(m.Capabilities, modelSnapshotsCapability, modelSnapshotResumeCapability)
	m.ModelSnapshotBytes = map[string]uint64{snapshotIdentity(*incoming.model): uint64(incoming.bytes())}
	m.DiskVolumes = []DiskVolume{{ID: "fixture", Roots: []string{"data", "file-cache"}, TotalBytes: 1 << 40, FreeBytes: 256 << 30, SampledAt: w.Clock.Now()}}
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

// Three GPU jobs pinned to one worker retried a storage refusal 12-16 times
// on a doubling timer while the queue never knew the snapshot sizes (#2829).
func TestModelCacheAdmissionWithRoomBackfillsAfterRefusal(t *testing.T) {
	w, q, input := modelReclaimFixture(t)
	resident, incoming := input("resident", 64<<10), input("incoming", 64<<10)
	release := stageModelForReclaim(t, w, resident)
	defer release()
	setModelCacheHeadroom(t, w, 8<<10)
	s := spec("deadline")
	s.Needs.Platform = Platform{Required: []string{"cuda"}}
	s.ModelSnapshots = map[string]ModelSnapshot{"weights": *incoming.model}
	head := submit(t, q, s)
	m := unifiedCUDAAdmissionMachine()
	m.Capabilities = append(m.Capabilities, modelSnapshotsCapability, modelSnapshotResumeCapability)
	m.DiskVolumes = []DiskVolume{{ID: "fixture", Roots: []string{"data", "file-cache"}, TotalBytes: 1 << 40, FreeBytes: 256 << 30, SampledAt: w.Clock.Now()}}
	offer := check(t, q, m, nil).Job
	if offer == nil || offer.ID != head.ID {
		t.Fatalf("expected first offer for the model job, got %+v", offer)
	}
	_, _, err := w.acquireResolvedSnapshot(t.Context(), *offer, incoming, "")
	var fault *runtimeError
	if !errors.As(err, &fault) || fault.diagnostic.Staging == nil || fault.diagnostic.Staging.Capacity != "model_snapshot_cache" ||
		!strings.Contains(fault.diagnostic.Staging.String(), resident.key()+"="+reclaimLocalUse) {
		t.Fatalf("expected a model cache refusal naming the held entry, got %v", err)
	}
	r := result(offer, false)
	r.Interrupted, r.ExecutionCause = true, &fault.diagnostic
	r.StagingTimings = &StagingTimings{ElapsedSeconds: 60}
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	refusal := job(t, q, head.ID).StagingRoomRefusal
	if refusal == nil || refusal.RequiredBytes == 0 || refusal.RequiredBytes != uint64(fault.diagnostic.Staging.RequiredBytes) {
		t.Fatalf("the queue did not keep the refused room: %+v", refusal)
	}
	clock := w.Clock.(*fakeClock)
	lower := spec("experiment")
	lower.Needs.Platform = s.Needs.Platform
	backfill := submit(t, q, lower)
	// No timer re-offers the refused job on the reading it was refused on.
	clock.Advance(time.Hour)
	got := check(t, q, m, nil).Job
	if got == nil || got.ID != backfill.ID {
		t.Fatalf("cache-blocked job kept the device idle, backfill hold: %+v", job(t, q, backfill.ID).Hold)
	}
	finish(t, q, got, true)
	// A newer reading without room for the refused bytes is still no room.
	m.DiskVolumes[0].FreeBytes = m.DiskVolumes[0].placementFloor() + refusal.RequiredBytes - 1
	m.DiskVolumes[0].SampledAt = clock.Now()
	for range 3 {
		clock.Advance(time.Hour)
		if got := check(t, q, m, nil).Job; got != nil {
			t.Fatalf("retried staging without room: %+v", got)
		}
	}
	q.mu.Lock()
	why := q.diskHeadroomReason(q.s.Jobs[head.ID], &m)
	q.mu.Unlock()
	if !strings.Contains(why, "room the refused staging still needed") {
		t.Fatalf("disk rule does not charge the refused room: %q", why)
	}
	release()
	setModelCacheHeadroom(t, w, 128<<10)
	m.DiskVolumes[0].FreeBytes, m.DiskVolumes[0].SampledAt = 256<<30, clock.Now()
	got = check(t, q, m, nil).Job
	if got == nil || got.ID != head.ID || got.Attempt != 2 {
		t.Fatalf("expected the model job to retry once room was measured, got %+v", got)
	}
	stageModelForReclaim(t, w, incoming)()
}

func TestModelCacheEvictsOnlyUnreferencedEntries(t *testing.T) {
	for _, tc := range []struct {
		name, state, reason                      string
		exact, pinned, reader, partial, trimOnly bool
	}{
		{name: "trim unreferenced", trimOnly: true},
		{name: "finished", state: "succeeded"},
		// Waiting work stages again when placed. Paused and queued references
		// once filled a 207 GB cache and refused every runnable job (#2467).
		{name: "queued partial", state: "queued", partial: true},
		{name: "released paused", state: "paused", exact: true},
		{name: "running with missing Hub", state: "running", exact: true, reason: reclaimReferenced},
		{name: "durable pin", pinned: true, reason: reclaimPin},
		{name: "active reader", state: "running", reader: true, reason: reclaimLocalUse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, q, input := modelReclaimFixture(t)
			resident, incoming := input("resident", 64<<10), input("incoming", 64<<10)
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
			if tc.trimOnly || tc.reason != "" {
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
			setModelCacheHeadroom(t, w, incoming.bytes()/2)
			_, release, err := w.acquireResolvedSnapshot(t.Context(), Job{ModelLimits: &ModelLimits{}}, incoming, "")
			if release != nil {
				release()
			}
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("unreferenced cache entry blocked admission: %v", err)
				}
				if _, err := os.Stat(filepath.Join(cache, entry)); !errors.Is(err, os.ErrNotExist) {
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
			if tc.exact {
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
