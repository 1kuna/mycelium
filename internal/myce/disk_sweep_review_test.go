package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func reviewScratch(t *testing.T, dir, root string, job string, attempt string) string {
	t.Helper()
	path := filepath.Join(dir, root, job, attempt, "data")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte{1}, 8192), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func reviewExists(t *testing.T, path string, want bool) {
	t.Helper()
	_, err := os.Stat(path)
	if want && err != nil || !want && !errors.Is(err, os.ErrNotExist) {
		t.Errorf("want exists=%v for %s, stat returned %v", want, path, err)
	}
}

func TestReviewSweepCustodyTransitions(t *testing.T) {
	for _, name := range []string{"late-release", "late-local-claim", "resumed-next-attempt", "checkpoint-upload", "zero-retention-ordinary", "zero-retention-local-files"} {
		t.Run(name, func(t *testing.T) {
			q, clock := fixture(t)
			dir := t.TempDir()
			finished := clock.Now().Add(-time.Hour)
			j := &Job{ID: "job", State: "failed", Attempt: 1, Machine: "fixture", Session: "session", ReleaseConfirmed: true, FinishedAt: &finished}
			if name == "late-release" {
				j.ReleaseConfirmed = false
			}
			if name == "checkpoint-upload" {
				j.State, j.ReleaseConfirmed, j.Spec.Resumable, j.Spec.CheckpointPolicy = "running", false, true, "local_files"
			}
			if strings.HasPrefix(name, "zero-retention") {
				q.fileRetention = 0
			}
			if name == "zero-retention-local-files" {
				j.Spec.Resumable, j.Spec.CheckpointPolicy = true, "local_files"
			}
			q.s.Jobs[j.ID] = j
			old := reviewScratch(t, dir, "job-files", j.ID, "1")
			checkpoint := reviewScratch(t, dir, "local-checkpoints", j.ID, "1")
			var newest string
			owner := func() {
				t.Helper()
				if err := saveWorkerJSON(dir, "state.json", workerState{Job: j, LaunchPending: true}); err != nil {
					t.Fatal(err)
				}
			}
			c := &attemptFilesCollector{ctx: t.Context(), dir: dir, mountPoints: func() ([]string, error) { return nil, nil },
				report: AttemptFilesCollection{Reasons: map[string]int64{}}}
			c.checkpoint = func(id string, attempt int) (AttemptFilesDisposition, error) {
				return q.attemptFilesDisposition(AttemptFilesRequest{Execution: Execution{ID: id, Attempt: attempt}, Machine: "fixture", Checkpoint: true}), nil
			}
			c.batch = func(entries []Execution) ([]AttemptFilesDisposition, error) {
				var answers []AttemptFilesDisposition
				for _, e := range entries {
					answers = append(answers, q.attemptFilesDisposition(AttemptFilesRequest{Execution: e, Machine: "fixture"}))
				}
				if name == "late-release" {
					j.ReleaseConfirmed = true
				}
				if name == "resumed-next-attempt" {
					j.Attempt, j.State, j.ReleaseConfirmed = 2, "running", false
					owner()
					newest = reviewScratch(t, dir, "job-files", j.ID, "2")
				}
				if name == "checkpoint-upload" {
					owner()
				}
				return answers, nil
			}
			if err := sweepWorkerFiles(dir, "", clock.Now(), 0, c, "job-files", "local-checkpoints"); err != nil {
				t.Fatal(err)
			}
			if name == "late-local-claim" {
				owner()
			}
			if err := evictDiskCandidates(t.Context(), c.retained, func() (bool, error) { return false, nil }, 16<<10, true); err != nil {
				t.Fatal(err)
			}
			// The resumed job's fresh disposition no longer grants attempt 1
			// (its release isn't recorded), so the revalidated delete skips it.
			reviewExists(t, old, true)
			reviewExists(t, checkpoint, true)
			if newest != "" {
				reviewExists(t, newest, true)
			}
			if name == "late-local-claim" || name == "resumed-next-attempt" {
				if len(c.retained) != 1 {
					t.Errorf("expected stale retention candidate, got %d", len(c.retained))
				}
			}
		})
	}
}

func TestReviewSweepStorePressureAndStaging(t *testing.T) {
	const total = uint64(1 << 40)
	const free = uint64(60 << 30)
	for _, name := range []string{"failed-scratch-above-floor", "active-cache-locks"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			clock := &fakeClock{now: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)}
			b := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
				return DiskReading{Volume: "fixture", TotalBytes: total, FreeBytes: free, BlockBytes: 4096}, nil
			})
			if b.sweepTarget(DiskReading{Volume: "fixture", TotalBytes: total, FreeBytes: free, BlockBytes: 4096}, 0) >= free {
				t.Fatal("fixture should be above floor")
			}
			until, finished := clock.Now().Add(24*time.Hour), clock.Now().Add(-48*time.Hour)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/workers/attempt-files/batch":
					_ = json.NewEncoder(w).Encode(AttemptFilesBatchReply{Dispositions: []AttemptFilesDisposition{{Reason: "file_retention", Until: &until, RetainedSince: &finished}}})
				case "/api/workers/disk-demand":
					if r.URL.Query().Get("compiler_volume") == "" {
						t.Error("file-store volume not identified")
					}
					_ = json.NewEncoder(w).Encode([]workerDiskDemand{{FileStore: &workerFileStorePressure{TargetFreeBytes: free + 16<<10, ShortfallBytes: 16 << 10}}})
				default:
					t.Errorf("unexpected fixture request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			b.add(diskBudgetRoot{name: "data", path: dir})
			s := workerDiskSweep{w: Worker{Clock: clock, Client: Client{URL: server.URL}, diskBudget: b,
				Machine:       Machine{ID: "fixture", Session: "session"},
				compilerCache: &workerCompilerCache{cache: EnvironmentCache{Root: dir}}}, report: WorkerHygieneCollection{NextAt: clock.Now().Add(time.Hour)}}
			if name == "failed-scratch-above-floor" {
				path := reviewScratch(t, dir, "job-files", "job", "1")
				if err := s.run(t.Context(), dir, clock.Now()); err != nil {
					t.Fatal(err)
				}
				reviewExists(t, path, true)
				return
			}
			// A co-located queue asks for bytes while other users hold real staging leases.
			key := strings.Repeat("a", 64)
			private := &FileCache{Root: filepath.Join(dir, "private")}
			shared := &SharedInputCache{cache: EnvironmentCache{Root: filepath.Join(dir, "shared"), Clock: clock}, Client: Client{URL: server.URL}, budget: b}
			env := &EnvironmentCache{Root: filepath.Join(dir, "env"), Clock: clock, references: func(context.Context, string) (bool, error) {
				t.Error("active environment bypassed its use lock")
				return false, nil
			}}
			b.add(diskBudgetRoot{name: "files", path: private.Root, candidates: private.budgetCandidates})
			b.add(diskBudgetRoot{name: "shared", path: shared.cache.Root, candidates: shared.budgetCandidates})
			b.add(diskBudgetRoot{name: "env", path: env.Root, candidates: env.budgetCandidates})
			for _, c := range []*EnvironmentCache{&shared.cache, env} {
				if err := c.initStorage(); err != nil {
					t.Fatal(err)
				}
				path := reviewScratch(t, dir, filepath.Base(c.Root), key, "")
				ready := filepath.Join(filepath.Dir(path), "ready.json")
				if err := os.Rename(path, ready); err != nil {
					t.Fatal(err)
				}
				at := clock.Now().Add(-48 * time.Hour)
				if err := os.Chtimes(ready, at, at); err != nil {
					t.Fatal(err)
				}
				lease, err := c.lock(t.Context(), key+".use", syscall.LOCK_SH)
				if err != nil {
					t.Fatal(err)
				}
				defer unlockEnvironment(lease)
			}
			locks, prefix, err := private.collectionLockPath()
			if err != nil {
				t.Fatal(err)
			}
			active := filepath.Join(private.Root, key)
			cold := filepath.Join(private.Root, strings.Repeat("b", 64))
			for _, path := range []string{active, cold} {
				if err := os.WriteFile(path, bytes.Repeat([]byte{1}, 8192), 0600); err != nil {
					t.Fatal(err)
				}
			}
			old := clock.Now().Add(-48 * time.Hour)
			if err := os.Chtimes(active, old, old); err != nil {
				t.Fatal(err)
			}
			entry, err := locks.lock(t.Context(), prefix+"-"+key, syscall.LOCK_EX)
			if err != nil {
				t.Fatal(err)
			}
			defer unlockEnvironment(entry)
			// Let the sweep inspect all candidates before taking the eligible cold blob.
			if err := s.run(t.Context(), dir, clock.Now()); err != nil {
				t.Fatal(err)
			}
			reviewExists(t, active, true)
			reviewExists(t, cold, false)
			reviewExists(t, filepath.Join(shared.cache.Root, key, "ready.json"), true)
			reviewExists(t, filepath.Join(env.Root, key, "ready.json"), true)
		})
	}
}

func TestSweepReclaimsRetiredEnvironments(t *testing.T) {
	for _, retired := range []bool{false, true} {
		name := "ready-prefix"
		if retired {
			name = "retired-prefix"
		}
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{now: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)}
			cache := &EnvironmentCache{Root: t.TempDir(), Clock: clock, references: func(context.Context, string) (bool, error) {
				return false, nil
			}}
			if err := cache.initStorage(); err != nil {
				t.Fatal(err)
			}
			key := strings.Repeat("a", 64)
			path := filepath.Join(cache.Root, key)
			ready := filepath.Join(path, "ready.json")
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(ready, []byte(`{"state":"ready","key":"`+key+`"}`), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, "payload"), bytes.Repeat([]byte{1}, 8192), 0600); err != nil {
				t.Fatal(err)
			}
			now := clock.Now()
			if err := os.Chtimes(ready, now, now); err != nil {
				t.Fatal(err)
			}
			if retired {
				var err error
				path, err = cache.retire(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			const total, target = uint64(1 << 40), uint64(40 << 30)
			probe := func(string) (DiskReading, error) {
				used, err := cache.DiskUsage()
				return DiskReading{Volume: "fixture", TotalBytes: total, FreeBytes: target - uint64(used), BlockBytes: 4096}, err
			}
			budget := newWorkerDiskBudget(clock, probe)
			budget.add(diskBudgetRoot{name: "environments", path: cache.Root, candidates: cache.budgetCandidates})
			sweep := func() {
				t.Helper()
				if err := budget.free(t.Context(), "fixture", cache.Root, evictionRequest{target: target, whole: true}); err != nil {
					t.Fatal(err)
				}
			}
			sweep()
			reviewExists(t, path, true)
			clock.Advance(environmentRecentWindow)
			if retired {
				lease, err := cache.lock(t.Context(), key+".use", syscall.LOCK_SH)
				if err != nil {
					t.Fatal(err)
				}
				sweep()
				unlockEnvironment(lease)
				reviewExists(t, path, true)
				clock.Advance(diskSweepInterval)
			}
			before, err := probe(cache.Root)
			if err != nil {
				t.Fatal(err)
			}
			sweep()
			after, err := probe(cache.Root)
			if err != nil || after.FreeBytes <= before.FreeBytes {
				t.Fatalf("pressure sweep did not reclaim environment blocks: free before=%d after=%d err=%v", before.FreeBytes, after.FreeBytes, err)
			}
			reviewExists(t, path, false)
			if entries, err := os.ReadDir(filepath.Join(cache.Root, ".Trash")); err != nil || len(entries) != 0 {
				t.Fatalf("retired environment remains after reclaim: %d entries, err=%v", len(entries), err)
			}
		})
	}
}

func TestReviewSweepDevZeroRetentionLocalFiles(t *testing.T) {
	root := t.TempDir()
	state := filepath.Join(root, "workers", "fake-1")
	const total, block, mib = uint64(4 << 30), uint64(4096), uint64(1 << 20)
	target := cacheFreeFloor(total) + block
	var foreign atomic.Uint64
	foreign.Store(total - target - 128*mib)
	probe := func(string) (DiskReading, error) {
		var used uint64
		seen := map[uint64]bool{}
		_ = filepath.WalkDir(state, func(_ string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if info, err := d.Info(); err == nil {
				if st, ok := info.Sys().(*syscall.Stat_t); ok && !seen[st.Ino] {
					seen[st.Ino] = true
					used += uint64(st.Blocks) * 512
				}
			}
			return nil
		})
		return DiskReading{Volume: "zero-retention-fixture", TotalBytes: total, FreeBytes: total - min(total, foreign.Load()+used), BlockBytes: block}, nil
	}
	var clock Clock
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"), Checkpoints: filepath.Join(root, "checkpoints"),
		FileStore: filepath.Join(root, "file-store"), FileRetention: 0, Token: "dev-fixture", GPU: "fake", MemoryGB: 8,
		Workers: 1, Interval: 50 * time.Millisecond, EnvironmentCacheLimit: 1 << 30,
		configureWorker: func(w *Worker) { w.Clock, w.DiskProbe = clock, probe },
	}, func(q *Queue) { clock = q.clock })
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err = d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	client := d.Client()
	run := func(name string, resumable bool, command string) Job {
		t.Helper()
		s := spec("experiment")
		s.Name, s.Resumable, s.Needs.MemoryGB = name, resumable, 0.25
		if resumable {
			s.Advanced = &Advanced{CheckpointPolicy: "local_files"}
		}
		s.Run.Command = []string{"sh", "-c", command}
		var j Job
		if err := client.Call(ctx, "POST", "/api/jobs", s, &j); err != nil {
			t.Fatal(err)
		}
		done, err := client.Wait(ctx, j.ID)
		if err != nil {
			t.Fatal(err)
		}
		return *done
	}
	j := run("zero-hold", true, "head -c 33554432 /dev/urandom > \"$TMPDIR/unique\"; exit 3")
	if j.State != "failed" {
		t.Fatalf("want actual command failure, got %s: %s", j.State, j.Reason)
	}
	folder := filepath.Join(state, "job-files", j.ID, "1")
	await(t, func() bool { current, err := client.GetJob(ctx, j.ID); return err == nil && current.ReleaseConfirmed })
	reviewExists(t, folder, true)
	// Put the fixture below the target and let the one-minute sweep run.
	foreign.Store(total - target - 16*mib)
	before := clock.Now()
	if err := client.Call(ctx, "POST", "/api/dev/clock/advance", map[string]float64{"seconds": 61}, nil); err != nil {
		t.Fatal(err)
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
observed:
	for {
		var r struct {
			Volumes []DiskBudgetVolume `json:"volumes"`
		}
		data, err := os.ReadFile(filepath.Join(state, "disk-inventory.json"))
		if err == nil && json.Unmarshal(data, &r) == nil {
			for _, v := range r.Volumes {
				if v.At.After(before) {
					t.Logf("pressure sweep reclaimed %d bytes", v.ReclaimedBytes)
					break observed
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("did not observe completed periodic sweep")
		case <-tick.C:
		}
	}
	reviewExists(t, folder, true)
}

func TestReviewSweepOldestFailedAttempt(t *testing.T) {
	q, clock := fixture(t)
	q.fileRetention = 72 * time.Hour
	dir := t.TempDir()
	older, newer := clock.Now().Add(-2*time.Hour), clock.Now().Add(-time.Hour)
	q.s.Policies = map[string]ProjectPolicy{"short": {FileRetention: "2h"}}
	q.s.Jobs["older"] = &Job{ID: "older", State: "failed", Attempt: 1, Machine: "fixture", ReleaseConfirmed: true, FinishedAt: &older}
	q.s.Jobs["newer"] = &Job{ID: "newer", State: "failed", Attempt: 1, Machine: "fixture", ReleaseConfirmed: true, FinishedAt: &newer, Spec: Spec{Project: "short"}}
	olderPath := reviewScratch(t, dir, "job-files", "older", "1")
	newerPath := reviewScratch(t, dir, "job-files", "newer", "1")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req AttemptFilesBatchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		var replies []AttemptFilesDisposition
		for _, e := range req.Attempts {
			replies = append(replies, q.attemptFilesDisposition(AttemptFilesRequest{Execution: e, Machine: req.Machine}))
		}
		_ = json.NewEncoder(w).Encode(AttemptFilesBatchReply{Dispositions: replies})
	}))
	defer server.Close()
	w := Worker{Client: Client{URL: server.URL}, Machine: Machine{ID: "fixture"}}
	c, err := w.retainWorkerFiles(t.Context(), dir, clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(c.retained) != 2 {
		t.Fatalf("want two eligible failures, got %d", len(c.retained))
	}
	if err := evictDiskCandidates(t.Context(), c.retained, func() (bool, error) { return false, nil }, 4096, true); err != nil {
		t.Fatal(err)
	}
	reviewExists(t, olderPath, false)
	reviewExists(t, newerPath, true)
}

func TestReviewSweepSharedPinAndReferences(t *testing.T) {
	dir := t.TempDir()
	clock := RealClock{}
	nas := filepath.Join(dir, "nas")
	cache := filepath.Join(dir, "cache")
	if err := os.Mkdir(nas, 0700); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{7}, 8192)
	input := SharedInput{NAS: "blob", SHA256: digestBytes(data), SizeBytes: int64(len(data))}
	if err := os.WriteFile(filepath.Join(nas, "blob"), data, 0600); err != nil {
		t.Fatal(err)
	}
	var refs atomic.Bool
	refs.Store(true)
	var queries atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/workers/cache-reference" {
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		queries.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]bool{"referenced": refs.Load()})
	}))
	defer server.Close()
	c := &SharedInputCache{cache: EnvironmentCache{Root: cache, Clock: clock}, Client: Client{URL: server.URL}, budget: &workerDiskBudget{}}
	if err := c.cache.initStorage(); err != nil {
		t.Fatal(err)
	}
	key := input.key()
	entry := filepath.Join(cache, key)
	if err := os.Mkdir(entry, 0700); err != nil {
		t.Fatal(err)
	}
	if err := saveWorkerJSON(entry, "ready.json", sharedEntry{Recovery: &sharedRecoverySource{Input: input, Root: nas}}); err != nil {
		t.Fatal(err)
	}
	set, err := c.budgetCandidates(t.Context())
	if err != nil || len(set.entries) != 1 {
		t.Fatalf("candidates: %v %v", len(set.entries), err)
	}
	evict := func(block error) {
		t.Helper()
		got, err := set.entries[0].evict(t.Context(), pressureEviction)
		if !errors.Is(err, block) || got != (block == nil) {
			t.Fatalf("removed %v, error %v, expected protection %v", got, err, block)
		}
	}
	lease, err := c.cache.lock(t.Context(), key+".use", syscall.LOCK_SH)
	if err != nil {
		t.Fatal(err)
	}
	evict(cacheReclaimBlock(reclaimLocalUse))
	unlockEnvironment(lease)
	if queries.Load() != 0 {
		t.Fatal("reached queue while local lease held")
	}
	owner := &workerStore{dir: dir}
	unpin, err := owner.pinSharedInput(c.cache.Root, key)
	if err != nil {
		t.Fatal(err)
	}
	evict(cacheReclaimBlock(reclaimPin))
	unpin()
	if queries.Load() != 0 {
		t.Fatal("reached queue while durable pin held")
	}
	evict(cacheReclaimBlock(reclaimReferenced))
	if queries.Load() != 1 {
		t.Fatal("did not reach queue reference fence")
	}
	refs.Store(false)
	// Even an unreferenced cache entry is preserved if the independent bytes
	// are absent. Restore them to prove the same fixture can actually evict.
	if err := os.Rename(filepath.Join(nas, "blob"), filepath.Join(nas, "renamed")); err != nil {
		t.Fatal(err)
	}
	removed, err := set.entries[0].evict(t.Context(), pressureEviction)
	if removed || !errors.Is(err, errSharedRecoveryUnverified) {
		t.Fatalf("removed without independent bytes: %v %v", removed, err)
	}
	if err := os.Rename(filepath.Join(nas, "renamed"), filepath.Join(nas, "blob")); err != nil {
		t.Fatal(err)
	}
	evict(nil)
	reviewExists(t, entry, false)
	reviewExists(t, filepath.Join(nas, "blob"), true)
}

// Queue-store relief removes at most its measured shortfall: no entry larger
// than what remains and no unsized package-cache prune (#1923). The floor
// sweep may let a whole entry supply its final increment.
func TestSweepBoundedReliefStaysWithinShortfall(t *testing.T) {
	for _, whole := range []bool{false, true} {
		removed := map[string]bool{}
		candidate := func(name string, bytes uint64, bulk bool) diskBudgetCandidate {
			return diskBudgetCandidate{path: name, bytes: bytes, bulk: bulk, evict: func(context.Context, diskCacheEviction) (bool, error) {
				removed[name] = true
				return true, nil
			}}
		}
		candidates := []diskBudgetCandidate{candidate("packages", 0, true), candidate("large", 1<<20, false), candidate("small", 4096, false)}
		if err := evictDiskCandidates(t.Context(), candidates, func() (bool, error) { return false, nil }, 8192, whole); err != nil {
			t.Fatal(err)
		}
		if removed["packages"] || removed["large"] != whole || !removed["small"] && !whole {
			t.Errorf("whole=%v removed %v", whole, removed)
		}
	}
}
