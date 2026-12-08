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
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/internal/jobfiles"
)

// One worker's disk sweep, through the real dev queue and worker: a succeeded
// attempt goes at once, failed attempts stay for their retention window until
// the disk is tight, the oldest failure goes first and only as much as the
// floor needs, a running attempt is never touched, and the window still ends
// on time. Interrupted input staging follows its attempt (#2602); a legacy
// staging folder without an attempt identity stays.
func TestDevDiskSweepReclaimsOnlyWhatNothingNeeds(t *testing.T) {
	const total, block, mib = uint64(4 << 30), uint64(64 << 20), uint64(1 << 20)
	floor := jobfiles.DiskFloor(total)
	target := floor + block
	var foreign atomic.Uint64
	d, root, state, _, probe := diskSweepDev(t, block, 96*mib, DefaultFileRetention, &foreign)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if err := d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	client := d.client
	run := func(name string, script string) *Job {
		t.Helper()
		s := spec("experiment")
		s.Name, s.Resumable, s.Needs.MemoryGB = name, false, 0.25
		s.Run.Command = []string{"sh", "-c", script}
		var j Job
		if err := client.Call(ctx, "POST", "/api/jobs", s, &j); err != nil {
			t.Fatal(err)
		}
		return &j
	}
	finish := func(j *Job, want string) *Job {
		t.Helper()
		done, err := client.Wait(ctx, j.ID)
		if err != nil {
			t.Fatal(err)
		}
		if done.State != want {
			t.Fatalf("%s finished %s, want %s: %s", j.Spec.Name, done.State, want, done.Reason)
		}
		return done
	}
	folder := func(j *Job, name string) string {
		return filepath.Join(state, "job-files", j.ID, name)
	}
	exists := func(path string) bool {
		_, err := os.Lstat(path)
		return err == nil
	}
	released := func(j *Job) bool {
		current, err := client.GetJob(ctx, j.ID)
		return err == nil && current.ReleaseConfirmed
	}
	write := func(n uint64) string {
		return "head -c " + strconv.FormatUint(n*mib, 10) + " /dev/urandom > \"$TMPDIR/blob\""
	}

	// A succeeded attempt's folder is reclaimed as soon as it is released.
	succeeded := finish(run("succeeded", write(1)), "succeeded")
	await(t, func() bool { return released(succeeded) && !exists(folder(succeeded, "1")) })

	// Two failures, oldest first, are kept by their retention window while
	// the disk has room.
	older := finish(run("older-failure", write(32)+"; exit 3"), "failed")
	await(t, func() bool { return released(older) })
	newer := finish(run("newer-failure", write(32)+"; exit 3"), "failed")
	await(t, func() bool { return released(newer) })
	staged, legacy := folder(older, jobfiles.InputStagePattern(1)+"777"), folder(older, ".inputs-legacy")
	for _, dir := range []string{staged, legacy} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "part"), make([]byte, 64<<10), 0600); err != nil {
			t.Fatal(err)
		}
	}
	quick := finish(run("quick", "true"), "succeeded")
	await(t, func() bool { return released(quick) && !exists(folder(quick, "1")) })
	if !exists(folder(older, "1")) || !exists(folder(newer, "1")) {
		t.Fatal("failed attempts' files were reclaimed inside their retention window with room on disk")
	}

	advance := func(seconds float64) {
		t.Helper()
		if err := client.Call(ctx, "POST", "/api/dev/clock/advance", map[string]float64{"seconds": seconds}, nil); err != nil {
			t.Fatal(err)
		}
	}
	// A running attempt fills the disk below the sweep's target. The next
	// minute's sweep reclaims the oldest failure, and only that.
	gate := filepath.Join(root, "finish-live")
	ready := filepath.Join(root, "live-ready")
	live := run("live", write(48)+"; touch "+ready+"; while [ ! -e "+gate+" ]; do sleep 0.05; done")
	await(t, func() bool { return exists(ready) })
	if free, _ := probe(state); free.FreeBytes >= target || free.FreeBytes <= floor {
		t.Fatalf("fixture free=%d not between floor=%d and target=%d", free.FreeBytes, floor, target)
	}
	advance(diskSweepInterval.Seconds() + 1)
	await(t, func() bool { return !exists(folder(older, "1")) })
	if !exists(folder(newer, "1")) {
		t.Fatal("sweep reclaimed the newer failure although the oldest freed enough")
	}
	current, err := client.GetJob(ctx, live.ID)
	if err != nil || current.State != "running" || !exists(folder(live, "1")) {
		t.Fatalf("running attempt disturbed: %+v %v", current, err)
	}
	if !exists(legacy) {
		t.Fatal("legacy staging without an attempt identity was reclaimed")
	}

	// The retention window still ends on time for what pressure left.
	advance(DefaultFileRetention.Seconds() + 60)
	await(t, func() bool { return !exists(folder(newer, "1")) && !exists(staged) })
	if !exists(folder(live, "1")) || !exists(legacy) {
		t.Fatal("retention expiry reclaimed a running attempt or unidentified staging")
	}
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	done := finish(live, "succeeded")
	await(t, func() bool { return released(done) && !exists(folder(done, "1")) })
}

func writeSweepFixtureFile(t *testing.T, dir, root string, job string, attempt string) string {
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

func checkSweepFile(t *testing.T, path string, want bool) {
	t.Helper()
	_, err := os.Stat(path)
	if want && err != nil || !want && !errors.Is(err, os.ErrNotExist) {
		t.Errorf("want exists=%v for %s, stat returned %v", want, path, err)
	}
}

const sweepBatchPath = "/api/workers/attempt-files/batch"

func addFailedSweepJob(q *Queue, id, project string, finish time.Time) {
	q.s.Jobs[id] = &Job{ID: id, State: "failed", Attempt: 1, Machine: "fixture", ReleaseConfirmed: true, FinishedAt: &finish, Spec: Spec{Project: project}}
}

func runSweepWithFreeSpace(t *testing.T, w Worker, dir string, free uint64, inventory bool) *workerDiskSweep {
	t.Helper()
	w.diskBudget = newWorkerDiskBudget(w.Clock, func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: free, BlockBytes: 4096}, nil
	})
	w.diskBudget.add(diskBudgetRoot{name: "data", path: dir})
	s := &workerDiskSweep{w: w}
	if !inventory {
		s.report.NextAt = w.Clock.Now().Add(time.Hour)
	}
	if err := s.run(t.Context(), dir, w.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	return s
}

// #2615 and #1923: pressure must respect custody, retention, and the measured shortfall.
// MY-69: retired model directories can still contain operator files and state markers.
func TestDiskSweep(t *testing.T) {
	t.Run("attempt-custody", func(t *testing.T) {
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
				old := writeSweepFixtureFile(t, dir, "job-files", j.ID, "1")
				checkpoint := writeSweepFixtureFile(t, dir, "local-checkpoints", j.ID, "1")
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
					return q.attemptFilesDispositionWithReleaseCheck(AttemptFilesRequest{Execution: Execution{ID: id, Attempt: attempt}, Machine: "fixture", Checkpoint: true}, nil, q.jobReleasePending), nil
				}
				c.batch = func(entries []Execution) ([]AttemptFilesDisposition, error) {
					var answers []AttemptFilesDisposition
					for _, e := range entries {
						answers = append(answers, q.attemptFilesDispositionWithReleaseCheck(AttemptFilesRequest{Execution: e, Machine: "fixture"}, nil, q.jobReleasePending))
					}
					if name == "late-release" {
						j.ReleaseConfirmed = true
					}
					if name == "resumed-next-attempt" {
						j.Attempt, j.State, j.ReleaseConfirmed = 2, "running", false
						owner()
						newest = writeSweepFixtureFile(t, dir, "job-files", j.ID, "2")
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
				checkSweepFile(t, old, true)
				checkSweepFile(t, checkpoint, true)
				if newest != "" {
					checkSweepFile(t, newest, true)
				}
				if name == "late-local-claim" || name == "resumed-next-attempt" {
					if len(c.retained) != 1 {
						t.Errorf("expected stale retention candidate, got %d", len(c.retained))
					}
				}
			})
		}
	})
	t.Run("store-pressure-and-staging", func(t *testing.T) {
		const total = uint64(1 << 40)
		const free = uint64(60 << 30)
		for _, name := range []string{"failed-scratch-above-floor", "active-cache-locks"} {
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				clock := &fakeClock{now: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)}
				b := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
					return DiskReading{Volume: "fixture", TotalBytes: total, FreeBytes: free, BlockBytes: 4096}, nil
				})
				if b.sweepTarget(DiskReading{Volume: "fixture", TotalBytes: total, FreeBytes: free, BlockBytes: 4096}) >= free {
					t.Fatal("fixture should be above floor")
				}
				until, finished := clock.Now().Add(24*time.Hour), clock.Now().Add(-48*time.Hour)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/api/workers/attempt-files/batch":
						_ = json.NewEncoder(w).Encode(AttemptFilesBatchReply{Dispositions: []AttemptFilesDisposition{{Reason: "file_retention", Until: &until, RetainedSince: &finished}}})
					case "/api/workers/cache-reference":
						_ = json.NewEncoder(w).Encode(cacheReferenceResponse{JobIDs: []string{}})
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
					// The queue store's refused write is a disk demand like any
					// other: with no cache left, a retained failure goes for it
					// (#2829: 110 GB of them sat beside a refused upload).
					path := writeSweepFixtureFile(t, dir, "job-files", "job", "1")
					if err := s.run(t.Context(), dir, clock.Now()); err != nil {
						t.Fatal(err)
					}
					checkSweepFile(t, path, false)
					return
				}
				// A co-located queue asks for bytes while other users hold real staging leases.
				key := strings.Repeat("a", 64)
				private := &FileCache{Root: filepath.Join(dir, "private")}
				shared := &SharedInputCache{cache: EnvironmentCache{Root: filepath.Join(dir, "shared"), Clock: clock}, Client: Client{URL: server.URL}, budget: b}
				env := &EnvironmentCache{Root: filepath.Join(dir, "env"), Clock: clock, references: func(context.Context, string) (cacheReferenceResponse, error) {
					return cacheReferenceResponse{}, nil
				}}
				b.add(diskBudgetRoot{name: "files", path: private.Root, candidates: private.budgetCandidates})
				b.add(diskBudgetRoot{name: "shared", path: shared.cache.Root, candidates: shared.budgetCandidates})
				b.add(diskBudgetRoot{name: "env", path: env.Root, candidates: env.budgetCandidates})
				for _, c := range []*EnvironmentCache{&shared.cache, env} {
					if err := c.initStorage(); err != nil {
						t.Fatal(err)
					}
					path := writeSweepFixtureFile(t, dir, filepath.Base(c.Root), key, "")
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
				checkSweepFile(t, active, true)
				checkSweepFile(t, cold, false)
				checkSweepFile(t, filepath.Join(shared.cache.Root, key, "ready.json"), true)
				checkSweepFile(t, filepath.Join(env.Root, key, "ready.json"), true)
			})
		}
	})
	t.Run("retired-environments", func(t *testing.T) {
		for _, retired := range []bool{false, true} {
			name := "ready-prefix"
			if retired {
				name = "retired-prefix"
			}
			t.Run(name, func(t *testing.T) {
				clock := &fakeClock{now: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)}
				cache := &EnvironmentCache{Root: t.TempDir(), Clock: clock, references: func(context.Context, string) (cacheReferenceResponse, error) {
					return cacheReferenceResponse{}, nil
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
				if retired {
					lease, err := cache.lock(t.Context(), key+".use", syscall.LOCK_SH)
					if err != nil {
						t.Fatal(err)
					}
					sweep()
					unlockEnvironment(lease)
					checkSweepFile(t, path, true)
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
				checkSweepFile(t, path, false)
				if entries, err := os.ReadDir(filepath.Join(cache.Root, ".Trash")); err != nil || len(entries) != 0 {
					t.Fatalf("retired environment remains after reclaim: %d entries, err=%v", len(entries), err)
				}
			})
		}
	})
	// #2829/#2843: a paused or superseded job never holds an environment, a
	// production-qualified extension's environment goes last even when it is
	// the oldest, and only an attempt using one right now keeps it. The
	// environment cache has no cap: a build admits whatever fits above the
	// disk floor (71.1 GB was refused by a 64 GiB cap with 150 GB free).
	t.Run("who-needs-it-next", func(t *testing.T) {
		q, clock := fixture(t)
		server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
		defer server.Close()
		w := Worker{Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
		cache := &EnvironmentCache{Root: t.TempDir(), Clock: clock, references: w.environmentUse}
		if err := cache.initStorage(); err != nil {
			t.Fatal(err)
		}
		keys := map[string]string{}
		for i, name := range []string{"production", "running", "queued", "superseded", "paused"} { // Oldest first.
			key := strings.Repeat(strconv.Itoa(i+1), 64)
			keys[name] = key
			path := filepath.Join(cache.Root, key)
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			ready := filepath.Join(path, "ready.json")
			if err := os.WriteFile(ready, []byte(`{"state":"ready","key":"`+key+`"}`), 0600); err != nil {
				t.Fatal(err)
			}
			at := clock.Now().Add(time.Duration(i-10) * time.Hour)
			if err := os.Chtimes(ready, at, at); err != nil {
				t.Fatal(err)
			}
		}
		job := func(id, state, key string) *Job {
			j := &Job{ID: id, State: state, Attempt: 1, ReleaseConfirmed: state != "running", Spec: spec("experiment"),
				EnvironmentRecipes: map[string]EnvironmentRecipe{"env": {Key: key}}}
			q.s.Jobs[id] = j
			return j
		}
		job("paused-for-weeks", "paused", keys["paused"])
		job("superseded", "queued", keys["superseded"])
		job("replacement", "queued", "").Spec.Supersedes = "superseded"
		job("waiting", "queued", keys["queued"])
		job("live", "running", keys["running"])
		e := Extension{Name: "naming", Version: "1", Variants: []ExtensionVariant{{Environments: map[string]EnvironmentRecipe{"env": {Key: keys["production"]}}}}}
		q.s.Extensions = map[string]Extension{"naming@1": e}
		q.s.ParityKinds = &parityKindStore{Projects: map[string]map[string][]ParityApproval{"customer": {"extension:naming": {{}}}}}
		set, err := cache.budgetCandidates(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		sortDiskCandidates(set.entries)
		ready := func(name string) bool {
			_, err := os.Stat(filepath.Join(cache.Root, keys[name], "ready.json"))
			return err == nil
		}
		for removed, want := range [][]string{{"superseded"}, {"superseded", "paused"}, {"superseded", "paused", "queued"}, {"superseded", "paused", "queued", "production"}} {
			gone := func() (bool, error) {
				n := 0
				for name := range keys {
					if !ready(name) {
						n++
					}
				}
				return n > removed, nil
			}
			if err := evictDiskCandidates(t.Context(), set.entries, gone, 0, true); err != nil {
				t.Fatal(err)
			}
			for name := range keys {
				if ready(name) == slices.Contains(want, name) {
					t.Fatalf("after %d evictions want %v gone, but %s ready=%v", removed+1, want, name, ready(name))
				}
			}
		}
		if err := evictDiskCandidates(t.Context(), set.entries, func() (bool, error) { return false, nil }, 0, true); err != nil || !ready("running") {
			t.Fatalf("a running attempt's environment was evicted: %v", err)
		}
		const total, free = uint64(1 << 40), uint64(150e9)
		budget := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
			return DiskReading{Volume: "fixture", TotalBytes: total, FreeBytes: free, BlockBytes: 4096}, nil
		})
		budget.add(diskBudgetRoot{name: "environments", path: cache.Root, candidates: cache.budgetCandidates})
		release, err := budget.reserve(t.Context(), cache.Root, 71_121_195_008, 0)
		if err != nil {
			t.Fatalf("a 71.1 GB build with 150 GB free was refused: %v", err)
		}
		release()
	})
	t.Run("dev-zero-retention-local-files", func(t *testing.T) {
		const total, block, mib = uint64(4 << 30), uint64(4096), uint64(1 << 20)
		target := jobfiles.DiskFloor(total) + block
		var foreign atomic.Uint64
		d, _, state, clock, _ := diskSweepDev(t, block, 128*mib, 0, &foreign)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		if err := d.WaitReady(ctx); err != nil {
			t.Fatal(err)
		}
		client := d.client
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
		checkSweepFile(t, folder, true)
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
		checkSweepFile(t, folder, true)
	})
	t.Run("bounded-relief", func(t *testing.T) {
		for _, whole := range []bool{false, true} {
			removed := map[string]bool{}
			candidate := func(name string, bytes uint64, bulk bool) diskBudgetCandidate {
				return diskBudgetCandidate{path: name, bytes: bytes, bulk: bulk, evict: func(context.Context) (bool, error) {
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
	})
	t.Run("oldest-failed-attempt", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			offset time.Duration
		}{
			{name: "worker-clock-behind", offset: -96 * time.Hour},
			{name: "worker-clock-ahead", offset: 96 * time.Hour},
		} {
			t.Run(tc.name, func(t *testing.T) {
				q, clock := fixture(t)
				q.fileRetention = 72 * time.Hour
				addFailedSweepJob(q, "older", "", clock.Now().Add(-2*time.Hour))
				addFailedSweepJob(q, "newer", "new", clock.Now().Add(-time.Hour))
				server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
				defer server.Close()
				w := Worker{Machine: Machine{ID: "fixture"}, Clock: &fakeClock{now: clock.Now().Add(tc.offset)}, Client: Client{URL: server.URL, Token: "wire-fixture"}}
				dir := t.TempDir()
				old := writeSweepFixtureFile(t, dir, "job-files", "older", "1")
				newer := writeSweepFixtureFile(t, dir, "job-files", "newer", "1")
				runSweepWithFreeSpace(t, w, dir, 60<<30, false)
				checkSweepFile(t, old, true)
				checkSweepFile(t, newer, true)
				runSweepWithFreeSpace(t, w, dir, cacheFreeFloor(1<<40), false)
				checkSweepFile(t, old, false)
				checkSweepFile(t, newer, true)
			})
		}
	})
	t.Run("next-attempt-after-qualification", func(t *testing.T) {
		q, clock := fixture(t)
		addFailedSweepJob(q, "job", "", clock.Now().Add(-time.Hour))
		server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
		defer server.Close()
		w := Worker{Machine: Machine{ID: "fixture"}, Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
		dir := t.TempDir()
		path := writeSweepFixtureFile(t, dir, "job-files", "job", "1")
		c, err := w.retainWorkerFiles(t.Context(), dir, clock.Now())
		if err != nil || len(c.retained) != 1 {
			t.Fatalf("expected one qualified attempt: %v %+v", err, c)
		}
		var j Job
		err = w.Client.Call(t.Context(), http.MethodPost, "/api/jobs/job/resume", ResumeJobRequest{}, &j)
		var status *HTTPError
		if !errors.As(err, &status) || status.Status != http.StatusConflict {
			t.Fatalf("failed attempt unexpectedly resumed via public API: %+v %v", j, err)
		}
		active := &Job{ID: "job", Attempt: 2, State: "running"}
		if err := saveWorkerJSON(dir, "state.json", workerState{Job: active, LaunchPending: true}); err != nil {
			t.Fatal(err)
		}
		next := writeSweepFixtureFile(t, dir, "job-files", "job", "2")
		if removed, err := c.retained[0].evict(t.Context()); err != nil || !removed {
			t.Fatalf("retired attempt should be distinct from new custody: %v %v", removed, err)
		}
		checkSweepFile(t, path, false)
		checkSweepFile(t, next, true)
		t.Log("public resume rejected the qualified terminal job; synthetic next-attempt custody protected attempt 2")
	})
	t.Run("cache-before-retained-failure", func(t *testing.T) {
		q, clock := fixture(t)
		addFailedSweepJob(q, "job", "", clock.Now().Add(-time.Hour))
		server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
		defer server.Close()
		dir := t.TempDir()
		path := writeSweepFixtureFile(t, dir, "job-files", "job", "1")
		w := Worker{Machine: Machine{ID: "fixture"}, Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
		const shortfall = 4096
		free := cacheFreeFloor(1 << 40)
		w.diskBudget = newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
			return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: free, BlockBytes: shortfall}, nil
		})
		cached := filepath.Join(dir, "rebuildable-cache")
		if err := os.WriteFile(cached, make([]byte, shortfall), 0600); err != nil {
			t.Fatal(err)
		}
		w.diskBudget.add(diskBudgetRoot{name: "data", path: dir, candidates: func(context.Context) (diskBudgetCandidateSet, error) {
			return diskBudgetCandidateSet{entries: []diskBudgetCandidate{{path: cached, bytes: shortfall, evict: func(context.Context) (bool, error) {
				if err := os.Remove(cached); err != nil {
					return false, err
				}
				free += shortfall
				return true, nil
			}}}}, nil
		}})
		s := &workerDiskSweep{w: w, report: WorkerHygieneCollection{NextAt: clock.Now().Add(time.Hour)}}
		if err := s.run(t.Context(), dir, clock.Now()); err != nil {
			t.Fatal(err)
		}
		if got := s.report.Scratch.ReclaimedBytes; got > shortfall {
			t.Errorf("floor removed %d retained bytes to cover a %d-byte shortfall at the fleet-floor boundary", got, shortfall)
		}
		checkSweepFile(t, path, true)
		checkSweepFile(t, cached, false)
	})
	t.Run("local-files-hold-under-pressure", func(t *testing.T) {
		q, clock := fixture(t)
		q.fileRetention = 72 * time.Hour
		finished := clock.Now().Add(-time.Hour)
		addFailedSweepJob(q, "job", "", finished)
		j := testJob(q, "job")
		j.Spec.Resumable, j.Spec.CheckpointPolicy = true, "local_files"
		server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
		defer server.Close()
		w := Worker{Machine: Machine{ID: "fixture"}, Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
		request := AttemptFilesBatchRequest{Machine: w.Machine.ID, Attempts: []Execution{{ID: j.ID, Attempt: j.Attempt}}}
		var reply AttemptFilesBatchReply
		if err := w.Client.Call(t.Context(), http.MethodPost, sweepBatchPath, request, &reply); err != nil {
			t.Fatal(err)
		}
		if len(reply.Dispositions) != 1 {
			t.Fatalf("expected one disposition, got %d", len(reply.Dispositions))
		}
		d := reply.Dispositions[0]
		if d.Reclaim || d.Reason != "file_retention" || d.Until == nil || !d.Until.Equal(finished.Add(72*time.Hour)) || d.RetainedSince != nil {
			t.Fatalf("expected a 72-hour hold without eviction authority, got %+v", d)
		}
		dir := t.TempDir()
		path := writeSweepFixtureFile(t, dir, "job-files", j.ID, "1")
		runSweepWithFreeSpace(t, w, dir, 30<<30, false)
		checkSweepFile(t, path, true)
	})
	t.Run("zero-hold-after-checkpoint-grace", func(t *testing.T) {
		q, clock := fixture(t)
		q.fileRetention = 0
		addFailedSweepJob(q, "job", "", clock.Now().Add(-q.expiryGrace()-time.Second))
		j := testJob(q, "job")
		j.Spec.Resumable, j.Spec.CheckpointPolicy = true, "local_files"
		server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
		defer server.Close()
		dir := t.TempDir()
		path := writeSweepFixtureFile(t, dir, "job-files", "job", "1")
		w := Worker{Machine: Machine{ID: "fixture"}, Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
		s := runSweepWithFreeSpace(t, w, dir, 60<<30, false)
		checkSweepFile(t, path, true)
		if s.report.Scratch.ReclaimedBytes != 0 {
			t.Fatalf("a zero hold expired at the checkpoint grace: %+v", s.report.Scratch)
		}
		// Below the floor too: a zero hold is never a pressure candidate.
		runSweepWithFreeSpace(t, w, dir, cacheFreeFloor(1<<40), false)
		checkSweepFile(t, path, true)
	})
	t.Run("unowned-legacy-cache-files", func(t *testing.T) {
		state := t.TempDir()
		cache := filepath.Join(state, "live-worker-storage")
		if err := PrepareStateRoots(cache); err != nil {
			t.Fatal(err)
		}
		foreign := filepath.Join(cache, "operator-kept.bin")
		stale := filepath.Join(cache, "0123456789abcdef-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.model")
		for _, path := range []string{foreign, stale} {
			if err := os.WriteFile(path, make([]byte, 8192), 0600); err != nil {
				t.Fatal(err)
			}
		}
		clock := &fakeClock{now: time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)}
		b := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
			return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: 20 << 30, BlockBytes: 4096}, nil
		})
		w := Worker{Clock: clock, Machine: Machine{ID: "fixture", GPU: "cpu"}, CacheRoot: cache, diskBudget: b}
		rt, err := startModels(w, state)
		if err != nil {
			t.Fatal(err)
		}
		defer rt.close()
		if err := b.free(t.Context(), "fixture", cache, evictionRequest{target: 40 << 30, whole: true}); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"operator-kept.bin", FormatMarker} {
			if _, err := os.Stat(filepath.Join(cache, name)); err != nil {
				t.Errorf("reclaim removed non-catalog entry %q: %v", name, err)
			}
		}
	})
	t.Run("legacy-cache-state-root", func(t *testing.T) {
		state := t.TempDir()
		cache := filepath.Join(state, "model-cache")
		marker := filepath.Join(cache, FormatMarker)
		clock := &fakeClock{now: time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)}
		b := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
			free := uint64(40<<30 - 4096)
			if _, err := os.Stat(marker); os.IsNotExist(err) {
				free += 4096
			}
			return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: free, BlockBytes: 4096}, nil
		})
		w := Worker{Clock: clock, Machine: Machine{ID: "fixture", GPU: "cpu"}, StateDir: state, diskBudget: b}
		roots, err := w.StateRoots()
		if err != nil {
			t.Fatal(err)
		}
		if err := PrepareStateRoots(roots...); err != nil {
			t.Fatal(err)
		}
		old := clock.Now().Add(-48 * time.Hour)
		if err := os.Chtimes(marker, old, old); err != nil {
			t.Fatal(err)
		}
		stale := filepath.Join(cache, "0123456789abcdef-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.model")
		if err := os.WriteFile(stale, make([]byte, 8192), 0600); err != nil {
			t.Fatal(err)
		}
		rt, err := startModels(w, state)
		if err != nil {
			t.Fatal(err)
		}
		defer rt.close()
		if err := b.free(t.Context(), "fixture", cache, evictionRequest{target: 40 << 30, whole: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(stale); err != nil {
			t.Fatalf("pressure removed a retired cache entry: %v", err)
		}
		if err := PrepareStateRoots(roots...); err != nil {
			t.Fatalf("normal worker startup refuses the swept cache: %v", err)
		}
	})
}

// Space is charged from local fixture files plus the simulated foreign bytes.
func diskSweepDev(t *testing.T, block, headroom uint64, retention time.Duration, foreign *atomic.Uint64) (*Dev, string, string, Clock, func(string) (DiskReading, error)) {
	t.Helper()
	root := t.TempDir()
	state := filepath.Join(root, "workers", "fake-1")
	const total = uint64(4 << 30)
	target := jobfiles.DiskFloor(total) + block
	foreign.Store(total - target - headroom)
	owned := func() uint64 {
		seen := map[uint64]bool{}
		var bytes uint64
		_ = filepath.WalkDir(state, func(_ string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if info, err := d.Info(); err == nil {
				if st, ok := info.Sys().(*syscall.Stat_t); ok && !seen[st.Ino] {
					seen[st.Ino] = true
					bytes += uint64(st.Blocks) * 512
				}
			}
			return nil
		})
		return bytes
	}
	probe := func(string) (DiskReading, error) {
		used := min(total, foreign.Load()+owned())
		return DiskReading{Volume: "sweep-fixture", TotalBytes: total, FreeBytes: total - used, BlockBytes: block}, nil
	}
	var clock Clock
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"), Checkpoints: filepath.Join(root, "checkpoints"),
		FileStore: filepath.Join(root, "file-store"), FileRetention: retention,
		Token: "dev-fixture", GPU: "fake", MemoryGB: 8, Workers: 1, Interval: 50 * time.Millisecond,
		configureWorker: func(w *Worker) {
			w.Clock, w.DiskProbe = clock, probe
		},
	}, func(q *Queue) { clock = q.clock })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d, root, state, clock, probe
}
