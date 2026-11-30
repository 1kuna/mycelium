package myce

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func cacheBudgetFixtureFile(t *testing.T, path string, data []byte, at time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerCacheBudgetAboveFloorAndPins(t *testing.T) {
	q, clock := fixture(t)
	ctx := t.Context()
	root := t.TempDir()
	const cacheLimit = 256 << 10
	const total = 200 << 30
	disk := DiskReading{Volume: "dev", TotalBytes: total, FreeBytes: 100 << 30, BlockBytes: 4096}
	b := newWorkerDiskBudget(clock, func(string) (DiskReading, error) { return disk, nil })
	b.inventoryDir = root
	w := Worker{Clock: clock, Client: retentionClient(t, q), FileCacheLimit: cacheLimit, Machine: Machine{SharedHost: &SharedHostProfile{}}}
	if got := (Worker{}).cacheShare().limit(total); got != cacheFreeFloor(total) {
		t.Fatalf("dedicated limit=%d", got)
	}
	w.Machine.CapabilityProfile = &CapabilityProfile{LogicalCPUs: 8}
	w.Machine.CPUBudgetCores = 2
	auto := w
	auto.FileCacheLimit = 0
	if got := auto.cacheShare().limit(total); got != cacheFreeFloor(total)/4 {
		t.Fatalf("shared auto limit=%d", got)
	}
	files := &FileCache{Root: filepath.Join(root, "files"), Client: w.Client, Clock: clock}
	env := &EnvironmentCache{Root: filepath.Join(root, "env"), Clock: clock, references: w.environmentReferenced}
	compiler := &workerCompilerCache{cache: EnvironmentCache{Root: filepath.Join(root, "compiler"), Clock: clock}}
	if err := PrepareStateRoots(files.Root); err != nil {
		t.Fatal(err)
	}
	if err := env.initStorage(); err != nil {
		t.Fatal(err)
	}
	if err := compiler.cache.initStorage(); err != nil {
		t.Fatal(err)
	}
	b.add(diskBudgetRoot{name: "files", path: files.Root, candidates: files.budgetCandidates, cacheFloor: true})
	b.add(diskBudgetRoot{name: "environments", path: env.Root, candidates: env.budgetCandidates, cacheFloor: true})
	b.add(diskBudgetRoot{name: "compiler", path: compiler.cache.Root, candidates: compiler.budgetCandidates, cacheFloor: true})

	big := []byte(strings.Repeat("fixture output\n", cacheLimit/15))
	fileVictim := filepath.Join(files.Root, digestBytes(big))
	cacheBudgetFixtureFile(t, fileVictim, big, clock.Now().Add(-3*time.Hour))
	retryPath, retryRef := retentionUpload(t, w.Client, "queued retry input")
	s := spec("experiment")
	s.Files = FileManifest{"input": retryRef}
	retry := submit(t, q, s)
	if err := q.update(func() error {
		q.touchJob(retry.ID).Attempt = 2
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	filePin := filepath.Join(files.Root, retryRef.SHA256)
	retryData, err := os.ReadFile(retryPath)
	if err != nil {
		t.Fatal(err)
	}
	cacheBudgetFixtureFile(t, filePin, retryData, clock.Now().Add(-4*time.Hour))

	envVictim := filepath.Join(env.Root, pruneFixture(t, env, 1, 2*time.Hour))
	cacheBudgetFixtureFile(t, filepath.Join(envVictim, "payload"), big, clock.Now())
	envRunning := pruneFixture(t, env, 2, 3*time.Hour)
	envPreparing := pruneFixture(t, env, 3, 4*time.Hour)
	envCustody := pruneFixture(t, env, 4, 5*time.Hour)
	cacheBudgetFixtureFile(t, filepath.Join(env.Root, "pins", envCustody, "receipt"), nil, clock.Now())
	for _, key := range []string{envRunning + ".use", envPreparing + ".build"} {
		lock, err := env.lock(ctx, key, syscall.LOCK_SH)
		if err != nil {
			t.Fatal(err)
		}
		defer unlockEnvironment(lock)
	}
	compilerKey := identityHash("go-build")
	compilerVictim := filepath.Join(compiler.cache.Root, compilerKey, "aa", strings.Repeat("a", 64)+"-a")
	cacheBudgetFixtureFile(t, compilerVictim, big, clock.Now().Add(-2*time.Hour))
	compilerOwner := &workerStore{dir: root}
	unpin, err := compilerOwner.pinSharedInput(compiler.cache.Root, compilerKey)
	if err != nil {
		t.Fatal(err)
	}
	defer unpin()

	readUsage := func() workerCacheUsage {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(root, "cache-budget.json"))
		if err != nil {
			t.Fatal(err)
		}
		var report []workerCacheUsage
		if err := json.Unmarshal(data, &report); err != nil || len(report) != 1 {
			t.Fatalf("cache budget report: %+v, %v", report, err)
		}
		return report[0]
	}
	b.collectCacheBudget(ctx, w.cacheShare())
	first := readUsage()
	if first.LimitBytes != cacheLimit || first.AllocatedBytes <= first.LimitBytes || first.ReclaimedBytes < 2*cacheLimit || first.ProtectedBytes == 0 {
		t.Fatalf("unexpected above-floor budget status with pins: %+v", first)
	}
	for _, path := range []string{filePin, compilerVictim, filepath.Join(env.Root, envRunning), filepath.Join(env.Root, envPreparing), filepath.Join(env.Root, envCustody)} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("lost pinned or hot entry %s: %v", filepath.Base(path), err)
		}
	}
	for _, path := range []string{fileVictim, envVictim} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("idle entry not trimmed %s: %v", filepath.Base(path), err)
		}
	}
	unpin()
	clock.Advance(time.Minute)
	b.collectCacheBudget(ctx, w.cacheShare())
	second := readUsage()
	if second.AllocatedBytes > second.LimitBytes || second.ReclaimedBytes < cacheLimit || !second.At.After(first.At) {
		t.Fatalf("idle compiler entry did not satisfy the budget: %+v", second)
	}
	var hot, cold string
	for label, dest := range map[string]*string{"cold": &cold, "hot": &hot} {
		data := []byte(strings.Repeat(label, 48<<10))
		*dest = filepath.Join(files.Root, digestBytes(data))
		cacheBudgetFixtureFile(t, *dest, data, clock.Now())
		clock.Advance(time.Minute)
	}
	at := clock.Now().Add(-time.Hour)
	if err := os.Chtimes(cold, at, at); err != nil {
		t.Fatal(err)
	}
	b.collectCacheBudget(ctx, w.cacheShare())
	if _, err := os.Stat(cold); !os.IsNotExist(err) {
		t.Fatalf("oldest file survived: %v", err)
	}
	if _, err := os.Stat(hot); err != nil {
		t.Fatalf("more recently used file was evicted: %v", err)
	}
}

func TestDevWorkerCacheBudgetTrimsGrowingCache(t *testing.T) {
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const limit = 256 << 10
	const total = 200 << 30
	const free = 100 << 30
	profile := &SharedHostProfile{InteractiveReserveGB: .125}
	clock := &devClock{}
	var stateDir string
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Token: "local-cache-budget-fixture", GPU: "cpu",
		Database: filepath.Join(root, "queue.db"), Checkpoints: filepath.Join(root, "checkpoints"), Workers: 1, Interval: 20 * time.Millisecond,
		SharedPressureSource: func(context.Context) (SharedHostPressure, error) {
			return SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1}, nil
		},
		configureWorker: func(w *Worker) {
			stateDir = w.StateDir
			w.Clock, w.FileCacheLimit, w.Machine.SharedHost = clock, limit, profile
			w.DiskProbe = func(string) (DiskReading, error) {
				return DiskReading{Volume: "dev", TotalBytes: total, FreeBytes: free, BlockBytes: 4096}, nil
			}
		},
	}, func(q *Queue) {
		if err := q.update(func() error {
			q.s.HostMaintenance = map[string]HostMaintenance{"dev-host": {SharedHost: profile}}
			return nil
		}); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	usageFile := filepath.Join(stateDir, "cache-budget.json")
	var before, after workerCacheUsage
	read := func() (workerCacheUsage, bool) {
		data, err := os.ReadFile(usageFile)
		var report []workerCacheUsage
		if err != nil || json.Unmarshal(data, &report) != nil || len(report) != 1 {
			return workerCacheUsage{}, false
		}
		return report[0], true
	}
	await(t, func() bool {
		var ok bool
		before, ok = read()
		return ok && before.LimitBytes == limit
	})
	// Synthetic Go objects exercise the real worker without building or writing
	// gigabytes on the developer's machine. The hard floor never fires.
	compilerDir := filepath.Join(stateDir, "compiler-cache", identityHash("go-build"), "aa")
	cacheBudgetFixtureFile(t, filepath.Join(compilerDir, strings.Repeat("a", 64)+"-a"),
		[]byte(strings.Repeat("rebuildable\n", limit/12+1)), clock.Now().Add(-time.Hour))
	grown, err := collectionAllocatedBytes(ctx, compilerDir)
	if err != nil || grown <= limit {
		t.Fatalf("compiler cache did not grow beyond budget: %d %v", grown, err)
	}
	// The cache-budget file is written mid-sweep. Wait for the completed
	// hygiene report before advancing past its next collection deadline.
	var next time.Time
	await(t, func() bool {
		d.Queue.mu.Lock()
		defer d.Queue.mu.Unlock()
		for _, m := range d.Queue.s.Machines {
			if m.HygieneCollection != nil {
				next = m.HygieneCollection.NextAt
			}
		}
		return next.After(clock.Now())
	})
	if _, err := clock.advance((next.Sub(clock.Now()) + time.Second).Seconds()); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		var ok bool
		after, ok = read()
		return ok && after.At.After(before.At)
	})
	if after.ReclaimedBytes == 0 || after.AllocatedBytes > limit {
		t.Fatalf("real dev worker kept over-budget cache: %+v", after)
	}
	t.Logf("above floor: free=%d, cache grew to at least %d, trimmed to %d allocated bytes (budget %d)",
		free, grown, after.AllocatedBytes, after.LimitBytes)
}
