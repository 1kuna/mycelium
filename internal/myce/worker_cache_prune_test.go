package myce

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestWorkerCachePruneLivePreviewAndApply(t *testing.T) {
	q, clock := fixture(t)
	ctx := context.Background()
	client := retentionClient(t, q)
	stateDir := shortPruneStateDir(t)
	const total = 200 << 30
	cache, model := cacheFixture(t)
	cache.Clock = clock
	cache.Limit = 1 << 20
	cache.Free = func(string) (int64, error) { return 1 << 30, nil }
	roots := []string{stateDir, cache.Root}
	budget := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
		n, err := collectionAllocatedBytes(ctx, roots...)
		return DiskReading{Volume: "local", TotalBytes: total, FreeBytes: 100<<30 - uint64(n), BlockBytes: 4096}, err
	})
	w := Worker{Clock: clock, Client: client, diskBudget: budget}
	evictable, kept := map[string]string{}, map[string]string{}
	write := func(path, contents string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}

	for _, name := range []string{"unused-model", "queued-model", "active-model"} {
		m := model(name, strings.Repeat(name, 1024))
		m.MemoryGB = 1
		m.Platforms = []string{"fake"}
		w.ModelConfig.Models = append(w.ModelConfig.Models, m)
		if _, err := cache.Prepare(ctx, m); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(cache.Root, cacheKey(m))
		if name == "unused-model" {
			evictable[filepath.Base(path)] = path
		} else {
			kept[filepath.Base(path)] = path
		}
	}
	if err := q.ConfigureModels(w.ModelConfig); err != nil {
		t.Fatal(err)
	}
	if err := q.addCall(&ModelCall{Model: "queued-model", Project: "test", Priority: "experiment"}); err != nil {
		t.Fatal(err)
	}
	w.ModelRoot, w.CacheRoot = cache.NASRoot, cache.Root
	rt, err := startModels(w, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.close() })
	rt.mu.Lock()
	rt.models["active-model"] = &workerModel{model: w.ModelConfig.Models[2], state: "loading"}
	rt.mu.Unlock()

	env := &EnvironmentCache{Root: filepath.Join(stateDir, "env"), Clock: clock, references: w.environmentReferenced}
	if err := env.initStorage(); err != nil {
		t.Fatal(err)
	}
	budget.add(diskBudgetRoot{name: "environments", path: env.Root, candidates: env.budgetCandidates, cacheFloor: true})
	for i, kind := range []string{"unused", "referenced", "reader", "builder", "pinned"} {
		key := pruneFixture(t, env, i+1, time.Hour)
		path := filepath.Join(env.Root, key)
		if kind == "unused" {
			evictable[key] = path
			continue
		}
		kept[key] = path
		switch kind {
		case "referenced":
			recipe := binaryRecipe(t, "fake")
			recipe.Key = key
			if err := q.ConfigureEnvironments(EnvironmentCatalog{Environments: map[string]map[string]EnvironmentRecipe{"needed": {"fake": recipe}}}); err != nil {
				t.Fatal(err)
			}
			s := spec("experiment")
			s.Environment.Name = "needed"
			submit(t, q, s)
		case "reader", "builder":
			suffix := ".use"
			if kind == "builder" {
				suffix = ".build"
			}
			lock, err := env.lock(ctx, key+suffix, syscall.LOCK_SH)
			if err != nil {
				t.Fatal(err)
			}
			defer unlockEnvironment(lock)
		case "pinned":
			write(filepath.Join(env.Root, "pins", key, "attempt"), "")
		}
	}

	files := &FileCache{Root: filepath.Join(stateDir, "files"), Client: client, Clock: clock}
	if err := PrepareStateRoots(files.Root); err != nil {
		t.Fatal(err)
	}
	budget.add(diskBudgetRoot{name: "files", path: files.Root, candidates: files.budgetCandidates, cacheFloor: true})
	for _, name := range []string{"unused-file", "queued-file"} {
		data := strings.Repeat(name, 1024)
		ref := FileRef{SHA256: digestBytes([]byte(data)), SizeBytes: int64(len(data))}
		path := filepath.Join(files.Root, ref.SHA256)
		write(path, data)
		if name == "unused-file" {
			evictable[ref.SHA256] = path
		} else {
			if err := client.UploadJobInput(ctx, path, ref); err != nil {
				t.Fatal(err)
			}
			s := spec("experiment")
			s.Files = FileManifest{"file": ref}
			submit(t, q, s)
			kept[ref.SHA256] = path
		}
	}

	snapshots := &SharedInputCache{cache: EnvironmentCache{Root: filepath.Join(stateDir, "snapshots"), Clock: clock, Limit: 1 << 20}, Client: client, budget: budget}
	budget.add(diskBudgetRoot{name: "model_snapshots", path: snapshots.cache.Root, candidates: snapshots.budgetCandidates, cacheFloor: true})
	nas := t.TempDir()
	ref := sharedFixtureFile(t, nas, "weights", strings.Repeat("weights", 1024))
	input := SharedInput{NAS: "weights", SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}
	_, release, err := snapshots.Acquire(ctx, input, nas)
	if err != nil {
		t.Fatal(err)
	}
	release()
	evictable[input.key()] = filepath.Join(snapshots.cache.Root, input.key())

	compiler := &workerCompilerCache{cache: EnvironmentCache{Root: filepath.Join(stateDir, "compiler"), Clock: clock}}
	if err := compiler.cache.initStorage(); err != nil {
		t.Fatal(err)
	}
	budget.add(diskBudgetRoot{name: "compiler", path: compiler.cache.Root, candidates: compiler.budgetCandidates, pruneCandidates: compiler.pruneCandidates, cacheFloor: true})
	compilerKey := identityHash("go-build")
	evictable[compilerKey] = filepath.Join(compiler.cache.Root, compilerKey)
	write(filepath.Join(evictable[compilerKey], "object"), "compiler output")

	closeEndpoint, err := budget.serveCachePrune(ctx, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	defer closeEndpoint()
	inventory := func() []string {
		t.Helper()
		var paths []string
		for _, root := range roots {
			err := filepath.WalkDir(root, func(path string, _ os.DirEntry, err error) error {
				paths = append(paths, path)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		return paths
	}
	assertEntries := func(report WorkerCachePruneReport, apply bool, exclude string) {
		t.Helper()
		count := len(evictable)
		if exclude != "" {
			count--
		}
		if report.Apply != apply || len(report.Entries) != count || len(report.Warnings) != 0 || report.ReclaimedBytes > 0 != apply {
			t.Fatalf("unexpected report: %+v", report)
		}
		seen := map[string]bool{}
		for _, entry := range report.Entries {
			if evictable[entry.Entry] == "" || entry.Entry == exclude || seen[entry.Entry] || entry.Bytes == 0 || entry.Removed != apply {
				t.Errorf("unexpected entry: %+v", entry)
			}
			seen[entry.Entry] = true
		}
	}
	original := inventory()
	budget.reclaimPressure(ctx)
	report, err := PruneWorkerCache(ctx, stateDir, false)
	if err != nil {
		t.Fatal(err)
	}
	assertEntries(report, false, "")
	if !reflect.DeepEqual(inventory(), original) {
		t.Fatal("dry run or the no-pressure pass changed the cache inventory")
	}

	// A reader arriving between preview and apply must win.
	lock, err := compiler.cache.lock(ctx, compilerKey+".use", syscall.LOCK_SH)
	if err != nil {
		t.Fatal(err)
	}
	report, err = PruneWorkerCache(ctx, stateDir, true)
	unlockEnvironment(lock)
	if err != nil {
		t.Fatal(err)
	}
	assertEntries(report, true, compilerKey)
	kept[compilerKey] = evictable[compilerKey]
	delete(evictable, compilerKey)
	for _, path := range kept {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("protected entry %q: %v", path, err)
		}
	}
	for _, path := range evictable {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("unreferenced entry %q remains: %v", path, err)
		}
	}

	report, err = PruneWorkerCache(ctx, stateDir, true)
	if err != nil || len(report.Entries) != 1 || report.Entries[0].Entry != compilerKey || report.ReclaimedBytes == 0 {
		t.Fatalf("unlocked compiler cache was not reclaimed: %+v, %v", report, err)
	}
}

func shortPruneStateDir(t *testing.T) string {
	t.Helper()
	// The socket address must fit the smaller Darwin Unix path limit.
	dir, err := os.MkdirTemp("/tmp", "myce-prune-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = RemoveOwnedTree(dir) })
	return dir
}

func TestWorkerCachePruneShutdownJoinsEviction(t *testing.T) {
	_, clock := fixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stateDir := shortPruneStateDir(t)
	budget := newWorkerDiskBudget(clock, nil)
	entered, cancelled, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
	budget.add(diskBudgetRoot{
		name: "models", path: stateDir, cacheFloor: true,
		candidates: func(context.Context) (diskBudgetCandidateSet, error) {
			return diskBudgetCandidateSet{entries: []diskBudgetCandidate{{
				path: filepath.Join(stateDir, "entry"),
				evict: func(ctx context.Context, _ diskCacheEviction) (bool, error) {
					close(entered)
					<-ctx.Done()
					close(cancelled)
					<-released
					return false, ctx.Err()
				},
			}}}, nil
		},
	})
	closeEndpoint, err := budget.serveCachePrune(ctx, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, err := PruneWorkerCache(ctx, stateDir, true); result <- err }()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(released) }) }
	t.Cleanup(func() { release(); closeEndpoint() })
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("prune ended before eviction: %v", err)
	case <-time.After(testWaitTimeout):
		t.Fatal("eviction did not start")
	}
	shutdown := make(chan struct{})
	go func() { closeEndpoint(); close(shutdown) }()
	select {
	case <-cancelled:
	case <-time.After(testWaitTimeout):
		t.Fatal("shutdown did not cancel eviction")
	}
	select {
	case <-shutdown:
		t.Fatal("shutdown returned while eviction was active")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	select {
	case <-shutdown:
	case <-time.After(testWaitTimeout):
		t.Fatal("shutdown did not join a released eviction")
	}
}
