package myce

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The removed catalog's model cache is never swept (MY-69): nothing can
// prove which entries are catalog copies, so pressure leaves every entry,
// the format marker and operator files in place.
func TestRetiredModelCachePreservesUnownedFiles(t *testing.T) {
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
}

// A job accepted before NAS output delivery was removed still returns its
// outputs through the queue store.
func TestLegacyOutputDeliveryJobKeepsQueueResultTransport(t *testing.T) {
	q, _ := fixture(t)
	s := spec("experiment")
	s.Resumable = false
	j := submit(t, q, s)
	if err := q.update(func() error {
		seed := q.touchJob(j.ID)
		seed.Spec.OutputDelivery = "async_nas"
		seed.Spec.Outputs = map[string]string{"out.txt": "out"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	m := machine("old-output-worker", "fake")
	assigned := check(t, q, m, nil).Job
	if assigned == nil || assigned.ID != j.ID {
		t.Fatal("legacy job was not assigned", assigned)
	}
	if !assigned.storedFileResults() {
		t.Fatal("retired NAS job was assigned without any queue result transport")
	}
}

// Disk pressure on the default model cache root leaves a worker that can
// restart: the format marker survives.
func TestRetiredModelCacheLeavesWorkerRestartable(t *testing.T) {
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
}
