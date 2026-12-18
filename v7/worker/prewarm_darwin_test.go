package worker

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/runtime"
)

func TestNativePreparationRetriesOnCacheVolumeRecovery(t *testing.T) {
	h := newHarness(t)
	w := h.w
	w.sample = contract.Sample{At: h.clock.Now(), DiskAt: h.clock.Now(), FreeCPUs: 8,
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 12 << 30}},
		Disk:  []contract.DiskVolume{{ID: "cache", CacheRoot: true, TotalBytes: 100 << 30, FreeBytes: 90 << 30, RoomBytes: 8 << 30}}}
	mode := filepath.Join(t.TempDir(), "recover")
	recipe := &contract.EnvironmentRecipe{Key: "fixture", Build: []string{"/bin/sh", "-ec", `
if [ ! -f "$1" ]; then
    printf '%s\n' 'No space left on device' >&2
    exit 23
fi
mkdir bin
printf 'rebuilt\n' > bin/payload
`, "fixture", mode}}
	cacheRoot := t.TempDir()
	cache := env.New(cacheRoot, nil, runtime.New(runtime.Config{StateRoot: t.TempDir()}))
	w.cfg.Envs = cache
	reply := contract.CheckinReply{Recipe: recipe, PrepareKey: recipe.Key, PrepareID: "first"}

	// Record the admission reading, then feed the paired probe that finds
	// the floor hit before the native installer verdict is published.
	first := w.sample.BuildDiskReading()
	h.clock.Advance(time.Second)
	w.sample.DiskAt = h.clock.Now()
	volume := &w.sample.Disk[0]
	volume.FreeBytes, volume.RoomBytes = files.Floor(volume.TotalBytes), 0
	ctx, cancel := context.WithCancelCause(t.Context())
	p := &preparation{key: recipe.Key, id: reply.PrepareID, disk: first, cancel: cancel, done: make(chan struct{})}
	w.buildEnvironment(ctx, p, *recipe, 1<<30)
	failed := w.checkin().Environments[recipe.Key]
	if failed.RetryAt != nil || failed.RetryDisk == nil || !failed.RetryDisk.At.Equal(w.sample.DiskAt) ||
		failed.Cause == nil || failed.Cause.DetailCode != contract.BuildDiagnosticDiskLimit ||
		!strings.Contains(failed.Cause.Reason, "exit 23") || len(cache.Ready(w.inventory)) != 0 {
		t.Fatalf("native failure did not preserve its verdict and paired disk wait: %+v", failed)
	}

	try := func(id string) {
		t.Helper()
		reply.PrepareID = id
		w.applyPreparation(reply)
		w.mu.Lock()
		started := w.preparation != nil || w.prepFailures[recipe.Key].PrepareID != p.id
		w.mu.Unlock()
		if started {
			w.stopPreparation()
			t.Fatal("started on unrecovered or replayed evidence")
		}
	}
	if err := os.WriteFile(mode, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		h.clock.Advance(time.Second)
		w.sample.DiskAt = h.clock.Now()
		try("next") // fresh but still full
	}
	if !failed.WaitingToRetry(h.clock.Now().Add(time.Minute), w.sample) {
		t.Fatal("persistent shortage cleared when the old timer would have expired")
	}
	volume.FreeBytes, volume.RoomBytes = 90<<30, 8<<30
	w.sample.DiskStale = true
	try("next")
	w.sample.DiskStale = false
	w.diskFailed = true
	try("next")
	w.diskFailed = false
	try(p.id) // recovered room cannot replay the consumed receipt

	reply.PrepareID = "next"
	w.applyPreparation(reply)
	defer w.stopPreparation()
	w.mu.Lock()
	active := w.preparation
	w.mu.Unlock()
	if active != nil {
		select {
		case <-active.done:
		case <-time.After(5 * time.Second):
			t.Fatal("native build did not exit")
		}
	}
	act, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: *recipe, CacheOnly: true})
	if err != nil {
		t.Fatalf("retry produced no ready cache entry: %v, report %+v", err, w.checkin().Environments[recipe.Key])
	}
	defer cache.Release(act.Key)
	got, err := os.ReadFile(filepath.Join(act.Dir, "bin", "payload"))
	if err != nil || string(got) != "rebuilt\n" || h.clock.Now().Sub(first.At) != 6*time.Second {
		t.Fatalf("no native cache publication after six seconds: %q, %v", got, err)
	}
}
