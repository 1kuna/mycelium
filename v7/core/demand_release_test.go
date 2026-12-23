//go:build demand_release

package core

import (
	"context"
	"slices"
	"testing"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/internal/command"
	"mycelium/v7/worker"
)

func TestDemandReleaseEnvelope(t *testing.T) {
	t.Parallel()
	t.Run("confirmed churn", testConfirmedChurn)
	testDemandEnvelope(t, []bool{false}, releaseDemand, false)
}

func TestDemandSeedReleaseEnvelope(t *testing.T) {
	t.Parallel()
	testDemandEnvelope(t, []bool{true}, releaseDemand, false)
}

// TestDemandEnvelope checks intermediate generations and a representative
// fan-out. Here check the largest fan-out and the final 28,672-key demand.
var releaseDemand = [][3]int{{256, 4096, 1}, {0, 4096, 7}}

type demandCache struct{ entries []contract.CacheEntry }

func (d *demandCache) Entries() []contract.CacheEntry { return slices.Clone(d.entries) }
func (d *demandCache) Remove(_ context.Context, key string) error {
	d.entries = slices.DeleteFunc(d.entries, func(e contract.CacheEntry) bool { return e.Key == key })
	return nil
}

func testConfirmedChurn(t *testing.T) {
	e := demandOracle(t)
	s := demandSpec(0, 513, 0)
	e.blobs.add(refs(s.Files)...)
	e.submit(s)
	short := demandSpec(0, 1, 600)
	e.blobs.add(ref(601))
	ended := e.submit(short)
	r, j, _ := migrateCommands(t, e)
	must(t, j.Close())
	reader := testDemandReader(t, r)
	first := checkinCommand(t, r, workerRound(1), 2)
	page, err := reader.fetch(t.Context(), *first.Demand, 0)
	must(t, err)
	if page.Manifest.Pages < 3 {
		t.Fatal("expected a pending download")
	}
	jobCommandAt(t, r, command.Request{Op: command.Cancel, First: ended.ID}, nil, workerChoices(r, 2))
	bundle := demandBundle(1)
	ext, err := environment.Register(bundle)
	must(t, err)
	protection := contract.RegisteredImageProtection(ext.Variants[0].Environments["one"].Key)
	dir := t.TempDir()
	released := contract.FileKey(ref(601))
	cache := &demandCache{entries: []contract.CacheEntry{
		{Key: contract.FileKey(ref(1)), Volume: dir},
		{Key: released, Volume: dir},
		{Key: "image", ProtectionKey: protection, Volume: dir},
	}}
	sweep := files.NewSweeper(0)
	sweep.Register(cache)
	calls := 0
	var accept func(contract.CheckinReply)
	accept = worker.RehearseDemand(sweep, func(ctx context.Context, req contract.DemandRequest) (contract.DemandAnswer, error) {
		calls++
		if calls == 1 {
			_, _, err := workerCommand(t, r, command.AddExtension, bundle, 2)
			must(t, err)
		}
		answer, err := reader.confirm(ctx, req)
		must(t, err)
		for i, pair := range req.Keys {
			if answer.Held[i] != (pair.Key != released) {
				t.Fatalf("incorrect barrier answer for %s", pair.Key)
			}
		}
		_, _, err = workerCommand(t, r, command.Submit, demandSpec(0, 1, 700+calls), 2)
		must(t, err)
		next := checkinCommand(t, r, workerRound(uint64(calls+1)), 2)
		if *next.Demand == answer.Version {
			t.Fatal("version did not advance")
		}
		accept(next)
		part, err := reader.fetch(ctx, *first.Demand, int64(calls))
		must(t, err)
		if part.Manifest != page.Manifest || part.Page == nil {
			t.Fatal("lost pinned generation")
		}
		if calls == 1 {
			return contract.DemandAnswer{}, context.Canceled
		}
		return answer, nil
	})
	accept(first)
	must(t, sweep.Trim(t.Context(), dir, true))
	if len(cache.entries) != 3 {
		t.Fatal("dropped confirmation allowed removal")
	}
	must(t, sweep.Trim(t.Context(), dir, true))
	if calls != 2 || len(cache.entries) != 2 || slices.ContainsFunc(cache.entries, func(e contract.CacheEntry) bool { return e.Key == released }) {
		t.Fatal("confirmed reclamation failed", cache.entries)
	}
}
