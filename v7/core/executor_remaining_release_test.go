//go:build demand_release

package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestRemainingReleaseEnvelope(t *testing.T) {
	t.Parallel()
	t.Run("prune", func(t *testing.T) { comparePrunePass(t, 1001, 1002) })
	t.Run("sweep", compareSweepEnvelope)
}

func compareSweepEnvelope(t *testing.T) {
	e := newEnv(t)
	const fileCount = 2000
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		for i := 1; i <= fileCount; i++ {
			f := store.File{FileRef: ref(i), Seen: t0}
			if err := tx.Put(store.Files, f.SHA256, f, t0.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e.clock.Advance(100 * time.Hour)
	r, _, _ := migrateCommands(t, e)
	before := e.clock.Now().Add(-DefaultFileRetention)
	files, err := e.q.CondemnFiles(e.ctx, before)
	must(t, err)
	var removed []contract.FileRef
	for _, file := range files {
		if file.SizeBytes%2 == 0 {
			removed = append(removed, file)
		}
	}
	seq := e.q.db.Seq()
	must(t, e.q.FinishFileSweep(e.ctx, removed))
	commits, err := e.q.db.Changes(seq, 1000)
	must(t, err)
	fenced := 0
	for _, c := range commits {
		if len(c.Changes) > pruneBatch {
			t.Fatalf("one standalone commit fenced %d files, bound %d", len(c.Changes), pruneBatch)
		}
		fenced += len(c.Changes)
	}
	if fenced != fileCount/2 {
		t.Fatalf("standalone fenced %d files in %d commits, want %d", fenced, len(commits), fileCount/2)
	}
	m := readMember(t, e, r)
	must(t, r.data.StartServing(t.Context()))
	// The first decision builds the packed index from the imported root
	// with the serving WAL limit already in effect.
	must(t, m.SetSetting(t.Context(), "sweep-test", []byte("true")))
	beforeExpiry := r.data.Current().Index
	// Exercise the serving writer and collector together under the
	// fixture's disk cap. A full sweep publishes bounded generations.
	ctx, stop := context.WithCancel(t.Context())
	var collector sync.WaitGroup
	collector.Go(func() { r.data.RunCollection(ctx) })
	defer func() {
		stop()
		collector.Wait()
	}()
	must(t, m.ExpireFiles(ctx, before))
	wantTurns := (pruneBatch + pruneDecision - 1) / pruneDecision * (fileCount / pruneBatch)
	if turns := r.data.Current().Index - beforeExpiry; turns != uint64(wantTurns) {
		t.Fatalf("expiry published %d decisions for %d files, want %d", turns, fileCount, wantTurns)
	}
	t.Logf("collection last measured %d bytes allocated", r.data.Stats().AllocatedBytes)
	// Exercise physical acknowledgement through the serving writer at the
	// same cap. Every file must leave the logical index before its unlink.
	beforeReclaim := r.data.Current().Index
	reclaimed := 0
	must(t, m.ReclaimFiles(ctx, func(_ context.Context, target SweepTarget) error {
		_, found, err := m.IndexedFile(target.Ref.SHA256)
		must(t, err)
		if found {
			t.Fatalf("file %s still indexed at reclaim", target.Ref.SHA256)
		}
		reclaimed++
		return nil
	}))
	if turns := r.data.Current().Index - beforeReclaim; reclaimed != fileCount || turns != uint64((fileCount+pruneDecision-1)/pruneDecision) {
		t.Fatalf("reclaimed %d of %d files in %d decisions", reclaimed, fileCount, turns)
	}
}

func TestFanoutReleaseEnvelope(t *testing.T) {
	t.Parallel()
	compareJobFanout(t, 4096, 256, 32<<20)
}
