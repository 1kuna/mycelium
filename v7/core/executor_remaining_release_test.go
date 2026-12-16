//go:build demand_release

package core

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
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
	must(t, m.SetSetting(t.Context(), "sweep-test", []byte("true")))
	beforeExpiry := r.data.Current().Index
	// Exercise the serving writer and collector together under the
	// fixture's disk cap. A full sweep publishes one generation per file.
	ctx, stop := context.WithCancel(t.Context())
	var collector sync.WaitGroup
	collector.Go(func() { r.data.RunCollection(ctx) })
	defer func() {
		stop()
		collector.Wait()
	}()
	must(t, m.ExpireFiles(ctx, before))
	if turns := r.data.Current().Index - beforeExpiry; turns != fileCount {
		t.Fatalf("expiry published %d decisions for %d files", turns, fileCount)
	}
	t.Logf("collection last measured %d bytes allocated", r.data.Stats().AllocatedBytes)
	// Snapshot all cleanup obligations after the expiry turn. Physical
	// outcomes no longer decide whether any of these files are indexed.
	base := r.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, r.data.Update(e.ctx, base, next, func(b *paged.Batch) error {
		after := maintenanceKey(sweepItems, 0)
		for i := 1; i <= fileCount; i++ {
			record, err := b.View().Next(after)
			if err != nil {
				return err
			}
			after = record.Key
			target := SweepTarget{Revision: record.Seq, Ordinal: record.Ordinal}
			var item sweepItem
			if err := readJSON(b.View(), after, &item); err != nil {
				return err
			}
			var file store.File
			found, err := pagedRow(b.View(), store.Files, item.File.SHA256, &file)
			if err != nil || found {
				return fmt.Errorf("file %d still indexed: %t, %v", i, found, err)
			}
			event := command.Event{Op: command.FinishFileSweep, Ordinal: target.Ordinal, Revision: target.Revision, Digest: item.binding()}
			a := adminCommand{event: event}
			c := &paged.Cursor{Phase: 1}
			done, err := store.EditPaged(b, next.Sequence, e.clock.Now().UnixNano(), c, a.finishSweep)
			if err != nil || !done {
				return fmt.Errorf("result %d: %v", i, err)
			}
		}
		return nil
	}))
}

func TestFanoutReleaseEnvelope(t *testing.T) {
	t.Parallel()
	compareJobFanout(t, 4096, 256, 32<<20)
}
