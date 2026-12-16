//go:build demand_release

package core

import (
	"encoding/json"
	"fmt"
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
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		for i := 1; i <= 2000; i++ {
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
	f := testChoices(r)
	f.Clock = e.clock.Now().UnixNano()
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
	if fenced != 1000 {
		t.Fatalf("standalone fenced %d files in %d commits, want 1000", fenced, len(commits))
	}
	for after := uint64(0); ; {
		f = testChoices(r)
		f.Clock = e.clock.Now().UnixNano()
		receipt := applyEvent(t, r, command.Event{Op: command.CondemnFiles, Cutoff: before.UnixNano(), Ordinal: after}, f)
		var result pruneResult
		must(t, json.Unmarshal(receipt.Result, &result))
		if result.Removed != pruneBatch {
			t.Fatalf("expiry batch processed %d files", result.Removed)
		}
		after = result.Next
		if after == 0 {
			break
		}
	}
	// Snapshot all cleanup obligations after the expiry turn. Physical
	// outcomes no longer decide whether any of these files are indexed.
	base := r.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, r.data.Update(e.ctx, base, next, func(b *paged.Batch) error {
		after := maintenanceKey(sweepItems, 0)
		for i := 1; i <= 2000; i++ {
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
			done, err := store.EditPaged(b, next.Sequence, f.Clock, c, a.finishSweep)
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
