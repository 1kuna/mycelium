//go:build demand_release

package core

import (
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
	applyEvent(t, r, command.Event{Op: command.CondemnFiles, Cutoff: before.UnixNano()}, f)
	// Exercise the result reducer 2,000 times in one fixture generation.
	// TestCommandSweepCrash covers individual durable publication and restart.
	base := r.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	facts := testChoices(r)
	must(t, r.data.Update(e.ctx, base, next, func(b *paged.Batch) error {
		for i := uint64(1); i <= 2000; i++ {
			var item sweepItem
			if err := readJSON(b.View(), maintenanceKey(sweepItems, i), &item); err != nil {
				return err
			}
			event := command.Event{Op: command.FinishFileSweep, Ordinal: i, Revision: base.Sequence, Digest: item.binding(), Success: uint8(1 - item.File.SizeBytes%2)}
			in, err := event.Input()
			if err != nil {
				return err
			}
			checkDecision(t, in, nil, facts)
			a, err := decodeAdmin(e.ctx, in, nil, nil)
			if err != nil {
				return err
			}
			c := &paged.Cursor{Phase: 1}
			done, err := store.EditPaged(b, next.Sequence, f.Clock, c, func(tx *store.PagedTx) (bool, error) { return a.apply(b.View(), tx, c, f) })
			if err != nil || !done {
				return fmt.Errorf("result %d: %v", i, err)
			}
		}
		return nil
	}))
	applyEvent(t, r, command.Event{Op: command.FinishFileSweep, Phase: 1, Revision: base.Sequence, Ordinal: 2000}, testChoices(r))
	compareSwept(t, e, r, 2000, 1)
}

func TestFanoutReleaseEnvelope(t *testing.T) {
	t.Parallel()
	compareJobFanout(t, 4096, 256, 32<<20)
}
