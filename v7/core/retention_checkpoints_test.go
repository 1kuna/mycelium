package core

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/launch"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func TestReclaimHistoricalCheckpointPayloads(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.submit(spec("checkpoint"))
	grant := env.start("m", "s")
	second := env.submit(spec("shares-checkpoint"))
	e, _, _ := migrateCommands(t, env)
	publish := func(generation int64, manifest contract.FileManifest) paged.Key {
		_, _, err := workerCommand(t, e, command.PublishCheckpoint, contract.CheckpointPublication{
			Ref: grant, Machine: "m", Session: "s", Marker: ref(1),
			Checkpoint: contract.FileCheckpoint{Generation: generation, Files: manifest},
		}, 2)
		must(t, err)
		return paged.Key{Space: paged.Checkpoint, Owner: e.data.Current().Sequence}
	}
	suspended := publish(1, contract.FileManifest{"suspended": ref(2)})
	renewing := publish(2, contract.FileManifest{"renewing": ref(5)})
	replaced := make(contract.FileManifest)
	for i := range 2*pruneDecision + 1 {
		replaced[fmt.Sprintf("replaced-%03d", i)] = ref(3)
	}
	orphan := publish(3, replaced)
	current := publish(4, contract.FileManifest{"current": ref(4)})
	var row int64
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		v := b.View()
		key, err := store.PagedData(v, store.Jobs, second.ID)
		if err != nil {
			return err
		}
		row = store.RowNumber(key)
		grantKey, err := store.PagedData(v, store.Jobs, grant.Job)
		if err != nil {
			return err
		}
		assets := maintenanceKey(jobAssets, uint64(store.RowNumber(grantKey)))
		assets.Ordinal = orphan.Owner
		if err := b.Delete(assets); err != nil {
			return err
		}
		a := launchRecord{Header: launch.Header{Launch: contract.Launch{Ref: grant}}}
		a.Keys[launch.Checkpoint] = suspended
		if err := putJSON(b, workerKey(workerLaunch, store.AttemptID(grant)), a); err != nil {
			return err
		}
		renewal := fileRenewal{After: renewing, Clock: t0.UnixNano(), Job: store.RowNumber(grantKey)}
		key = maintenanceKey(fileRenewals, renewing.Owner)
		key.Ordinal = 1
		if err := putJSON(b, key, renewal); err != nil {
			return err
		}
		_, err = store.EditPaged(b, v.Root().Sequence+1, t0.UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
			j, err := loadControl(v, second.ID)
			if err != nil {
				return false, err
			}
			j.CheckpointRef = current.Owner
			j.Checkpoint = &store.Checkpoint{Generation: 4, Marker: ref(1)}
			control, err := store.LiveJobData(v, row)
			if err != nil {
				return false, err
			}
			if err := putJSON(b, control, j); err != nil {
				return false, err
			}
			key, err := store.PagedData(v, store.Attempts, store.AttemptID(grant))
			if err != nil {
				return false, err
			}
			a, err := attemptRow(v, store.RowNumber(key))
			if err != nil {
				return false, err
			}
			a.ExpiredAt = tptr(t0)
			return true, tx.PutAttempt(&a)
		})
		return err
	})
	jobCommandAt(t, e, command.Request{Op: command.SetSetting, First: "historical-checkpoint-fixture"}, true, workerChoices(e, 2))
	event := command.Event{Op: command.Prune, Phase: pruneCheckpointPayloads, Ordinal: orphan.Owner}
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		var err error
		event.Digest, err = checkpointCustodyDigest(v)
		return err
	}))
	peer := planCopy(t, e)

	// Reuse a highest row with a new identity and a different checkpoint.
	// A cleanup proof from the original generation must fail before writes.
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		_, err := store.EditPaged(b, b.View().Root().Sequence+1, t0.UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
			if err := tx.PruneRow(store.Jobs, row); err != nil {
				return false, err
			}
			job := &store.PagedJob{
				Job: store.Job{ID: "replacement", Spec: spec("replacement"), State: contract.StatePaused, Queued: t0,
					Checkpoint: &store.Checkpoint{Generation: 3, Marker: ref(1)}},
				CheckpointRef: orphan.Owner,
			}
			return true, tx.PutJob(job)
		})
		return err
	})
	jobCommandAt(t, e, command.Request{Op: command.SetSetting, First: "reused-checkpoint-fixture"}, true, workerChoices(e, 2))
	m := readMember(t, env, e)
	if err := m.orderEvent(t.Context(), 2, event, nil); !errors.Is(err, errCheckpointCustodyMoved) {
		t.Fatalf("stale proof on a reused row: %v", err)
	}
	verifyFiles := func(v *paged.View, key paged.Key, count int, name string, want contract.FileRef) {
		t.Helper()
		files, err := readFileRange(v, key)
		if err != nil || len(files) != count || (name != "" && files[name] != want) {
			t.Fatalf("checkpoint %v count=%d, wanted %d, file %q, error=%v", key, len(files), count, name, err)
		}
	}
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		key, err := store.PagedData(v, store.Jobs, "replacement")
		if err != nil || store.RowNumber(key) != row {
			t.Fatalf("fixture reused row %d, got %v, %v", row, key, err)
		}
		verifyFiles(v, orphan, len(replaced), "replaced-000", ref(3))
		return nil
	}))

	// Restore the original generation, publish one cleanup batch, then
	// restore once more under a different leader with only its remainder.
	e = peer
	jobCommandAt(t, e, command.Request{Op: command.SetSetting, First: "first-restore"}, true, workerChoices(e, 3))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		var err error
		event.Digest, err = checkpointCustodyDigest(v)
		return err
	}))
	applyEvent(t, e, event, workerChoices(e, 3))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		verifyFiles(v, orphan, len(replaced)-pruneDecision+1, "", contract.FileRef{})
		return nil
	}))
	e = planCopy(t, e)
	jobCommandAt(t, e, command.Request{Op: command.SetSetting, First: "restored"}, true, workerChoices(e, 4))
	m = readMember(t, env, e)
	m.memberOwner.(*terminalOwner).term = 4
	m.opened = readiness{4, workerChoices(e, 4).OpenedAt}
	must(t, e.data.Read(t.Context(), func(pinned *paged.View) error {
		must(t, m.reclaimCheckpointPayloads(t.Context(), 4))
		// The old reader still owns the bytes that logically disappeared.
		verifyFiles(pinned, orphan, len(replaced)-pruneDecision+1, "", contract.FileRef{})
		return nil
	}))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		verifyFiles(v, orphan, 0, "", contract.FileRef{})
		verifyFiles(v, suspended, 1, "suspended", ref(2))
		verifyFiles(v, renewing, 1, "renewing", ref(5))
		verifyFiles(v, current, 1, "current", ref(4))
		k := store.LaunchRangeKey(orphan)
		r, err := v.Seek(k)
		if err != nil && err != io.EOF {
			return err
		}
		if r.Key == k {
			t.Fatal("orphaned launch range remained indexed")
		}
		return v.Verify()
	}))
	for _, id := range []string{grant.Job, second.ID} {
		got, err := m.CheckpointForMirror(t.Context(), id, 4)
		if err != nil || got == nil || got.Files["current"] != ref(4) {
			t.Fatalf("shared resume checkpoint of %q = %+v, %v", id, got, err)
		}
	}
}
