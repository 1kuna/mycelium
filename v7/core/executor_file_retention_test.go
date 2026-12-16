package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func drainFileRenewals(t *testing.T, e *executor) {
	t.Helper()
	for {
		batch := readFileRenewalBatch(t, e)
		if batch.Key == (paged.Key{}) {
			return
		}
		_, _, err := workerCommandAt(t, e, command.RenewFileRetention, batch, renewalChoices(t, e))
		must(t, err)
	}
}

func readFileRenewalBatch(t *testing.T, e *executor) fileRenewalBatch {
	t.Helper()
	var batch fileRenewalBatch
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		var err error
		batch, err = prepareFileRenewal(v)
		return err
	}))
	return batch
}

func renewalChoices(t *testing.T, e *executor) command.Facts {
	t.Helper()
	f := testChoices(e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		var ready readiness
		if err := readJSON(v, readinessKey, &ready); err != nil {
			return err
		}
		f.Term, f.OpenedAt = ready.Term, ready.OpenedAt
		return readJSON(v, demandClock, &f.Clock)
	}))
	return f
}

func TestCommandFileRenewalRecovery(t *testing.T) {
	env := newEnv(t)
	s := spec("run")
	s.Files = contract.FileManifest{}
	for i := range pruneDecision + 2 {
		file := ref(i + 1)
		env.blobs.add(file)
		s.Files[fmt.Sprint(i)] = file
	}
	unused := ref(pruneDecision + 10)
	must(t, env.q.FileStored(t.Context(), unused))
	j := env.submit(s)
	unrelated := env.submit(spec("unrelated"))
	_, err := env.q.Cancel(t.Context(), unrelated.ID)
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	f := workerChoices(e, 2)
	f.Clock = t0.Add(time.Hour).UnixNano()
	jobCommandAt(t, e, command.Request{Op: command.Cancel, First: j.ID}, nil, f)

	prune := command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(2 * time.Hour).UnixNano()}
	for {
		receipt := applyEvent(t, e, prune, renewalChoices(t, e))
		var result pruneResult
		must(t, json.Unmarshal(receipt.Result, &result))
		if result.Next == 0 {
			break
		}
		prune.Ordinal = result.Next
	}
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		if _, err := loadControl(v, j.ID); err != nil {
			t.Fatalf("record expiry lost the source of a pending renewal: %v", err)
		}
		if _, err := loadControl(v, unrelated.ID); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("the pending renewal blocked expiry of an unrelated job: %v", err)
		}
		return nil
	}))

	cutoff := t0.Add(time.Minute)
	sweep := command.Event{Op: command.CondemnFiles, Cutoff: cutoff.UnixNano()}
	in, err := sweep.Input()
	must(t, err)
	_, _, err = e.begin(t.Context(), in, bytes.NewReader(nil), renewalChoices(t, e), false)
	if !errors.Is(err, errFileRenewalPending) {
		t.Fatalf("sweep saw the undrained terminal manifest: %v", err)
	}
	batch := readFileRenewalBatch(t, e)
	if batch.After == (paged.Key{}) || len(batch.Refs) != pruneDecision {
		t.Fatalf("expected one full batch with a continuation, got %+v", batch)
	}
	_, _, err = workerCommandAt(t, e, command.RenewFileRetention, batch, renewalChoices(t, e))
	must(t, err)

	// A fresh executor has only the durable root and starts at the next
	// cursor. A lost reply can never advance or overwrite that cursor.
	reopened := forkProjection(t, e)
	remaining := readFileRenewalBatch(t, reopened)
	if remaining.Key != batch.Key || remaining.Before.After != batch.After || len(remaining.Refs) != 2 {
		t.Fatalf("renewal lost its continuation after reopen: %+v", remaining)
	}
	in, raw := captureAdmin(t, command.Request{Op: command.RenewFileRetention}, batch)
	x, _, err := reopened.begin(t.Context(), in, bytes.NewReader(raw), renewalChoices(t, reopened), false)
	must(t, err)
	for {
		_, done, err := x.step(t.Context())
		if err != nil || done {
			if !errors.Is(err, command.ErrConflict) {
				t.Fatalf("stale batch replaced the durable cursor: %v", err)
			}
			break
		}
	}
	drainFileRenewals(t, reopened)
	f = renewalChoices(t, reopened)
	f.Clock = cutoff.Add(DefaultFileRetention).UnixNano()
	applyEvent(t, reopened, sweep, f)
	must(t, reopened.data.Read(t.Context(), func(v *paged.View) error {
		state, err := readSweep(v)
		if err != nil {
			return err
		}
		if state.Total != 1 {
			t.Fatalf("sweep selected %d files, want one unused file", state.Total)
		}
		var item sweepItem
		if err := readJSON(v, maintenanceKey(sweepItems, 1), &item); err != nil {
			return err
		}
		if item.File.FileRef != unused {
			t.Fatalf("sweep selected renewed file %+v", item.File)
		}
		for _, ref := range s.Files {
			var file store.File
			ok, err := pagedRow(v, store.Files, ref.SHA256, &file)
			if err != nil || !ok || !file.Seen.Equal(t0.Add(time.Hour)) {
				t.Fatalf("reopened renewal lost file %+v: %+v, %v", ref, file, err)
			}
		}
		return nil
	}))
}
