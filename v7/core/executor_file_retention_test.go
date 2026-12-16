package core

import (
	"bytes"
	"context"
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

func TestMemberRenewsFilesWhileUnlinkIsBlocked(t *testing.T) {
	env := newEnv(t)
	live, removed, retained := ref(1), ref(2), ref(3)
	s := spec("run")
	s.Files = contract.FileManifest{"input": live}
	env.blobs.add(live)
	env.submit(s)
	grant := env.start("m", "s")
	for _, file := range []contract.FileRef{removed, retained} {
		must(t, env.q.FileStored(t.Context(), file))
	}
	// These recoverable jobs were terminal when the sweep selected their
	// old checkpoints. Reopen them during the sweep to exercise the fence.
	for _, item := range []struct {
		id   string
		file contract.FileRef
	}{{"reopen-removed", removed}, {"reopen-retained", retained}} {
		_, err := env.q.db.Write(func(tx *store.Tx) error {
			return tx.PutJob(&store.Job{ID: item.id, Spec: spec("checkpoint"), State: contract.StateFailed,
				Diagnostic: "infrastructure_retries_exhausted", FinishedAt: tptr(t0), Queued: t0, Revision: 1,
				Checkpoint: &store.Checkpoint{Generation: 1, Marker: item.file}})
		})
		must(t, err)
	}
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	env.clock.Advance(DefaultFileRetention + time.Hour)
	now := env.clock.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	must(t, m.SetSetting(ctx, "retention-test", []byte("true")))

	entered, release := make(chan struct{}), make(chan struct{})
	sweepDone, renewalDone := make(chan struct{}), make(chan struct{})
	unlinkErr := errors.New("unlink failed")
	var sweepErr error
	go func() {
		defer close(sweepDone)
		sweepErr = m.SweepFiles(ctx, now.Add(-DefaultFileRetention), func(ctx context.Context, file contract.FileRef) error {
			if file == removed {
				close(entered)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
					return nil
				}
			}
			if file != retained {
				return fmt.Errorf("unexpected sweep target %+v", file)
			}
			return unlinkErr
		})
	}()
	go func() {
		defer close(renewalDone)
		m.RunFileRetention(ctx)
	}()
	defer func() {
		cancel()
		<-renewalDone
		<-sweepDone
	}()

	select {
	case <-entered:
	case <-sweepDone:
		t.Fatalf("sweep ended before the unlink barrier: %v", sweepErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	code := 0
	must(t, m.Complete(ctx, contract.AttemptResult{
		Ref: grant, Machine: "m", Session: "s", Success: true, ExitCode: &code,
		Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute,
	}))
	for _, id := range []string{"reopen-removed", "reopen-retained"} {
		_, err := m.Resume(ctx, id, contract.ResumeJobRequest{})
		must(t, err)
		_, err = m.Cancel(ctx, id)
		must(t, err)
	}

	for {
		index := e.data.Current().Index
		err := e.data.Read(ctx, requireRenewedFiles)
		if !errors.Is(err, errFileRenewalPending) {
			must(t, err)
			break
		}
		must(t, e.data.AwaitIndex(ctx, index+1))
	}
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		state, err := readSweep(v)
		if err != nil || state.Revision == 0 || state.Recorded != 0 {
			return fmt.Errorf("expected the first unlink to remain blocked: %+v, %v", state, err)
		}
		for _, file := range []contract.FileRef{live, removed, retained} {
			var row store.File
			found, err := pagedRow(v, store.Files, file.SHA256, &row)
			want := t0
			if file == live {
				want = now
			}
			if err != nil || !found || !row.Seen.Equal(want) {
				return fmt.Errorf("file %+v seen at %v, want %v: %v", file, row.Seen, want, err)
			}
		}
		for _, file := range []contract.FileRef{removed, retained} {
			var pending sweepRenewal
			if err := readJSON(v, fileKey(sweepRenewals, file.SHA256), &pending); err != nil || pending.Clock != now.UnixNano() {
				return fmt.Errorf("renewal did not transfer to the active fence: %+v, %v", pending, err)
			}
		}
		return nil
	}))

	close(release)
	select {
	case <-sweepDone:
		if !errors.Is(sweepErr, unlinkErr) {
			t.Fatalf("expected the second unlink to fail: %v", sweepErr)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		for _, file := range []contract.FileRef{removed, retained} {
			var pending sweepRenewal
			if err := readJSON(v, fileKey(sweepRenewals, file.SHA256), &pending); !errors.Is(err, paged.ErrMissing) {
				return fmt.Errorf("sweep left a fenced renewal: %+v, %v", pending, err)
			}
			var row store.File
			found, err := pagedRow(v, store.Files, file.SHA256, &row)
			if err != nil || found != (file == retained) || found && !row.Seen.Equal(now) {
				return fmt.Errorf("wrong index after unlink of %+v: %+v, %v", file, row, err)
			}
		}
		return nil
	}))
}
