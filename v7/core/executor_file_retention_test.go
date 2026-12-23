package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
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
		return readJSON(v, decisionClock, &f.Clock)
	}))
	return f
}

func TestCommandFileRenewalRecovery(t *testing.T) {
	t.Parallel()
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
	in, raw := captureAdmin(t, command.Request{Op: command.CondemnFiles}, fileExpiry{
		Cutoff: cutoff.UnixNano(), Items: []sweepItem{{File: store.File{FileRef: ref(1)}}},
	})
	_, _, err = e.begin(t.Context(), in, bytes.NewReader(raw), renewalChoices(t, e), false)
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
	root := e.data.Current()
	must(t, e.data.Close())
	reopened := testExecutor(t, e.scratch)
	if reopened.data.Current() != root {
		t.Fatal("reopening changed the published renewal root")
	}
	remaining := readFileRenewalBatch(t, reopened)
	if remaining.Key != batch.Key || remaining.Before.After != batch.After || len(remaining.Refs) != 2 {
		t.Fatalf("renewal lost its continuation after reopen: %+v", remaining)
	}
	in, raw = captureAdmin(t, command.Request{Op: command.RenewFileRetention}, batch)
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
	applyExpiry(t, reopened, cutoff, f)
	must(t, reopened.data.Read(t.Context(), func(v *paged.View) error {
		record, err := v.Seek(maintenanceKey(sweepItems, 0))
		if err != nil {
			return err
		}
		var item sweepItem
		if err := readJSON(v, record.Key, &item); err != nil {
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
	t.Parallel()
	env := newEnv(t)
	live, failed, blocked, checkpoint, expiredCheckpoint := ref(1), ref(2), ref(3), ref(4), ref(5)
	s := spec("run")
	s.Files = contract.FileManifest{"input": live}
	env.blobs.add(live)
	env.submit(s)
	grant := env.start("m", "s")
	for _, file := range []contract.FileRef{failed, blocked, expiredCheckpoint} {
		must(t, env.q.FileStored(t.Context(), file))
	}
	env.clock.Advance(2 * time.Hour)
	must(t, env.q.FileStored(t.Context(), checkpoint))
	env.blobs.add(checkpoint)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		jobs := []struct {
			id     string
			marker contract.FileRef
		}{{"recoverable", checkpoint}, {"expired-checkpoint", expiredCheckpoint}}
		for _, job := range jobs {
			if err := tx.PutJob(&store.Job{ID: job.id, Spec: spec("checkpoint"), State: contract.StateFailed,
				Diagnostic: "infrastructure_retries_exhausted", FinishedAt: tptr(t0), Queued: t0, Revision: 1,
				Checkpoint: &store.Checkpoint{Generation: 1, Marker: job.marker}}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	must(t, e.data.PrepareIndex(t.Context()))
	m := readMember(t, env, e)
	env.clock.Advance(DefaultFileRetention - time.Hour)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	must(t, m.SetSetting(ctx, "retention-test", []byte("true")))
	must(t, m.ExpireFiles(ctx, env.clock.Now().Add(-DefaultFileRetention)))

	entered, release := make(chan struct{}), make(chan struct{})
	reclaimDone, renewalDone := make(chan struct{}), make(chan struct{})
	nasErr := fmt.Errorf("NAS unlink failed after local expiry: %w", fs.ErrNotExist)
	var reclaimErr error
	go func() {
		defer close(reclaimDone)
		reclaimErr = m.ReclaimFiles(ctx, func(ctx context.Context, target SweepTarget) error {
			switch target.Ref {
			case failed:
				return nasErr
			case expiredCheckpoint:
				return nil
			case blocked:
				close(entered)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
					return nil
				}
			default:
				return fmt.Errorf("unexpected reclaim %+v", target.Ref)
			}
		})
	}()
	go func() {
		defer close(renewalDone)
		m.RunFileRetention(ctx)
	}()
	defer func() {
		cancel()
		<-renewalDone
		<-reclaimDone
	}()

	select {
	case <-entered:
	case <-reclaimDone:
		t.Fatalf("reclaim ended before the unlink barrier: %v", reclaimErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, file := range []contract.FileRef{failed, blocked} {
		expired, err := m.FileExpired(ctx, file.SHA256)
		_, indexed, indexErr := m.IndexedFile(file.SHA256)
		if err != nil || indexErr != nil || !expired || indexed {
			t.Fatalf("logical expiry is waiting on physical cleanup for %+v: %t %t %v %v", file, expired, indexed, err, indexErr)
		}
	}
	if _, err := m.Resume(ctx, "expired-checkpoint", contract.ResumeJobRequest{}); err == nil || code(err) != contract.CodeResultExpired {
		t.Fatalf("resume admitted an expired checkpoint: %v", err)
	}
	// Resume leaves the job queued while the old checkpoint ages into the
	// next sweep. Its committed custody has to win over that cutoff.
	job, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{})
	must(t, err)
	if job.State != contract.StateQueued {
		t.Fatalf("resume returned %s", job.State)
	}
	env.clock.Advance(2 * time.Hour)
	now := env.clock.Now()
	code := 0
	must(t, m.Complete(ctx, contract.AttemptResult{
		Ref: grant, Machine: "m", Session: "s", Success: true, ExitCode: &code,
		Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute,
	}))
	must(t, m.ExpireFiles(ctx, now.Add(-DefaultFileRetention)))
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		if err := requireRenewedFiles(v); err != nil {
			return err
		}
		for _, want := range []struct {
			ref  contract.FileRef
			seen time.Time
		}{{live, now}, {checkpoint, t0.Add(2 * time.Hour)}} {
			var row store.File
			ok, err := pagedRow(v, store.Files, want.ref.SHA256, &row)
			if err != nil || !ok || !row.Seen.Equal(want.seen) {
				return fmt.Errorf("lost live custody for %+v: %+v, %v", want.ref, row, err)
			}
		}
		return nil
	}))

	close(release)
	select {
	case <-reclaimDone:
		if !errors.Is(reclaimErr, nasErr) {
			t.Fatalf("expected the first unlink to fail: %v", reclaimErr)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

type expiryOnStat struct {
	contract.Blobs
	expire func() error
}

func (b expiryOnStat) Stat(ctx context.Context, ref contract.FileRef) (bool, error) {
	present, err := b.Blobs.Stat(ctx, ref)
	if err != nil || !present {
		return present, err
	}
	return true, b.expire()
}

func (b expiryOnStat) VerifyCheckpoint(ctx context.Context, ref contract.FileRef) (bool, error) {
	present, err := b.Blobs.VerifyCheckpoint(ctx, ref)
	if err != nil || !present {
		return present, err
	}
	return true, b.expire()
}

func resumeExpiryFixture(t *testing.T, recentMarker bool) (*Member, contract.FileRef, contract.FileRef) {
	t.Helper()
	env := newEnv(t)
	ctx := t.Context()
	input, marker := ref(1), ref(2)
	env.blobs.add(input, marker)
	must(t, env.q.FileStored(ctx, input))
	must(t, env.q.FileStored(ctx, ref(3)))
	if recentMarker {
		env.clock.Advance(2 * time.Hour)
	}
	must(t, env.q.FileStored(ctx, marker))
	spec := spec("checkpoint")
	spec.Files = contract.FileManifest{"input.csv": input}
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "recoverable", Spec: spec, State: contract.StateFailed,
			Diagnostic: "infrastructure_retries_exhausted", FinishedAt: tptr(t0), Queued: t0, Revision: 1,
			Checkpoint: &store.Checkpoint{Generation: 1, Marker: marker}})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	must(t, m.SetSetting(ctx, "resume-expiry-test", []byte("true")))
	env.clock.Advance(t0.Add(DefaultFileRetention + time.Hour).Sub(env.clock.Now()))
	return m, input, marker
}

func TestMemberResumeChecksExpiredUploadedInput(t *testing.T) {
	t.Parallel()
	m, input, marker := resumeExpiryFixture(t, true)
	ctx := t.Context()
	must(t, m.ExpireFiles(ctx, m.clock.Now().Add(-DefaultFileRetention)))
	for _, file := range []contract.FileRef{input, marker} {
		expired, err := m.FileExpired(ctx, file.SHA256)
		must(t, err)
		if expired != (file == input) {
			t.Fatalf("fixture expiry for %s = %t", file.SHA256, expired)
		}
	}
	_, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{})
	var apiErr *contract.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 410 || apiErr.Code != contract.CodeResultExpired {
		t.Fatalf("resume with an expired uploaded input returned %v, want 410", err)
	}
}

func TestMemberResumeExpiryRaceReturnsGone(t *testing.T) {
	t.Parallel()
	m, _, marker := resumeExpiryFixture(t, false)
	ctx := t.Context()
	m.config.Blobs = expiryOnStat{Blobs: m.config.Blobs, expire: func() error {
		return m.ExpireFiles(ctx, m.clock.Now().Add(-DefaultFileRetention))
	}}
	_, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{})
	var apiErr *contract.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 410 || apiErr.Code != contract.CodeResultExpired {
		t.Fatalf("resume after a concurrent expiry returned %v, want 410", err)
	}
	expired, err := m.FileExpired(ctx, marker.SHA256)
	must(t, err)
	if !expired {
		t.Fatal("fixture did not expire the checkpoint between verification and admission")
	}
}

func TestMemberResumeIgnoresUnrelatedExpiry(t *testing.T) {
	t.Parallel()
	m, input, marker := resumeExpiryFixture(t, false)
	ctx := t.Context()
	// Renew the two job references. Leave a separate upload at its old age
	// and expire it between the successful Stat and writer admission.
	other := ref(3)
	now := m.clock.Now()
	for _, file := range []contract.FileRef{input, marker} {
		must(t, m.FileStored(ctx, file))
	}
	checks := 0
	blobs := m.config.Blobs
	m.config.Blobs = expiryOnStat{Blobs: blobs, expire: func() error {
		checks++
		return m.ExpireFiles(ctx, now.Add(-DefaultFileRetention))
	}}
	job, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{})
	must(t, err)
	if job.State != contract.StateQueued {
		t.Fatalf("resume after unrelated expiry returned %s", job.State)
	}
	if checks != 2 {
		t.Fatalf("unrelated expiry repeated verification: %d blob checks for two files", checks)
	}
	expired, err := m.FileExpired(ctx, other.SHA256)
	must(t, err)
	if !expired {
		t.Fatal("fixture did not expire the unrelated upload")
	}
}

func TestMemberResumeRefusesSameSizeCorruptCheckpoint(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ctx := t.Context()
	data := []byte("saved state")
	checkpoint := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), SizeBytes: int64(len(data))}
	root := t.TempDir()
	blobs, err := files.OpenStore(root, 1)
	must(t, err)
	must(t, blobs.Put(ctx, bytes.NewReader(data), checkpoint))
	_, err = env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "recoverable", Spec: spec("checkpoint"), State: contract.StateFailed,
			Diagnostic: "infrastructure_retries_exhausted", FinishedAt: tptr(t0), Queued: t0, Revision: 1,
			Checkpoint: &store.Checkpoint{Generation: 1, Files: contract.FileManifest{"state.bin": checkpoint}}})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	m.config.Blobs = blobs
	must(t, m.SetSetting(ctx, "checkpoint-integrity-test", []byte("true")))
	path := filepath.Join(root, "blobs", checkpoint.SHA256[:2], checkpoint.SHA256)
	bad := bytes.Clone(data)
	bad[0] ^= 1
	must(t, os.WriteFile(path, bad, 0600))
	if _, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{}); code(err) != contract.CodeCheckpointIntegrityFailed {
		t.Fatalf("same-size corrupt checkpoint returned %v", err)
	}
	job, err := m.Job(ctx, "recoverable")
	must(t, err)
	if job.State != contract.StateFailed {
		t.Fatalf("corruption advanced the job to %s", job.State)
	}
	must(t, os.WriteFile(path, data, 0600))
	job, err = m.Resume(ctx, "recoverable", contract.ResumeJobRequest{})
	must(t, err)
	if job.State != contract.StateQueued {
		t.Fatalf("the repaired checkpoint left the job %s", job.State)
	}
}

func TestMemberResumeCannotAdvanceProofAcrossLeadershipTerms(t *testing.T) {
	t.Parallel()
	m, input, _ := resumeExpiryFixture(t, false)
	ctx := t.Context()
	owner := m.memberOwner.(*terminalOwner)
	condemn := func(leader *Member, ref contract.FileRef) error {
		before := m.clock.Now().Add(-DefaultFileRetention)
		expiry := fileExpiry{Cutoff: before.UnixNano()}
		must(t, leader.bulkRead(ctx, func(v *paged.View) error {
			var err error
			expiry.Custody, err = fileCustodyDigest(v)
			if err != nil {
				return err
			}
			items, _, err := scanFileExpiry(v, paged.Key{}, before, nil)
			for _, item := range items {
				if item.File.FileRef == ref {
					expiry.Items = append(expiry.Items, item)
				}
			}
			return err
		}))
		if len(expiry.Items) != 1 {
			t.Fatalf("expiry did not select %s", ref.SHA256)
		}
		return leader.expireFileRequest(ctx, command.CondemnFiles, expiry, expiry.Items)
	}
	checked := false
	m.config.Blobs = expiryOnStat{Blobs: m.config.Blobs, expire: func() error {
		if checked {
			return nil
		}
		checked = true
		other := &Member{memberOwner: &terminalOwner{clock: m.clock, ctx: ctx, term: 3, exec: m.exec}, clock: m.clock, exec: m.exec}
		owner.term = 0
		must(t, other.SetSetting(ctx, "leader", []byte("3")))
		must(t, condemn(other, input))
		owner.term = 4
		must(t, m.SetSetting(ctx, "leader", []byte("4")))
		return condemn(m, ref(3))
	}}
	if _, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{}); !errors.Is(err, shared.ErrUnavailable) {
		t.Fatalf("resume using a proof from the old leader term returned %v", err)
	}
	if _, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{}); code(err) != contract.CodeResultExpired {
		t.Fatalf("resume with a fresh proof admitted the expired input: %v", err)
	}
}

func TestMemberResumesWith32000Inputs(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	spec := spec("checkpoint")
	spec.Files = make(contract.FileManifest, 32_000)
	for i := 1; i <= 32_000; i++ {
		file := ref(i)
		spec.Files[fmt.Sprintf("input-%05d", i)] = file
		env.blobs.add(file)
	}
	marker := ref(32_001)
	env.blobs.add(marker)
	must(t, env.q.FileStored(t.Context(), ref(32_002)))
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "recoverable", Spec: spec, State: contract.StateFailed,
			Diagnostic: "infrastructure_retries_exhausted", FinishedAt: tptr(t0), Queued: t0, Revision: 1,
			Checkpoint: &store.Checkpoint{Generation: 1, Marker: marker}})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	ctx := t.Context()
	must(t, m.SetSetting(ctx, "large-resume-test", []byte("true")))
	env.clock.Advance(DefaultFileRetention + time.Hour)
	checks := 0
	m.config.Blobs = expiryOnStat{Blobs: m.config.Blobs, expire: func() error {
		checks++
		if checks == 1 {
			return m.ExpireFiles(ctx, env.clock.Now().Add(-DefaultFileRetention))
		}
		return nil
	}}
	job, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{})
	must(t, err)
	if job.State != contract.StateQueued {
		t.Fatalf("resume with %d inputs returned %s", len(spec.Files), job.State)
	}
	if checks != len(spec.Files)+1 {
		t.Fatalf("unrelated expiry repeated verification: %d checks for %d files", checks, len(spec.Files)+1)
	}
	expired, err := m.FileExpired(ctx, ref(32_002).SHA256)
	must(t, err)
	if !expired {
		t.Fatal("unrelated upload was not expired during verification")
	}
}
