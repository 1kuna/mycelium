package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func TestRetentionAuditBackup(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.submit(spec("original"))
	e, _, _ := migrateCommands(t, env)
	must(t, e.data.PrepareIndex(t.Context()))
	copyDir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(copyDir, "projection.db")))
	var report bytes.Buffer
	must(t, RehearseUpgrade(t.Context(), copyDir, &report))
	for _, token := range []string{"status=incomplete root=", "cutoff=", "projection_root=", "rows=", "pages=", "bytes=", "status=complete"} {
		if !strings.Contains(report.String(), token) {
			t.Fatalf("missing %q: %s", token, &report)
		}
	}
}

func TestRetentionAuditClosedWAL(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.submit(spec("backup"))
	e, _, _ := migrateCommands(t, env)
	must(t, e.data.Close())
	listing := func() []string {
		names, err := filepath.Glob(filepath.Join(e.scratch, "*"))
		must(t, err)
		return names
	}
	before := listing()
	must(t, RehearseUpgrade(t.Context(), e.scratch, t.Output()))
	if after := listing(); !slices.Equal(before, after) {
		t.Fatalf("backup directory changed: %v -> %v", before, after)
	}
	must(t, os.WriteFile(filepath.Join(e.scratch, "projection.db-wal"), []byte("uncheckpointed"), 0600))
	var interrupted bytes.Buffer
	if err := RehearseUpgrade(t.Context(), e.scratch, &interrupted); err == nil {
		t.Fatal("ignored outstanding WAL")
	}
	if report := interrupted.String(); !strings.HasPrefix(report, "status=incomplete root=") || strings.Contains(report, "status=complete") {
		t.Fatalf("failed audit should leave an incomplete report: %s", report)
	}
}

func TestDetachedReopen(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		j := &store.Job{ID: "reopen", Notify: "done", State: contract.StateFailed, Diagnostic: "infrastructure_retries_exhausted", Checkpoint: &store.Checkpoint{Generation: 1, Marker: ref(1), Files: contract.FileManifest{"state": ref(2)}}, FinishedAt: tptr(t0), Spec: spec("run"), Revision: 1, Queued: t0, WaitingSince: t0}
		if err := tx.PutJob(j); err != nil {
			return err
		}
		return tx.PutJob(&store.Job{ID: "expired", State: contract.StateCancelled, FinishedAt: tptr(t0), Spec: spec("expired"), Revision: 1, Queued: t0, WaitingSince: t0})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	must(t, e.ensureRetention(t.Context()))
	receiptTime := func() time.Time {
		receipts := e.retention.image.Load().completion["reopen"]
		if len(receipts) != 1 {
			t.Fatalf("reopened job has %d receipt rows", len(receipts))
		}
		for _, receipt := range receipts {
			return receipt.finished
		}
		return time.Time{}
	}
	if got := receiptTime(); !got.Equal(t0) {
		t.Fatalf("initial completion finish %v, want %v", got, t0)
	}
	env.blobs.add(ref(1), ref(2))
	member := readMember(t, env, e)
	must(t, member.SetSetting(t.Context(), "reopen-test", []byte("true")))
	_, err = member.Resume(t.Context(), "reopen", contract.ResumeJobRequest{})
	must(t, err)
	if got := receiptTime(); !got.IsZero() {
		t.Fatalf("reopening left a terminal completion in the control image: %v", got)
	}
	drainExpired(t, e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		j, err := loadJob(v, "reopen")
		if err != nil {
			return err
		}
		if j.State != contract.StateQueued || j.Checkpoint == nil {
			t.Fatal("lost reopened job")
		}
		if _, err := loadControl(v, "expired"); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("expiry blocked: %v", err)
		}
		return nil
	}))
}

func drainExpired(t *testing.T, e *executor) {
	event := command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(time.Hour).UnixNano()}
	for {
		receipt := applyEvent(t, e, event, workerChoices(e, 2))
		var result pruneResult
		must(t, json.Unmarshal(receipt.Result, &result))
		if result.Next == 0 {
			return
		}
		event.Ordinal = result.Next
	}
}

func TestFreshSeedCheckpoints(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.submit(spec("worker"))
	grant := env.start("m", "s")
	e, _, _ := migrateCommands(t, env)
	var owners []uint64
	verify := observeAssets(t, e)
	for generation := int64(1); generation <= 3; generation++ {
		p := contract.CheckpointPublication{Ref: grant, Machine: "m", Session: "s", Checkpoint: contract.FileCheckpoint{Generation: generation, Files: contract.FileManifest{"state": ref(int(generation))}}, Marker: ref(4)}
		got, _, err := workerCommand(t, e, command.PublishCheckpoint, p, 2)
		must(t, err)
		var ack contract.CheckpointAck
		must(t, json.Unmarshal(got.Result, &ack))
		if !ack.Accepted {
			t.Fatalf("checkpoint %d: %+v", generation, ack)
		}
		owners = append(owners, e.data.Current().Sequence)
	}
	verify()
	code := 0
	_, _, err := workerCommand(t, e, command.Complete, contract.AttemptResult{Ref: grant, Machine: "m", Session: "s", Success: true, ExitCode: &code, Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute}, 2)
	must(t, err)
	verify()
	drainFileRenewals(t, e)
	drainExpired(t, e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		for _, owner := range owners {
			for _, space := range []paged.Space{paged.Checkpoint, paged.LaunchFiles} {
				r, err := v.Seek(paged.Key{Space: space, Owner: owner})
				if err != nil && err != io.EOF {
					return err
				}
				if r.Owner == owner && r.Space == space {
					t.Fatalf("checkpoint payload survived: %v", r.Key)
				}
			}
		}
		return nil
	}))
}

func TestCancelledSubmissionLinks(t *testing.T) {
	t.Parallel()
	e, _, _ := migrateCommands(t, newEnv(t))
	s := spec("never")
	s.SubmissionKey = "cancel"
	jobCommandAt(t, e, command.Request{Op: command.CancelKey}, map[string]string{"project": s.Project, "submission_key": s.SubmissionKey}, workerChoices(e, 2))
	receipt, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
	var id string
	must(t, json.Unmarshal(receipt.Result, &id))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		j, err := loadControl(v, id)
		if err != nil {
			return err
		}
		if j.State != contract.StateCancelled {
			t.Fatalf("state: %v", j.State)
		}
		key, err := store.PagedData(v, store.Jobs, id)
		if err != nil {
			return err
		}
		row := store.RowNumber(key)
		_, err = readLinks(v, row)
		return err
	}))
}

func longBindingFixture(t *testing.T) (*env, *executor) {
	t.Helper()
	env := newEnv(t)
	s := spec("large")
	s.Project = strings.Repeat("a", 2<<20)
	s.SubmissionKey = "bound"
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"large", "large-next", "later"} {
			jobSpec := s
			if id == "later" {
				jobSpec = spec("later")
			} else if id == "large-next" {
				jobSpec.SubmissionKey = "bound-next"
			}
			if err := tx.PutJob(&store.Job{ID: id, Spec: jobSpec, State: contract.StateCancelled, FinishedAt: tptr(t0), Queued: t0, Revision: 1}); err != nil {
				return err
			}
		}
		if err := tx.PutSubmission(&store.Submission{Project: s.Project, Key: s.SubmissionKey, Job: "large"}); err != nil {
			return err
		}
		return tx.PutSubmission(&store.Submission{Project: s.Project, Key: "bound-next", Job: "large-next"})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	return env, e
}

func TestDetachedLongBinding(t *testing.T) {
	t.Parallel()
	_, e := longBindingFixture(t)
	drainExpired(t, e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		for _, table := range []string{store.Jobs, store.Submissions} {
			if _, more, err := store.NextRow(v, table, paged.Key{}); err != nil || more {
				t.Fatalf("retained %s: %v", table, err)
			}
		}
		return nil
	}))
}

// Pause at the point where the paged reader has pinned its input root.
type expiryPinContext struct {
	context.Context
	meter *paged.ReadMeter
	onPin func()
}

func (c expiryPinContext) Value(key any) any {
	v := c.Context.Value(key)
	if meter, ok := v.(*paged.ReadMeter); ok && meter == c.meter {
		c.onPin()
	}
	return v
}

func TestDetachedLongBindingLeavesWriterFree(t *testing.T) {
	t.Parallel()
	env, e := longBindingFixture(t)
	must(t, e.ensureRetention(t.Context()))
	m := readMember(t, env, e)
	m.cluster = "test"
	in, err := (command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(time.Hour).UnixNano()}).Input()
	must(t, err)
	decide := func(ctx context.Context) (shared.Candidate, error) {
		f, err := m.choices(2, 0)
		if err != nil {
			return shared.Candidate{}, err
		}
		c, _, err := m.Decide(ctx, 2, in, io.NewSectionReader(bytes.NewReader(nil), 0, 0), f, true, nil)
		return c, err
	}
	var meter paged.ReadMeter
	pinned, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := decide(expiryPinContext{Context: meter.Context(ctx), meter: &meter, onPin: sync.OnceFunc(func() {
			close(pinned)
			<-resume
		})})
		finished <- err
	}()
	select {
	case <-pinned:
	case err := <-finished:
		t.Fatalf("expiry finished before pinning: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	checkin := make(chan error, 1)
	checkinStart := time.Now()
	go func() {
		c := workerRound(1)
		c.Sample.At = env.clock.Now()
		_, err := m.Checkin(ctx, c)
		checkin <- err
	}()
	select {
	case err := <-checkin:
		must(t, err)
		t.Logf("check-in while the expiry pin was paused: %v", time.Since(checkinStart))
	case <-ctx.Done():
		t.Fatal("check-in waited for expiry preparation")
	}
	submitted := make(chan error, 1)
	go func() {
		_, err := m.Submit(ctx, contract.SubmitRequest{Spec: spec("during-expiry")})
		submitted <- err
	}()
	select {
	case err := <-submitted:
		must(t, err)
	case <-ctx.Done():
		t.Fatal("submit waited for expiry preparation")
	}
	unblock()
	select {
	case err := <-finished:
		if !errors.Is(err, paged.ErrBase) {
			t.Fatalf("expiry used a stale base: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		_, err := loadControl(v, "large")
		return err
	}))
	var retryMeter paged.ReadMeter
	start := time.Now()
	c, err := decide(retryMeter.Context(ctx))
	must(t, err)
	t.Logf("long binding read %d bytes, total %v, writer wait %v, prepare and execute %v, publish %v",
		retryMeter.Bytes.Load(), time.Since(start), c.Timing.Wait, c.Timing.Prepare, c.Timing.Apply)
	if retryMeter.Bytes.Load() < 2<<20 {
		t.Fatal("expiry did not read the large binding")
	}
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		if _, err := loadControl(v, "large"); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("fresh expiry did not detach the long binding: %v", err)
		}
		return nil
	}))
}

type expiryOverlapOwner struct {
	memberOwner
	overlap func(command.Event) func()
}

func (o expiryOverlapOwner) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (shared.Candidate, paged.Root, error) {
	if in.Op == command.Prune {
		if publish := o.overlap(in.Event); publish != nil {
			publish()
		}
	}
	return o.memberOwner.Decide(ctx, term, in, src, f, background, fence)
}

func TestRetentionPacesAgainstForegroundReplies(t *testing.T) {
	t.Parallel()
	var pace retentionPace
	ctx := t.Context()
	must(t, pace.wait(ctx))
	pace.beginRequest()
	pace.beginRequest()
	waiting := make(chan struct{}, 1)
	admitted := make(chan error, 1)
	go func() { admitted <- pace.wait(writerWaitContext{Context: ctx, waiting: waiting}) }()
	select {
	case <-waiting:
	case err := <-admitted:
		t.Fatalf("publication proceeded before a foreground reply: %v", err)
	}
	pace.endRequest()
	must(t, <-admitted)

	cancelled, cancel := context.WithCancel(ctx)
	go func() { admitted <- pace.wait(writerWaitContext{Context: cancelled, waiting: waiting}) }()
	select {
	case <-waiting:
	case err := <-admitted:
		t.Fatalf("publication reused the same foreground progress: %v", err)
	}
	cancel()
	if err := <-admitted; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait: %v", err)
	}
	pace.endRequest()
	must(t, pace.wait(ctx))
	must(t, pace.wait(ctx))
}

func TestExpiryAdvancesPastOverlappingPublications(t *testing.T) {
	t.Parallel()
	env, e := longBindingFixture(t)
	env.clock.Advance(RecordRetention + time.Hour)
	must(t, e.ensureRetention(t.Context()))
	m := readMember(t, env, e)
	m.cluster = "test"
	var last uint64
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		key, err := store.PagedData(v, store.Jobs, "large-next")
		last = uint64(store.RowNumber(key))
		return err
	}))
	var round uint64
	owner := m.memberOwner
	journal := false
	m.memberOwner = expiryOverlapOwner{memberOwner: owner, overlap: func(event command.Event) func() {
		if event.Phase == pruneEvents {
			journal = true
			if status := m.RecordRetentionHealth(); status.State != "pruning_history" || status.FamiliesDetached != 1 {
				t.Fatalf("journal pruning began before independent family retirement: %+v", status)
			}
		}
		if event.Phase != pruneDetached || event.Ordinal > last {
			return nil
		}
		return func() {
			round++
			if round > 2 {
				t.Fatal("expiry retried a contested scan position")
			}
			c := workerRound(round)
			c.Sample.At = env.clock.Now()
			_, err := m.Checkin(t.Context(), c)
			must(t, err)
		}
	}}
	must(t, m.PruneRecords(t.Context()))
	if round != 2 || !journal {
		t.Fatalf("overlapping check-ins = %d, journal reached = %t", round, journal)
	}
	check := func(contestedPresent bool) {
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			for _, id := range []string{"large", "large-next", "later"} {
				_, err := loadControl(v, id)
				want := contestedPresent && id != "later"
				if (want && err != nil) || (!want && !errors.Is(err, paged.ErrMissing)) {
					t.Fatalf("job %q, expected present=%t: %v", id, want, err)
				}
			}
			return nil
		}))
	}
	check(true)
	m.memberOwner = owner
	must(t, m.PruneRecords(t.Context()))
	check(false)
}

func TestDetachedPreUpgradeInlineJob(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	e, _, _ := migrateCommands(t, env)
	s := spec("inline")
	s.SubmissionKey = "inline"
	got, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
	var id string
	must(t, json.Unmarshal(got.Result, &id))
	c := workerRound(1)
	c.ControlBytes, c.SetupPermits = contract.ControlBytes, 1
	c.Sample.At = time.Unix(0, workerChoices(e, 2).Clock)
	checkinCommand(t, e, c, 2)
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	c.Round++
	c.Sample.Sequence++
	c.Sample.At = time.Unix(0, workerChoices(e, 2).Clock)
	c.Staged = checkinCommand(t, e, c, 2).Offers
	if len(c.Staged) != 1 {
		t.Fatalf("inline job offers: %v", c.Staged)
	}
	c.Round++
	c.Sample.Sequence++
	c.Sample.At = time.Unix(0, workerChoices(e, 2).Clock)
	launch := find(checkinCommand(t, e, c, 2), contract.ActStart)
	if launch == nil || launch.Ref.Job != id {
		t.Fatal("inline job did not start")
	}
	code := 0
	_, _, err := workerCommand(t, e, command.Complete, contract.AttemptResult{
		Ref: launch.Ref, Machine: c.Machine, Session: c.Session, Success: true,
		ExitCode: &code, Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute,
	}, 2)
	must(t, err)
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		key, err := store.PagedData(b.View(), store.Jobs, id)
		if err != nil {
			return err
		}
		job, err := loadControl(b.View(), id)
		if err != nil {
			return err
		}
		if job.SpecRef != 0 || job.Attempt != 1 {
			t.Fatalf("fixture is not an inline job with a completed grant: spec=%d attempt=%d", job.SpecRef, job.Attempt)
		}
		// Older inline publications did not persist compact live references.
		return b.Delete(store.JobLinksKey(store.RowNumber(key)))
	})
	must(t, e.ensureRetention(t.Context()))
	drainExpired(t, e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		for table, key := range map[string]string{
			store.Jobs: id, store.Submissions: store.SubmissionID(s.Project, s.SubmissionKey),
			store.Attempts: store.AttemptID(launch.Ref),
		} {
			if _, err := store.PagedData(v, table, key); !errors.Is(err, paged.ErrMissing) {
				t.Fatalf("pre-upgrade inline job left %s behind: %v", table, err)
			}
		}
		return v.Verify()
	}))
}

func TestExpiryRequiresInlineCreationLedger(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"marked", "legacy-intact", "legacy-pruned"} {
		t.Run(state, func(t *testing.T) {
			env := newEnv(t)
			producer := spec("producer")
			producer.Outputs = map[string]string{"out": "out"}
			upstream := env.submit(producer)
			run := env.start("m", "s")
			if run.Job != upstream.ID {
				t.Fatal(run)
			}
			must(t, env.complete("m", "s", run, false, contract.OutcomeJobFault, nil))
			e, _, _ := migrateCommands(t, env)
			consumer := spec("consumer")
			consumer.After = &contract.PieceDependency{Job: upstream.ID, Outputs: map[string]string{"in": "out"}}
			got, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, consumer, workerChoices(e, 2))
			var id string
			must(t, json.Unmarshal(got.Result, &id))
			editRetentionFixture(t, e, func(b *paged.Batch) error {
				v := b.View()
				job, err := loadControl(v, id)
				if err != nil {
					return err
				}
				if job.SpecRef != 0 || job.State != contract.StateFailed || job.FinishedAt == nil || !job.FinishedAt.Equal(job.Queued) {
					t.Fatalf("expected an inline job queued and failed in one decision, got spec=%d state=%s queued=%v finished=%v",
						job.SpecRef, job.State, job.Queued, job.FinishedAt)
				}
				key, err := store.PagedData(v, store.Jobs, id)
				if err != nil {
					return err
				}
				if state == "marked" {
					return nil
				}
				if err := b.Delete(store.JobLinksKey(store.RowNumber(key))); err != nil {
					return err
				}
				if state == "legacy-pruned" {
					return nil
				}
				first, err := firstRow(v, store.Ledger, "job", id)
				if err != nil {
					return err
				}
				// Reconstruct the pre-index history with both transitions
				// at the same decision time. The pruned case above retains
				// only the terminal entry published by the current executor.
				var failure contract.LedgerEntry
				if err := readJSON(v, store.Column(store.Ledger, first, "data"), &failure); err != nil {
					return err
				}
				_, err = store.EditPaged(b, v.Root().Sequence+1, t0.UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
					creation := contract.LedgerEntry{At: job.Queued, Kind: "state", State: string(contract.StateQueued)}
					return true, errors.Join(tx.PruneRow(store.Ledger, first),
						tx.Ledger((*store.PagedJob)(job), creation, 0), tx.Ledger((*store.PagedJob)(job), failure, 0))
				})
				return err
			})
			drainExpired(t, e)
			must(t, e.data.Read(t.Context(), func(v *paged.View) error {
				_, err := loadControl(v, id)
				pruned := state == "legacy-pruned"
				if (pruned && err != nil) || (!pruned && !errors.Is(err, paged.ErrMissing)) {
					t.Fatalf("job after expiry (creation entry pruned=%t): %v", pruned, err)
				}
				return nil
			}))
		})
	}
}

func TestCompletionRetryWithOrphanReceipt(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	s := spec("accepted")
	s.Outputs = map[string]string{"out": "out"}
	env.submit(s)
	attempt := env.start("m", "s")
	out := ref(7)
	env.blobs.add(out)
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	m := readMember(t, env, e)
	code := 0
	result := contract.AttemptResult{Ref: attempt, Machine: "m", Session: "s", Success: true, ExitCode: &code,
		Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute, Outputs: contract.FileManifest{"out": out}}
	must(t, m.Complete(t.Context(), result))
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		_, err := store.EditPaged(b, b.View().Root().Sequence+1, env.clock.Now().UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
			for table, id := range map[string]string{store.Jobs: attempt.Job, store.Attempts: store.AttemptID(attempt)} {
				key, err := store.PagedData(b.View(), table, id)
				if err != nil {
					return false, err
				}
				if err := tx.PruneRow(table, store.RowNumber(key)); err != nil {
					return false, err
				}
			}
			return true, nil
		})
		return err
	})
	env.blobs.expire(out)
	before := e.data.Current()
	must(t, m.Complete(t.Context(), result))
	if e.data.Current() != before {
		t.Fatal("completion retry changed the projection")
	}
	result.Run++
	if err := m.Complete(t.Context(), result); !errors.Is(err, command.ErrConflict) {
		t.Fatalf("different completion digest returned %v", err)
	}
}

func editRetentionFixture(t *testing.T, e *executor, edit func(*paged.Batch) error) {
	t.Helper()
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, e.data.Update(t.Context(), base, next, edit))
}

func TestDetachedImportedHistory(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	// A cutover job already has a v7 row, but no creation ledger entry.
	queued := t0.Add(-time.Hour)
	jobSpec := spec("task")
	err := env.q.write(func(tx *store.Tx) error {
		for _, id := range []string{"cancelled", "unstarted", "before-seed"} {
			if err := tx.PutJob(&store.Job{ID: id, Spec: jobSpec, Fingerprint: store.Fingerprint(jobSpec),
				State: contract.StateQueued, Revision: 1, Attempt: 1, Queued: queued, WaitingSince: queued}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	_, err = env.q.Cancel(t.Context(), "before-seed")
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	jobCommandAt(t, e, command.Request{Op: command.Cancel, First: "cancelled"}, nil, workerChoices(e, 2))
	page, err := readMember(t, env, e).Ledger(t.Context(), "cancelled", 0, -1, 100)
	must(t, err)
	if page.Complete || len(page.Entries) != 1 || page.Entries[0].State != string(contract.StateCancelled) {
		t.Fatalf("expected cancellation without a creation entry: %+v", page)
	}

	drainExpired(t, e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		for _, id := range []string{"cancelled", "before-seed"} {
			if _, err := loadControl(v, id); !errors.Is(err, paged.ErrMissing) {
				t.Fatalf("verified import %q did not expire: %v", id, err)
			}
		}
		return nil
	}))
}

// An actual writer can introduce new payloads without changing a list
// in the test. Every decision-owned range must have a durable job owner.
func observeAssets(t *testing.T, e *executor) func() {
	seen := map[paged.Key]bool{}
	e.data.ObserveBind = func(k paged.Key) {
		switch k.Space {
		case paged.Configuration, paged.Fact, paged.Receipt, paged.Fence, paged.Counter, paged.Event, paged.Log, paged.History, paged.Piece, paged.Column, paged.Lookup, paged.Work, paged.Worker, paged.RetiredSession, paged.Extension, paged.Demand, paged.DemandMember, paged.Expiry, paged.Maintenance, paged.Receiver, paged.Delivery, paged.Fragment, paged.Attempt:
			return
		}
		if k.Owner > 0 && k.Owner < 1<<63 {
			seen[paged.Key{Space: k.Space, Owner: k.Owner}] = true
		}
	}
	return func() {
		t.Helper()
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			prefix := maintenanceKey(jobAssets, 0)
			for r, err := v.Seek(prefix); ; r, err = v.Next(r.Key) {
				if err == io.EOF || err == nil && (r.Space != prefix.Space || r.Owner != prefix.Owner) {
					break
				}
				if err != nil {
					return err
				}
				var keys []paged.Key
				if err := readJSON(v, r.Key, &keys); err != nil {
					return err
				}
				for _, k := range keys {
					delete(seen, k)
				}
			}
			for k := range seen {
				t.Errorf("published job payload without an owner: %v", k)
			}
			return nil
		}))
	}
}

func TestHistoricalFamilyDoesNotBlockExpiry(t *testing.T) {
	t.Parallel()
	for _, ageJournal := range []bool{false, true} {
		t.Run(fmt.Sprintf("aged=%t", ageJournal), func(t *testing.T) {
			env := newEnv(t)
			keyed := spec("historical")
			keyed.SubmissionKey = "historical"
			historical := env.submit(keyed)
			_, err := env.q.Cancel(t.Context(), historical.ID)
			must(t, err)
			e, _, _ := migrateCommands(t, env)
			editRetentionFixture(t, e, func(b *paged.Batch) error {
				return b.Delete(store.SeedExpiryKey())
			})
			if ageJournal {
				editRetentionFixture(t, e, func(b *paged.Batch) error {
					_, err := store.EditPaged(b, b.View().Root().Sequence+1, t0.UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
						for row, more, err := store.NextRow(b.View(), "changes", paged.Key{}); more || err != nil; row, more, err = store.NextRow(b.View(), "changes", paged.Key{}) {
							if err != nil {
								return false, err
							}
							if err := tx.PruneRow("changes", row); err != nil {
								return false, err
							}
						}
						return true, nil
					})
					return err
				})
			}
			submit := func(name string) string {
				out, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, spec(name), workerChoices(e, 2))
				var id string
				must(t, json.Unmarshal(out.Result, &id))
				jobCommandAt(t, e, command.Request{Op: command.Cancel, First: id}, nil, workerChoices(e, 2))
				return id
			}
			partial, eligible := submit("partial"), submit("eligible")
			editRetentionFixture(t, e, func(b *paged.Batch) error {
				_, err := store.EditPaged(b, b.View().Root().Sequence+1, t0.UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
					return true, store.LookupRows(b.View(), store.Ledger, "job", partial, func(row int64) error {
						return tx.PruneRow(store.Ledger, row)
					})
				})
				return err
			})
			drainExpired(t, e)
			must(t, e.data.Read(t.Context(), func(v *paged.View) error {
				for _, id := range []string{historical.ID, partial} {
					if _, err := loadJob(v, id); err != nil {
						t.Fatalf("lost retained job %q: %v", id, err)
					}
				}
				if _, err := loadJob(v, eligible); !errors.Is(err, paged.ErrMissing) {
					t.Fatalf("unrelated family did not drain: %v", err)
				}
				if _, err := store.PagedData(v, store.Submissions, store.SubmissionID(keyed.Project, keyed.SubmissionKey)); err != nil {
					t.Fatal(err)
				}
				return v.Verify()
			}))
			dir := t.TempDir()
			must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(dir, "projection.db")))
			var report bytes.Buffer
			must(t, RehearseUpgrade(t.Context(), dir, &report))
			for _, finding := range []string{
				fmt.Sprintf("id=%q reader=ExpiryEvidence reason=%q", historical.ID, "missing verified conversion attempt and ledger baseline"),
				fmt.Sprintf("id=%q reader=ExpiryEvidence reason=%q", partial, "missing creation ledger entry"),
			} {
				if !strings.Contains(report.String(), finding) {
					t.Fatalf("missing %s in %s", finding, &report)
				}
			}
		})
	}
}

func TestDetachedCompletionReceipts(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	past := t0.Add(-2 * RecordRetention)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"old", "retained", "reopened"} {
			j := &store.Job{ID: id, Spec: spec("task"), Notify: "done", State: contract.StateFailed, Queued: past, FinishedAt: &past, Revision: 1}
			if id == "retained" {
				j.FinishedAt = tptr(t0.Add(-contract.WebhookRetention + time.Nanosecond))
			}
			if err := tx.PutJob(j); err != nil {
				return err
			}
			if err := tx.RecordCompletion(id, contract.WebhookOutcome{Delivered: true}); err != nil {
				return err
			}
			if id == "reopened" {
				j.State, j.FinishedAt, j.WaitingSince = contract.StateQueued, nil, t0
				if err := tx.PutJob(j); err != nil {
					return err
				}
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	// Give the retained job an older finish than its separate receipt.
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		_, err := store.EditPaged(b, b.View().Root().Sequence+1, t0.UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
			j, err := loadControl(b.View(), "retained")
			if err != nil {
				return false, err
			}
			j.FinishedAt = &past
			return true, tx.PutJob((*store.PagedJob)(j))
		})
		return err
	})
	must(t, e.ensureRetention(t.Context()))
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(-RecordRetention).UnixNano()}, workerChoices(e, 2))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		for _, id := range []string{"old", "retained", "reopened"} {
			var outcome contract.WebhookOutcome
			ok, err := pagedRow(v, store.CompletionDeliveries, id, &outcome)
			if err != nil || ok != (id != "old") || ok && !outcome.Delivered {
				t.Fatalf("%s receipt present=%t outcome=%+v err=%v", id, ok, outcome, err)
			}
		}
		return v.Verify()
	}))
}

func TestRetentionAuditSealedHistory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	env := newEnv(t)
	job := env.submit(spec("conversion"))
	grant := env.start("m", "s")
	must(t, env.complete("m", "s", grant, true, contract.OutcomeAccepted, nil))
	env.checkin("m", "s")
	env.checkin("m", "s")
	j, err := env.q.db.StartJournal()
	must(t, err)
	t.Cleanup(func() { j.Close() })
	historyDir := t.TempDir()
	seedPath := filepath.Join(historyDir, "seed.db")
	_, err = j.BackupSeed(ctx, memberfs.Paths{Queue: seedPath, Log: filepath.Join(historyDir, "log.db")})
	must(t, err)
	seed, err := store.OpenSeed(seedPath)
	must(t, err)
	t.Cleanup(func() { seed.Close() })
	memberDir := filepath.Join(historyDir, "member")
	must(t, os.Mkdir(memberDir, 0700))
	e := testExecutor(t, memberDir)
	must(t, seed.ConvertSeed(ctx, e.data))
	root := e.data.Current()
	cluster := fmt.Sprintf("%x", root.Cluster)
	manifest := func() store.Manifest {
		return store.Manifest{Cluster: cluster, Membership: []byte("test-voter"), Inventory: strings.NewReader("test-inventory")}
	}
	later := env.submit(spec("during conversion"))
	_, err = env.q.Cancel(ctx, later.ID)
	must(t, err)
	must(t, j.FinishSeed(ctx, seed, e.data, manifest()))
	root = e.data.Current()
	logRoot, err := os.OpenRoot(t.TempDir())
	must(t, err)
	defer logRoot.Close()
	identity, err := j.IssueSeed(ctx, 1, manifest(), e.data, logRoot, func(_ *os.Root, _ store.ReplicaID, bind func() error) error {
		return bind()
	})
	must(t, err)
	must(t, seed.Close())
	copyFixtureDB(t, env.cfg.DB, filepath.Join(historyDir, "queue.db"))
	copyFixtureDB(t, seedPath, filepath.Join(e.scratch, "seed.db"))

	pin, err := store.SeedPin(seedPath)
	must(t, err)
	verified := false
	must(t, store.ConversionHistory(ctx, historyDir, cluster, pin, func(int64, bool) {}, func(sequence uint64, tx *store.Tx) error {
		baseline, found, err := tx.ConversionJob(job.ID)
		if err != nil || !found || !slices.Equal(baseline.Attempts, []string{store.AttemptID(grant)}) || len(baseline.Ledger) == 0 || sequence != root.Sequence {
			t.Fatalf("invalid conversion history: seq=%d found=%t baseline=%+v err=%v", sequence, found, baseline, err)
		}
		if _, found, err := tx.ConversionJob(later.ID); err != nil || !found {
			t.Fatalf("sealed seed omitted final journal tail: found=%t err=%v", found, err)
		}
		verified = true
		return nil
	}))
	if !verified {
		t.Fatal("conversion was not verified")
	}

	// Use the same member and sealed source paths the serving pass opens.
	jobCommandAt(t, e, command.Request{Op: command.SetSetting, First: "serving"}, true, workerChoices(e, 2))
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		if err := b.Delete(store.SeedExpiryKey()); err != nil {
			return err
		}
		for _, id := range []string{job.ID, later.ID} {
			key, err := store.PagedData(b.View(), store.Jobs, id)
			if err != nil {
				return err
			}
			if err := b.Delete(store.JobLinksKey(store.RowNumber(key))); err != nil {
				return err
			}
		}
		_, err := store.EditPaged(b, b.View().Root().Sequence+1, t0.UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
			row, err := store.PagedData(b.View(), store.Attempts, store.AttemptID(grant))
			if err != nil {
				return false, err
			}
			return true, tx.PruneRow(store.Attempts, store.RowNumber(row))
		})
		return err
	})
	dir := t.TempDir()
	must(t, paged.CopySeed(ctx, e.scratch, filepath.Join(dir, "projection.db")))
	var report bytes.Buffer
	must(t, RehearseUpgrade(ctx, dir, &report, historyDir))
	for _, fragment := range []string{"conversion=verified", "missing conversion attempt", "status=complete"} {
		if !strings.Contains(report.String(), fragment) {
			t.Fatalf("missing %q: %s", fragment, &report)
		}
	}
	// The locked source matches the projection's sealed conversion, but one
	// converted job has subsequently lost its grant. Expire only its intact
	// neighbor, then ensure a second pass doesn't reimport conversion facts.
	jobCommandAt(t, e, command.Request{Op: command.SetSetting, First: "serving"}, true, workerChoices(e, 2))
	var snapshot bytes.Buffer
	must(t, e.data.WriteBackup(ctx, func(_ context.Context, _ paged.Root, write func(io.Writer) error) error {
		return write(&snapshot)
	}))
	restored := testExecutor(t, t.TempDir())
	must(t, restored.data.InstallCommitted(ctx, &snapshot, e.data.Current()))
	must(t, restored.data.PrepareIndex(ctx))
	copyFixtureDB(t, seedPath, filepath.Join(restored.scratch, "seed.db"))
	m := readMember(t, env, restored)
	m.config.DB = filepath.Join(historyDir, "queue.db")
	restored.retentionSource = identity
	restored.retentionSource.Manifest[0] ^= 1
	before := restored.data.Current()
	if err := m.confirmRetentionHistory(ctx); !errors.Is(err, store.ErrManifest) || restored.data.Current() != before {
		t.Fatalf("mismatched source seal published evidence: %v", err)
	}
	restored.retentionSource = identity
	alert := contract.Alert{Code: "fixture_alert", Machine: "fixture", Since: env.clock.Now()}
	restored.alerts = func(contract.View) []contract.Alert { return []contract.Alert{alert} }
	must(t, restored.ensureRetention(ctx))
	var opened contract.HealthDelivery
	_, err = m.DeliverHealth(ctx, func(_ context.Context, row contract.HealthDelivery) error {
		opened = row
		return nil
	})
	must(t, err)
	if opened.ID == "" {
		t.Fatal("health obligation was not opened before history import")
	}
	must(t, m.confirmRetentionHistory(ctx))

	// After confirmation, the committed witnesses travel with every backup.
	// Recover from the snapshot and member identity without either source DB.
	must(t, restored.data.WriteBackup(ctx, func(_ context.Context, _ paged.Root, write func(io.Writer) error) error {
		return write(&snapshot)
	}))
	e = testExecutor(t, t.TempDir())
	must(t, e.data.InstallCommitted(ctx, &snapshot, restored.data.Current()))
	must(t, e.data.PrepareIndex(ctx))
	e.retentionSource = identity
	m = readMember(t, env, e)
	m.config.DB = filepath.Join(e.scratch, "missing-source.db")
	env.clock.Advance(RecordRetention + time.Hour)
	must(t, m.PruneRecords(ctx))
	status := m.RecordRetentionHealth()
	if status.FamiliesDetached != 1 || status.FamiliesDeferred != 1 || status.ConversionUnverified {
		t.Fatalf("retention progress: %+v", status)
	}
	e.alerts = func(contract.View) []contract.Alert { return nil }
	var closed contract.HealthDelivery
	_, err = m.DeliverHealth(ctx, func(_ context.Context, row contract.HealthDelivery) error {
		closed = row
		return nil
	})
	must(t, err)
	if closed.ID != opened.ID || !closed.Closing {
		t.Fatalf("expiry or backup lost open health obligation: %+v", closed)
	}
	imported := e.data.Current()
	must(t, m.confirmRetentionHistory(ctx))
	if e.data.Current() != imported {
		t.Fatal("retry published conversion evidence twice")
	}
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		if _, err := loadJob(v, job.ID); err != nil {
			t.Fatalf("proof for an older snapshot expired an ambiguous job: %v", err)
		}
		if _, err := loadJob(v, later.ID); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("verified imported job did not expire: %v", err)
		}
		if marker, err := v.Seek(historyEvidenceKey(later.ID)); err != nil && err != io.EOF || marker.Key == historyEvidenceKey(later.ID) {
			t.Fatalf("detached family left import evidence: %v %v", marker.Key, err)
		}
		return v.Verify()
	}))
	err = store.ConversionHistory(ctx, historyDir, cluster, "another-pin", func(int64, bool) {}, func(uint64, *store.Tx) error {
		t.Fatal("accepted a different projection's seed")
		return nil
	})
	if !errors.Is(err, store.ErrManifest) {
		t.Fatal(err)
	}
}

func TestRetentionLeavesMigratedFamilyPauseWriterFree(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	env := newEnv(t)
	s := fanOutSpec()
	s.FanOut.Pieces = nil
	for i := range 256 {
		s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprintf("piece-%03d", i)})
	}
	parent := env.submit(s)
	// Convert an actual standalone shared-input manifest. The pieces below
	// share the same immutable delivery value, without duplicating its bytes.
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		j, err := tx.Job(parent.ID)
		if err != nil {
			return err
		}
		input := contract.SharedInput{SHA256: ref(1).SHA256, SizeBytes: 1, Manifest: contract.FileManifest{}}
		padding := strings.Repeat("segment/", 256)
		for i := range 1024 {
			input.Manifest[fmt.Sprintf("%s%04d", padding, i)] = ref(i + 1)
		}
		j.Spec.SharedInputs = map[string]contract.SharedInput{"archive": input}
		return tx.PutJob(j)
	})
	must(t, err)
	limits := paged.Limits{DiskBytes: 2 << 30, SnapshotBytes: 128 << 20, PinnedBytes: 1 << 30, Lifetime: time.Minute}
	e, _, _ := migrateInto(t, env, executorWithLimits(t, t.TempDir(), limits))
	var manifestBytes int64
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		key, err := store.PagedData(b.View(), store.Jobs, parent.ID)
		if err != nil {
			return err
		}
		source := paged.Key{Space: paged.JobSpec, Owner: key.Seq, Seq: 2}
		record, err := b.View().Seek(source)
		if err != nil || record.Key != source {
			return errors.Join(err, paged.ErrMissing)
		}
		manifestBytes = record.Size
		if err := b.Delete(store.JobLinksKey(store.RowNumber(key))); err != nil {
			return err
		}
		for _, id := range parent.FanOut.Children {
			key, err := store.PagedData(b.View(), store.Jobs, id)
			if err != nil {
				return err
			}
			dest := paged.Key{Space: paged.JobSpec, Owner: key.Seq, Seq: 2}
			if err := b.Link(dest, 0, source); err != nil {
				return err
			}
			if err := b.Delete(store.JobLinksKey(store.RowNumber(key))); err != nil {
				return err
			}
		}
		return nil
	})
	if manifestBytes < 2<<20 || len(parent.FanOut.Children) != 256 {
		t.Fatalf("fixture has %d pieces and %d shared bytes", len(parent.FanOut.Children), manifestBytes)
	}
	jobCommandAt(t, e, command.Request{Op: command.SetSetting, First: "serving"}, true, workerChoices(e, 2))
	must(t, e.primePlanner(ctx, 2))
	m := readMember(t, env, e)
	must(t, m.PruneRecords(ctx))

	in, raw := captureAdmin(t, command.Request{Op: command.Pause, First: parent.ID}, contract.PauseJobRequest{Reason: "hold"})
	f, err := m.choices(2, 0)
	must(t, err)
	meter := paged.ReadMeter{Space: paged.JobSpec}
	candidate, _, err := m.Decide(meter.Context(ctx), 2, in, io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw))), f, false, nil)
	must(t, err)
	hold := candidate.Timing.Prepare + candidate.Timing.Apply
	t.Logf("migrated family pause: writer hold=%s (publication=%s), read=%d B, job-spec pages=%d, manifest=%d B", hold, candidate.Timing.Apply, meter.Bytes.Load(), meter.SpacePages.Load(), manifestBytes)
	if candidate.Timing.Apply >= time.Second || meter.Bytes.Load() >= manifestBytes {
		t.Fatalf("pause publication held the writer for %s and read %d bytes with a %d-byte manifest", candidate.Timing.Apply, meter.Bytes.Load(), manifestBytes)
	}
	if e.retention.image.Load() == nil {
		t.Fatal("serving retention did not install its control image")
	}
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		for _, id := range append([]string{parent.ID}, parent.FanOut.Children...) {
			j, err := loadControl(v, id)
			if err != nil {
				return err
			}
			if j.State != contract.StatePaused {
				return fmt.Errorf("job %q is %s after the family pause", id, j.State)
			}
		}
		return nil
	}))
}
