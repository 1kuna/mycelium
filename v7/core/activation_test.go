package core

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// Use a consistent online backup, never a live member directory.
// The restore is deliberately excluded from the activation measurement.
func TestActivationCopy(t *testing.T) {
	dir := os.Getenv("MYCE_PROJECTION_COPY")
	if dir == "" {
		t.Skip("requires an offline projection copy")
	}
	measureCopy(t, dir)
}

func measureCopy(t *testing.T, dir string) {
	scratch := t.TempDir()
	limits := paged.Limits{DiskBytes: 1 << 40, SnapshotBytes: 256 << 30, PinnedBytes: 512 << 30, Lifetime: time.Hour}
	data, err := paged.RehearseCopy(t.Context(), dir, scratch, limits)
	must(t, err)
	defer data.Close()
	measureActivation(t, newCommandExecutor(data, scratch, nil, nil))
}

func measureActivation(t *testing.T, e *executor) {
	ctx := t.Context()
	must(t, e.data.PrepareIndex(ctx))
	var live, finished int
	owner := &terminalOwner{clock: contract.SystemClock{}, ctx: ctx, term: e.data.Current().Term, exec: e}
	m := &Member{memberOwner: owner, exec: e, clock: owner.clock}
	must(t, e.data.ReadActivation(ctx, func(v *paged.View) error {
		if active, err := hasJobFacts(v); err != nil {
			return err
		} else if active {
			t.Fatal("copy is already activated")
		}
		if err := readWorkerJSON(v, readinessKey, &m.opened); err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		return nil
	}))
	start := time.Now()
	err := m.activate(ctx, owner.term)
	var partial partialRecords
	if errors.As(err, &partial) {
		t.Logf("legacy_partial=%d first=%v", len(partial), []string(partial[:min(5, len(partial))]))
		t.FailNow()
	}
	must(t, err)
	t.Log("legacy_partial=0")
	elapsed := time.Since(start)
	must(t, e.data.ReadActivation(ctx, func(v *paged.View) error {
		return planRows(v, store.Jobs, func(v *paged.View, row int64) error {
			k, err := store.LiveJobData(v, row)
			if err != nil {
				return err
			}
			var j pagedJob
			if err := readJSON(v, k, &j); err != nil {
				return err
			}
			if j.State.Terminal() {
				finished++
			} else {
				live++
			}
			return nil
		})
	}))
	t.Logf("live=%d finished=%d", live, finished)
	t.Logf("activation=%v rows_per_second=%.1f", elapsed, float64(live+finished)/elapsed.Seconds())
	root := e.data.Current()
	must(t, m.activate(ctx, owner.term))
	if root != e.data.Current() {
		t.Fatal("second activation wrote a decision")
	}
}

func TestActivationBackup(t *testing.T) {
	env := newEnv(t)
	env.submit(spec("original"))
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	must(t, e.data.PrepareIndex(t.Context()))
	copyDir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(copyDir, "projection.db")))
	measureCopy(t, copyDir)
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

func TestActivationReopen(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		j := &store.Job{ID: "reopen", State: contract.StateFailed, Diagnostic: "infrastructure_retries_exhausted", Checkpoint: &store.Checkpoint{Generation: 1, Marker: ref(1), Files: contract.FileManifest{"state": ref(2)}}, FinishedAt: tptr(t0), Spec: spec("run"), Revision: 1, Queued: t0, WaitingSince: t0}
		if err := tx.PutJob(j); err != nil {
			return err
		}
		return tx.PutJob(&store.Job{ID: "expired", State: contract.StateCancelled, FinishedAt: tptr(t0), Spec: spec("expired"), Revision: 1, Queued: t0, WaitingSince: t0})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	indexJobLinks(t, e)
	jobCommandAt(t, e, command.Request{Op: command.Resume, First: "reopen"}, contract.ResumeJobRequest{}, workerChoices(e, 2))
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

func TestActivationCheckpoints(t *testing.T) {
	env := newEnv(t)
	env.submit(spec("worker"))
	grant := env.start("m", "s")
	e, _, _ := migrateCommands(t, env)
	var owners []uint64
	var verify func()
	for generation := int64(1); generation <= 3; generation++ {
		if generation == 3 {
			indexJobLinks(t, e)
			verify = observeAssets(t, e)
		}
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

func TestActivationCancelled(t *testing.T) {
	e, _, _ := migrateCommands(t, newEnv(t))
	indexJobLinks(t, e)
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
		if _, err := readLinks(v, row); err != nil {
			return err
		}
		return readJSON(v, store.JobWaitKey(row), new(store.JobWaitFields))
	}))
}

// A completed native attempt has both an advertisement and a receipt.
// The old command dropped the attempt before reaching the logs. Branch
// from every committed boundary, including the final removed job.
func TestActivationBoundaries(t *testing.T) {
	e, _, _ := migrateCommands(t, newEnv(t))
	legacyProjection(t, e)
	c := workerRound(1)
	c.ControlBytes = contract.ControlBytes
	c.SetupPermits = 1
	checkinCommand(t, e, c, 2)
	jobCommandAt(t, e, command.Request{Op: command.Submit}, spec("run"), workerChoices(e, 2))
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	c.Round++
	c.Staged = checkinCommand(t, e, c, 2).Offers
	c.Round++
	start := find(checkinCommand(t, e, c, 2), contract.ActStart)
	if start == nil {
		t.Fatal("no staged start")
	}
	ref := start.Ref
	for i := range 2 * pruneDecision {
		span := &contract.LogSpan{Stream: "combined", Offset: int64(i), Count: 1, Data: []byte("x")}
		_, _, err := workerCommand(t, e, command.AppendLogs, contract.LogBatch{Machine: c.Machine, Session: c.Session, Chunks: []contract.LogChunk{{Ref: ref, Span: span}}}, 2)
		must(t, err)
	}
	code := 0
	_, _, err := workerCommand(t, e, command.Complete, contract.AttemptResult{Ref: ref, Machine: c.Machine, Session: c.Session, Success: true, ExitCode: &code, Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute}, 2)
	must(t, err)
	cutoff := t0.Add(time.Hour).UnixNano()
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneObservations, Cutoff: cutoff}, workerChoices(e, 2))
	c.Round++
	c.Staged = nil
	c.Attempts = []contract.AttemptReport{{Ref: ref, Phase: contract.PhaseReleased}}
	id := store.AttemptID(ref)
	keys := []paged.Key{workerKey(workerLaunch, id), workerKey(workerReceipt, completePrefix+id), workerKey(workerLog, id+"/combined")}
	var next uint64
	for boundary := 0; ; boundary++ {
		copy := planCopy(t, e)
		if boundary == 1 {
			must(t, copy.data.Read(t.Context(), func(v *paged.View) error {
				if _, err := loadControl(v, ref.Job); err != nil {
					return err
				}
				if _, err := store.PagedData(v, store.Attempts, id); !errors.Is(err, paged.ErrMissing) {
					t.Fatalf("expected missing attempt: %v", err)
				}
				for _, k := range keys[:2] {
					if err := v.Copy(k, io.Discard); err != nil {
						return err
					}
				}
				return nil
			}))
		}
		if boundary > 0 && next != 0 {
			refusePartial(t, copy, ref.Job)
		} else {
			indexJobLinks(t, copy)
			checkinCommand(t, copy, c, 2)
			drainExpired(t, copy)
			must(t, copy.data.Read(t.Context(), func(v *paged.View) error {
				for _, table := range []string{store.Jobs, store.Attempts, store.Logs, store.Ledger} {
					if _, more, err := store.NextRow(v, table, paged.Key{}); more || err != nil {
						t.Fatalf("boundary %d retained %s: %v", boundary, table, err)
					}
				}
				if boundary == 0 {
					for _, key := range keys {
						if err := v.Copy(key, io.Discard); !errors.Is(err, paged.ErrMissing) {
							t.Fatalf("stranded %v: %v", key, err)
						}
					}
				}
				return v.Verify()
			}))
		}
		must(t, copy.data.Close())
		if boundary > 0 && next == 0 {
			t.Logf("verified %d old prune boundaries", boundary)
			break
		}
		receipt := applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: cutoff, Ordinal: next}, workerChoices(e, 2))
		var out pruneResult
		must(t, json.Unmarshal(receipt.Result, &out))
		next = out.Next
	}
}

// Reproduce a projection written before compact job facts existed.
func legacyProjection(t *testing.T, e *executor) {
	t.Helper()
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, e.data.Update(t.Context(), base, next, func(b *paged.Batch) error {
		prefix := store.JobLinksKey(0)
		for rec, err := b.View().Seek(prefix); ; rec, err = b.View().Seek(prefix) {
			if err == io.EOF || err == nil && (rec.Space != prefix.Space || rec.Owner != prefix.Owner) {
				return nil
			}
			if err != nil {
				return err
			}
			if err := b.Delete(rec.Key); err != nil {
				return err
			}
		}
	}))
}

func refusePartial(t *testing.T, e *executor, id string) {
	t.Helper()
	ctx := t.Context()
	before := e.data.Current()
	owner := &terminalOwner{clock: contract.SystemClock{}, ctx: ctx, term: before.Term, exec: e}
	m := &Member{memberOwner: owner, exec: e, clock: owner.clock}
	err := m.activate(ctx, before.Term)
	var partial partialRecords
	if !errors.As(err, &partial) || len(partial) != 1 || partial[0] != id || !strings.Contains(err.Error(), "legacy_partial=1") {
		t.Fatalf("expected refusal for %s: %v", id, err)
	}
	if e.data.Current() != before {
		t.Fatal("refusal changed root")
	}
	must(t, e.data.Read(ctx, func(v *paged.View) error { return v.Verify() }))
}

func TestActivationOutputs(t *testing.T) {
	env := newEnv(t)
	outputs := contract.FileManifest{}
	for i := range 13 {
		outputs[fmt.Sprint(i)] = ref(i + 1)
	}
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "outputs", Spec: spec("outputs"), Outputs: outputs, State: contract.StateSucceeded, FinishedAt: tptr(t0), Queued: t0, Revision: 1})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(time.Hour).UnixNano()}, workerChoices(e, 2))
	refusePartial(t, e, "outputs")
}

func TestActivationResumed(t *testing.T) {
	env := newEnv(t)

	_, err := env.q.db.Write(func(tx *store.Tx) error {
		j := &store.Job{ID: "resumed", Checkpoint: &store.Checkpoint{Generation: 1, Marker: ref(1), Files: contract.FileManifest{"state": ref(2)}}, State: contract.StateFailed, Diagnostic: "infrastructure_retries_exhausted", Attempt: 3, FinishedAt: tptr(t0), Spec: spec("run"), Queued: t0, WaitingSince: t0, Revision: 1}
		if err := tx.PutJob(j); err != nil {
			return err
		}
		for i := 1; i <= 3; i++ {
			a := &store.Attempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: i}, Released: true, EndedAt: tptr(t0)}
			if err := tx.PutAttempt(a); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(time.Hour).UnixNano()}, workerChoices(e, 2))
	jobCommandAt(t, e, command.Request{Op: command.Resume, First: "resumed"}, contract.ResumeJobRequest{}, workerChoices(e, 2))
	refusePartial(t, e, "resumed")
}

func TestActivationHeldCompletion(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		j := &store.Job{ID: "held", Spec: spec("run"), State: contract.StateSucceeded, Attempt: 4, Notify: "done", FinishedAt: tptr(t0), Queued: t0, Revision: 1}
		if err := tx.PutJob(j); err != nil {
			return err
		}
		for i := 1; i <= 4; i++ {
			a := &store.Attempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: i}, Released: i < 4, EndedAt: tptr(t0)}
			if err := tx.PutAttempt(a); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, e.data.Update(t.Context(), base, next, func(b *paged.Batch) error {
		k, err := store.PagedData(b.View(), store.Attempts, "held/3")
		if err != nil {
			return err
		}
		return b.Delete(paged.Key{Space: paged.Attempt, Owner: k.Seq, Seq: 1})
	}))
	refusePartial(t, e, "held")
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		j, err := loadControl(v, "held")
		if err != nil {
			return err
		}
		a, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: "held", Attempt: 4})
		if err != nil || !ok || a.Released || j.State != contract.StateSucceeded || j.Notify != "done" {
			t.Fatalf("lost completion or custody: %s %+v %v", j.State, a, err)
		}
		return nil
	}))
}

func TestActivationServing(t *testing.T) {
	ctx := t.Context()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		old := t0.Add(-2 * RecordRetention)
		s := spec("expired")
		s.SubmissionKey = "binding"
		if err := tx.PutJob(&store.Job{ID: "old", Spec: s, State: contract.StateCancelled, Queued: old, FinishedAt: &old, Revision: 2}); err != nil {
			return err
		}
		if err := tx.PutSubmission(&store.Submission{Project: s.Project, Key: s.SubmissionKey, Job: "old"}); err != nil {
			return err
		}
		for range pruneDecision - 1 {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: "old", At: old, Text: "line"}, "old", old.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(-RecordRetention).UnixNano()}, workerChoices(e, 2))
	refusePartial(t, e, "old")
	root := e.data.Current()
	must(t, e.data.RetireWriter(ctx, root))
	must(t, e.data.Close())
	pub, key, err := ed25519.GenerateKey(nil)
	must(t, err)
	profile := contract.QueueCluster{Cluster: hex.EncodeToString(root.Cluster[:]), SealKey: pub}
	seal := contract.TerminalSeal{TerminalGeneration: contract.TerminalGeneration{Cluster: profile.Cluster, Term: root.Term, Index: root.Index, Sequence: root.Sequence, Generation: "test", Root: root.Digest}}
	seal.Signature = ed25519.Sign(key, seal.SigningBytes())
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 256 << 20, Lifetime: time.Minute}
	cfg := env.cfg
	cfg.Clock = contract.SystemClock{}
	m, data, err := OpenReturnedMember(ctx, 1, root, seal, profile, e.scratch, t.TempDir(), limits, cfg, e.alerts, e.install)
	must(t, err)
	defer data.Close()
	defer m.Close()
	if data.Current() != root {
		t.Fatal("refusal changed root")
	}
	checkAlert := func(want bool) {
		view, err := m.View(ctx)
		must(t, err)
		found := false
		for _, alert := range view.Alerts {
			if alert.Code == "legacy_partial" && strings.Contains(alert.Text, "legacy_partial=1 jobs=old") {
				found = true
			}
		}
		if found != want {
			t.Fatalf("alerts %+v", view.Alerts)
		}
	}
	checkAlert(true)
	c := workerRound(1)
	c.TerminalGeneration = seal.Generation
	c.Sample.At = cfg.Clock.Now()
	reply, err := m.Checkin(ctx, c)
	must(t, err)
	if reply.Binding == nil {
		t.Fatal("no check-in binding")
	}
	newJob, err := m.Submit(ctx, contract.SubmitRequest{Spec: spec("new")})
	must(t, err)
	must(t, m.PruneRecords(ctx))
	checkAlert(false)
	must(t, data.Read(ctx, func(v *paged.View) error {
		if active, err := hasJobFacts(v); err != nil || !active {
			t.Fatalf("missing activation: %v", err)
		}
		if _, err := loadControl(v, "old"); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("old row survived: %v", err)
		}
		_, err := loadJob(v, newJob.ID)
		return err
	}))
}

func TestActivationMessage(t *testing.T) {
	ids := partialRecords{"a", "b", "c", "d", "e", "sixth"}
	if !strings.Contains(ids.Error(), "legacy_partial=6 jobs=a, b, c, d, e") || strings.Contains(ids.Error(), "sixth") {
		t.Fatal(ids.Error())
	}
}

func TestDetachedLongBinding(t *testing.T) {
	env := newEnv(t)
	s := spec("large")
	s.Project = strings.Repeat("a", 2<<20)
	s.SubmissionKey = "bound"
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"large", "later"} {
			jobSpec := s
			if id == "later" {
				jobSpec = spec("later")
			}
			if err := tx.PutJob(&store.Job{ID: id, Spec: jobSpec, State: contract.StateCancelled, FinishedAt: tptr(t0), Queued: t0, Revision: 1}); err != nil {
				return err
			}
		}
		return tx.PutSubmission(&store.Submission{Project: s.Project, Key: s.SubmissionKey, Job: "large"})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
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
