package core

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/cutover"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func rehearseActivation(ctx context.Context, e *executor, out io.Writer) error {
	if err := e.data.PrepareIndex(ctx); err != nil {
		return err
	}
	owner := &terminalOwner{clock: contract.SystemClock{}, ctx: ctx, term: e.data.Current().Term, exec: e}
	m := &Member{memberOwner: owner, exec: e, clock: owner.clock}
	if err := e.data.ReadActivation(ctx, func(v *paged.View) error {
		if active, err := hasJobFacts(v); err != nil {
			return err
		} else if active {
			return errors.New("queue: copy already upgraded")
		}
		if err := readWorkerJSON(v, readinessKey, &m.opened); err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		return nil
	}); err != nil {
		return err
	}
	start := owner.clock.Now()
	err := m.activate(ctx, owner.term)
	fmt.Fprintf(out, "activation=%v\n", owner.clock.Now().Sub(start))
	if err == nil {
		fmt.Fprintln(out, "legacy_partial=0")
	}
	return err
}

func measureActivation(t *testing.T, e *executor) {
	must(t, rehearseActivation(t.Context(), e, t.Output()))
}

func TestActivationBackup(t *testing.T) {
	env := newEnv(t)
	env.submit(spec("original"))
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	must(t, e.data.PrepareIndex(t.Context()))
	copyDir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(copyDir, "projection.db")))
	must(t, RehearseUpgrade(t.Context(), copyDir, t.Output()))
}

func TestActivationClosedWAL(t *testing.T) {
	env := newEnv(t)
	env.submit(spec("backup"))
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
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
	if err := RehearseUpgrade(t.Context(), e.scratch, io.Discard); err == nil {
		t.Fatal("ignored outstanding WAL")
	}
}

func TestActivationMissingTargets(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"dependency", "replacement"} {
			s := spec(id)
			if id == "dependency" {
				s.After = &contract.PieceDependency{Job: "missing"}
			} else {
				s.Supersedes = "missing"
			}
			if err := tx.PutJob(&store.Job{ID: id, Spec: s, State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	refusePartial(t, e, "dependency", "replacement")
}

func TestActivationDanglingReferences(t *testing.T) {
	env := newEnv(t)
	s := spec("family")
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	family := env.submit(s)
	_, err := env.q.Cancel(t.Context(), family.ID)
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	// The old decision selects against the prior root. Both children still
	// see their parent, even as that decision removes it.
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(time.Hour).UnixNano()}, workerChoices(e, 2))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		if _, err := loadControl(v, family.ID); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("expected missing parent: %v", err)
		}
		for _, id := range family.FanOut.Children {
			if _, err := loadControl(v, id); err != nil {
				return err
			}
		}
		return nil
	}))
	copyDir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(copyDir, "projection.db")))
	err = RehearseUpgrade(t.Context(), copyDir, t.Output())
	if !LegacyPartial(err) || !strings.Contains(err.Error(), "legacy_partial=2") {
		t.Fatalf("backup preflight accepted dangling children: %v", err)
	}
	refusePartial(t, e, family.FanOut.Children...)
	activationEdit(t, e, func(b *paged.Batch) error {
		return putJSON(b, demandClock, t0.Add(RecordRetention+time.Hour).UnixNano())
	})
	measureActivation(t, e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		for _, id := range family.FanOut.Children {
			if _, err := loadControl(v, id); !errors.Is(err, paged.ErrMissing) {
				t.Fatalf("expired orphan %s survived: %v", id, err)
			}
		}
		return v.Verify()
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

func TestFreshSeedCheckpoints(t *testing.T) {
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
		_, err = readLinks(v, row)
		return err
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
		}
		// Even after the job ages out, a missing attempt has no evidence
		// of receipt age. Only complete inventories may be retired.
		activationEdit(t, copy, func(b *paged.Batch) error {
			return putJSON(b, demandClock, t0.Add(RecordRetention+time.Hour).UnixNano())
		})
		if boundary > 0 && next != 0 {
			refusePartial(t, copy, ref.Job)
		} else {
			measureActivation(t, copy)
			checkinCommand(t, copy, c, 2)
			must(t, copy.data.Read(t.Context(), func(v *paged.View) error {
				for _, table := range []string{store.Jobs, store.Attempts, store.Logs, store.Ledger} {
					if _, more, err := store.NextRow(v, table, paged.Key{}); more || err != nil {
						t.Fatalf("boundary %d retained %s: %v", boundary, table, err)
					}
				}
				if boundary == 0 || next != 0 {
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

func refusePartial(t *testing.T, e *executor, ids ...string) {
	t.Helper()
	ctx := t.Context()
	before := e.data.Current()
	err := rehearseActivation(ctx, e, t.Output())
	var partial partialRecords
	want := slices.Sorted(slices.Values(ids))
	if !errors.As(err, &partial) || !slices.Equal(partial, want) || !strings.Contains(err.Error(), fmt.Sprintf("legacy_partial=%d", len(ids))) {
		t.Fatalf("expected refusal for %v: %v", ids, err)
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
	dir := t.TempDir()
	must(t, paged.CopySeed(ctx, e.scratch, filepath.Join(dir, "projection.db")))
	var report strings.Builder
	must(t, RehearseUpgrade(ctx, dir, &report))
	if !strings.Contains(report.String(), "would_delete=1 ids=job/old") {
		t.Fatalf("missing expired record: %s", report.String())
	}
	if _, err := OpenMember(ctx, shared.MemberConfig{}, e.data, e.scratch, env.cfg, e.alerts, e.install); err == nil || !strings.Contains(err.Error(), "offline queue upgrade required") {
		t.Fatalf("unactivated voter startup: %v", err)
	}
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
	open := func() (*Member, *paged.Store, error) {
		return OpenReturnedMember(ctx, 1, root, seal, profile, e.scratch, t.TempDir(), limits, cfg, e.alerts, e.install)
	}
	if _, _, err := open(); err == nil || !strings.Contains(err.Error(), "offline queue upgrade required") {
		t.Fatalf("unactivated startup: %v", err)
	}
	upgrade := func() error {
		return UpgradeReturnedMember(ctx, 1, root, seal, profile, e.scratch, t.TempDir(), limits, e.alerts, e.install, func(old []byte) ([]byte, error) { return nil, nil })
	}
	must(t, upgrade())
	must(t, upgrade())
	m, data, err := open()
	must(t, err)
	defer data.Close()
	defer m.Close()
	if data.Current().Index != root.Index+1 {
		t.Fatal("upgrade must publish exactly once")
	}
	if err := upgrade(); err == nil {
		t.Fatal("upgrade acquired a serving writer")
	}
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
	failures := activationFailures{}
	for _, id := range []string{"sixth", "b", "c", "a", "e", "d"} {
		failures.add(id, "Ledger", paged.ErrMissing)
	}
	failures.add("sixth", "Attempt", paged.ErrCorrupt)
	err := failures.err()
	if !LegacyPartial(err) || !strings.Contains(err.Error(), "legacy_partial=6 jobs=a, b, c, d, e, sixth") ||
		!strings.Contains(err.Error(), "sixth=Attempt+Ledger") {
		t.Fatalf("incomplete activation refusal: %v", err)
	}
	if LegacyPartial(paged.ErrBase) {
		t.Fatal("unknown upgrade outcome classified as a partial")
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

func TestActivationLedgerGrant(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		j := &store.Job{ID: "finished", Spec: spec("run"), State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Revision: 2, Attempt: 1}
		if err := tx.PutJob(j); err != nil {
			return err
		}
		if err := tx.PutAttempt(&store.Attempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: 1}, EndedAt: tptr(t0), Released: true}); err != nil {
			return err
		}
		return tx.Ledger(j.ID, contract.LedgerEntry{At: t0, Attempt: 1, Kind: "granted"})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, e.data.Update(t.Context(), base, next, func(b *paged.Batch) error {
		key, err := store.PagedData(b.View(), store.Attempts, "finished/1")
		if err != nil {
			return err
		}
		// The surviving attempt has already been rewritten inline. Its
		// previous grant still belongs to the ledger until that expires.
		if err := b.Delete(paged.Key{Space: paged.Attempt, Owner: key.Seq}); err != nil {
			return err
		}
		if err := putJSON(b, store.Column(store.Ledger, 1, "data"), store.PagedLedger{GrantRef: key.Seq}); err != nil {
			return err
		}
		return b.Delete(paged.Key{Space: paged.Attempt, Owner: key.Seq, Seq: 1})
	}))
	refusePartial(t, e, "finished")
	dir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(dir, "projection.db")))
	err = RehearseUpgrade(t.Context(), dir, t.Output())
	if !LegacyPartial(err) || !strings.Contains(err.Error(), "finished=Ledger") {
		t.Fatalf("missing ledger diagnostic: %v", err)
	}
}

func TestActivationMissingLiveSpecs(t *testing.T) {
	env := newEnv(t)
	ids := []string{env.submit(spec("first")).ID, env.submit(spec("second")).ID}
	env.submit(spec("healthy"))
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, e.data.Update(t.Context(), base, next, func(b *paged.Batch) error {
		for _, id := range ids {
			j, err := loadControl(b.View(), id)
			if err != nil {
				return err
			}
			if err := b.Delete(paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}); err != nil {
				return err
			}
		}
		return nil
	}))
	refusePartial(t, e, ids...)
}

func TestActivationCompletionQueue(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"first", "second", "third", "fourth"} {
			j := &store.Job{ID: id, Spec: spec("run"), Notify: "done", State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Revision: 1}
			if err := tx.PutJob(j); err != nil {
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
		// Only the second candidate has a missing worker copy. The first
		// would win the lane. Two later outcomes have lost their targets.
		j, err := loadControl(b.View(), "second")
		if err != nil {
			return err
		}
		if err := b.Delete(paged.Key{Space: paged.JobSpec, Owner: j.SpecRef, Seq: 2}); err != nil {
			return err
		}
		for _, n := range []int64{3, 4} {
			if err := b.Delete(store.Column(store.CompletionDeliveries, n, "target")); err != nil {
				return err
			}
		}
		return nil
	}))
	err = e.data.ReadActivation(t.Context(), func(v *paged.View) error {
		return new(activation).scan(v, t0)
	})
	var partial partialRecords
	if !errors.As(err, &partial) || !slices.Equal(partial, partialRecords{"fourth", "second", "third"}) ||
		!strings.Contains(err.Error(), "second=CompletionHeads") {
		t.Fatalf("incomplete delivery diagnostics: %v", err)
	}
}

func TestActivationReaderFailures(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutSubmission(&store.Submission{Job: "gone", Project: "p", Key: "unused"}); err != nil {
			return err
		}
		for _, id := range []string{"producer", "consumer", "attempt", "observed"} {
			j := store.Job{ID: id, Spec: spec("task"), State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Revision: 1}
			if id == "consumer" {
				j.Spec.After = &contract.PieceDependency{Job: "producer", Piece: "missing"}
			}
			if id == "attempt" {
				j.Attempt = 1
				if err := tx.PutAttempt(&store.Attempt{Ref: contract.AttemptRef{Job: id, Attempt: 2}, EndedAt: tptr(t0), Released: true}); err != nil {
					return err
				}
			}
			if err := tx.PutJob(&j); err != nil {
				return err
			}
		}
		return tx.Observe(contract.Observation{Job: "observed", At: t0})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, e.data.Update(t.Context(), base, next, func(b *paged.Batch) error {
		return putJSON(b, store.Column(store.Observations, 1, "data"), pagedObservation{Observation: contract.Observation{Job: "observed", At: t0}, GrantRef: 123, Inventory: true})
	}))
	refusePartial(t, e, "attempt", "consumer", "observed")
}

func activationEdit(t *testing.T, e *executor, edit func(*paged.Batch) error) {
	t.Helper()
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, e.data.Update(t.Context(), base, next, edit))
}

func TestActivationMalformedObservation(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.Observe(contract.Observation{At: t0}); err != nil {
			return err
		}
		s := spec("later")
		s.SubmissionKey = "missing"
		return tx.PutJob(&store.Job{ID: "later", State: contract.StateQueued, Queued: t0, WaitingSince: t0, Spec: s, Revision: 1})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	activationEdit(t, e, func(b *paged.Batch) error {
		return b.Put(store.Column(store.Observations, 1, "data"), 0, 1, strings.NewReader("{"))
	})
	refusePartial(t, e, "later", store.Observations+"/1")
}

func TestActivationFinishIndex(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"broken", "later"} {
			if err := tx.PutJob(&store.Job{ID: id, Spec: spec("work"), Queued: t0, State: contract.StateSucceeded, FinishedAt: tptr(t0), Revision: 1}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	activationEdit(t, e, func(b *paged.Batch) error {
		return b.Delete(store.Column(store.Jobs, 1, "finished"))
	})
	measureActivation(t, e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		at, err := readInt(v, store.Jobs, 1, "finished")
		if err != nil || at != t0.UnixNano() {
			t.Fatalf("wrong finish: %d %v", at, err)
		}
		return nil
	}))
	drainExpired(t, e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		if _, more, err := store.NextRow(v, store.Jobs, paged.Key{}); err != nil || more {
			t.Fatalf("expiry stopped at damaged row: %v", err)
		}
		return nil
	}))
}

func TestActivationInterruptedPublication(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "old", Spec: spec("work"), Queued: t0, State: contract.StateSucceeded, FinishedAt: tptr(t0), Revision: 1}); err != nil {
			return err
		}
		return tx.Observe(contract.Observation{At: t0, Job: "old"})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	before := e.data.Current()
	approval := []byte(`{"padding":"` + strings.Repeat("x", 2*paged.PageSize) + `"}`)
	ctx := context.WithValue(t.Context(), offlineRelease{}, approval)
	asOf := t0.Add(RecordRetention + time.Second).UnixNano()
	in, err := (command.Event{Op: command.Prune, Phase: pruneReferences, Cutoff: asOf, Digest: sha256.Sum256(approval)}).Input()
	must(t, err)
	f := workerChoices(e, 2)
	f.Clock = asOf
	for {
		run, _, err := e.begin(ctx, in, bytes.NewReader(nil), f, false)
		must(t, err)
		final, done, err := run.step(ctx)
		must(t, err)
		if e.data.Current() != before {
			t.Fatal("published an intermediate root")
		}
		if done {
			must(t, run.publish(ctx, in, final))
			break
		}
		run.request.close()
		must(t, e.data.Close())
		e = testExecutor(t, e.scratch)
		if e.data.Current() != before {
			t.Fatal("reopened an intermediate root")
		}
	}
	must(t, e.data.Close())
	e = testExecutor(t, e.scratch)
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		if active, err := hasJobFacts(v); err != nil || !active || v.Root().Index != before.Index+1 {
			t.Fatalf("activation failed to publish: %v", err)
		}
		for _, table := range []string{store.Jobs, store.Observations} {
			if _, more, err := store.NextRow(v, table, paged.Key{}); err != nil || more {
				t.Fatalf("retained %s: %v", table, err)
			}
		}
		var state struct{ Folded int }
		var release json.RawMessage
		if ok, err := pagedRow(v, store.Settings, learnedSetting, &state); err != nil || !ok || state.Folded != 1 {
			t.Fatalf("lost observation: %+v %v", state, err)
		}
		if ok, err := pagedRow(v, store.Settings, contract.SettingRelease, &release); err != nil || !ok || !bytes.Equal(release, approval) {
			t.Fatalf("lost approval: %v", err)
		}
		return v.Verify()
	}))
}

func TestActivationMissingReceipt(t *testing.T) {
	env := newEnv(t)
	old := t0.Add(-2 * RecordRetention)
	ref := contract.AttemptRef{Job: "receipt", Attempt: 1}
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: ref.Job, Spec: spec("result"), State: contract.StateSucceeded, Attempt: 1, LastGranted: 1, Queued: old, FinishedAt: &old, Revision: 2}); err != nil {
			return err
		}
		if err := tx.PutAttempt(&store.Attempt{Ref: ref, Released: true, EndedAt: &old, Deletion: &contract.DeletionReceipt{At: t0.Add(-24 * time.Hour), Verified: true}}); err != nil {
			return err
		}
		for range pruneDecision {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: ref.Job, At: old, Text: "result"}, ref.Job, old.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(-RecordRetention).UnixNano()}, workerChoices(e, 2))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		if _, err := store.PagedData(v, store.Attempts, store.AttemptID(ref)); !errors.Is(err, paged.ErrMissing) {
			t.Fatal("legacy attempt still present", err)
		}
		_, err := loadControl(v, ref.Job)
		return err
	}))
	refusePartial(t, e, ref.Job)
}

func TestActivationOrphanBinding(t *testing.T) {
	e, _, _ := migrateCommands(t, newEnv(t))
	legacyProjection(t, e)
	s := spec("long project")
	s.Project = strings.Repeat("a", 8192)
	s.SubmissionKey = "retry"
	submit := func() string {
		result, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
		var id string
		must(t, json.Unmarshal(result.Result, &id))
		return id
	}
	jobID := submit()
	jobCommandAt(t, e, command.Request{Op: command.Cancel, First: jobID}, nil, workerChoices(e, 2))
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(time.Hour).UnixNano()}, workerChoices(e, 2))
	id := store.SubmissionID(s.Project, s.SubmissionKey)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		if _, err := store.PagedData(v, store.Jobs, jobID); !errors.Is(err, paged.ErrMissing) {
			t.Fatal("legacy job still present", err)
		}
		_, err := store.PagedData(v, store.Submissions, id)
		return err
	}))
	measureActivation(t, e)
	if submit() == jobID {
		t.Fatal("rebound to expired job")
	}
}

func TestActivationCleanupInputs(t *testing.T) {
	env := newEnv(t)
	old := t0.Add(-2 * RecordRetention)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "expired", Spec: spec("work"), State: contract.StateCancelled, Queued: old, FinishedAt: &old, Revision: 1}); err != nil {
			return err
		}
		return tx.Ledger("expired", contract.LedgerEntry{At: old})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	activationEdit(t, e, func(b *paged.Batch) error {
		for _, k := range []paged.Key{store.Column(store.Ledger, 1, "data"), {Space: paged.Demand, Owner: store.DemandJobs, Seq: 1}, {Space: paged.Demand, Owner: store.DemandJobs, Seq: 2}} {
			if err := b.Put(k, 0, 1, strings.NewReader("{")); err != nil {
				return err
			}
		}
		return putJSON(b, demandClock, t0.UnixNano())
	})
	dir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(dir, "projection.db")))
	err = RehearseUpgrade(t.Context(), dir, t.Output())
	for _, msg := range []string{"expired=Ledger", "demand/1/1/0=FetchDemand", "demand/1/2/0=FetchDemand"} {
		if !LegacyPartial(err) || !strings.Contains(err.Error(), msg) {
			t.Fatalf("missing %s: %v", msg, err)
		}
	}
	refusePartial(t, e, "expired", "demand", "demand/1/1/0", "demand/1/2/0")
}

func TestActivationCompletionReceipts(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"deadline", "reopened", "recent"} {
			finished := t0.Add(-time.Hour)
			if id != "recent" {
				finished = t0.Add(-contract.WebhookRetention)
			}
			j := &store.Job{ID: id, Spec: spec("task"), Notify: "done", State: contract.StateFailed, Queued: finished, FinishedAt: &finished, Revision: 1}
			if err := tx.PutJob(j); err != nil {
				return err
			}
			if err := tx.RecordCompletion(id, contract.WebhookOutcome{Delivered: true}); err != nil {
				return err
			}
			if id == "reopened" {
				if err := tx.Ledger(id, contract.LedgerEntry{At: j.Queued, Kind: "state", State: string(j.State)}); err != nil {
					return err
				}
				j.State, j.FinishedAt, j.WaitingSince = contract.StateQueued, nil, t0
				j.Revision++
				if err := tx.Ledger(id, contract.LedgerEntry{At: t0, Kind: "state", State: string(j.State)}); err != nil {
					return err
				}
				if err := tx.PutJob(j); err != nil {
					return err
				}
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	activationEdit(t, e, func(b *paged.Batch) error { return putJSON(b, demandClock, t0.UnixNano()) })
	dir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(dir, "projection.db")))
	var report strings.Builder
	must(t, RehearseUpgrade(t.Context(), dir, &report))
	if !strings.Contains(report.String(), "would_delete=1 ids="+store.CompletionDeliveries+"/deadline") {
		t.Fatal(report.String())
	}
	check := func(e *executor) {
		t.Helper()
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			for _, id := range []string{"deadline", "reopened", "recent"} {
				var outcome contract.WebhookOutcome
				ok, err := pagedRow(v, store.CompletionDeliveries, id, &outcome)
				if err != nil || ok != (id != "deadline") || ok && !outcome.Delivered {
					t.Fatalf("%s receipt present=%t outcome=%+v err=%v", id, ok, outcome, err)
				}
			}
			return nil
		}))
	}
	live := planCopy(t, e)
	choices := workerChoices(live, 2)
	choices.Clock = t0.UnixNano()
	choices.Arrival = choices.Clock
	applyEvent(t, live, command.Event{Op: command.Prune, Phase: pruneCompletions}, choices)
	check(live)
	measureActivation(t, e)
	check(e)
	jobCommandAt(t, e, command.Request{Op: command.Cancel, First: "reopened"}, nil, workerChoices(e, 2))
	check(e)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		j, err := loadControl(v, "reopened")
		if err != nil {
			return err
		}
		if j.State != contract.StateCancelled || j.FinishedAt == nil {
			t.Fatal("reopened job did not finish")
		}
		key, err := store.PagedData(v, store.CompletionDeliveries, j.ID)
		if err != nil {
			return err
		}
		row := store.RowNumber(key)
		age, err := completionAge(v, row, j.FinishedAt.Add(contract.WebhookRetention-time.Nanosecond))
		if err != nil || age != completionRetained {
			t.Fatal("receipt lost its new window", age, err)
		}
		age, err = completionAge(v, row, j.FinishedAt.Add(contract.WebhookRetention))
		if err != nil || age != completionExpired {
			t.Fatal("receipt survived its deadline", age, err)
		}
		return nil
	}))
	heads, _, err := readMember(t, env, e).CompletionHeads(t.Context(), t0.Add(time.Minute))
	must(t, err)
	if len(heads) != 0 {
		t.Fatalf("sent a completion twice: %+v", heads)
	}
}

func TestActivationLedgerPrefix(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		j := &store.Job{ID: "suffix", Spec: spec("task"), State: contract.StateCancelled, Queued: t0, FinishedAt: tptr(t0.Add(time.Minute)), Revision: 2}
		if err := tx.PutJob(j); err != nil {
			return err
		}
		for i := range pruneDecision + 1 {
			if err := tx.Ledger(j.ID, contract.LedgerEntry{At: t0.Add(time.Duration(i) * time.Second)}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(time.Hour).UnixNano()}, workerChoices(e, 2))
	page, err := readMember(t, env, e).Ledger(t.Context(), "suffix", 0, -1, 100)
	must(t, err)
	if page.Complete || len(page.Entries) != 1 {
		t.Fatalf("expected surviving suffix: %+v", page)
	}
	refusePartial(t, e, "suffix")
}

func TestActivationCutoverHistory(t *testing.T) {
	dir := t.TempDir()
	dump, db := filepath.Join(dir, "dump"), filepath.Join(t.TempDir(), "queue.db")
	var lines bytes.Buffer
	enc := json.NewEncoder(&lines)
	must(t, enc.Encode(map[string]any{"kind": "header", "release": "r6.77", "snapshot_at": t0}))
	for _, id := range []string{"cancelled", "unstarted", "before-seed"} {
		must(t, enc.Encode(map[string]any{"kind": "job", "id": id, "state": "queued", "queued": t0.Add(-time.Hour), "attempt": 1, "spec": spec("task")}))
	}
	must(t, os.WriteFile(dump, lines.Bytes(), 0600))
	_, err := cutover.Import(dump, db, contract.NewFakeClock(t0))
	must(t, err)
	env := envFromDB(t, db)
	_, err = env.q.Cancel(t.Context(), "before-seed")
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	legacyProjection(t, e)
	jobCommandAt(t, e, command.Request{Op: command.Cancel, First: "cancelled"}, nil, workerChoices(e, 2))
	page, err := readMember(t, env, e).Ledger(t.Context(), "cancelled", 0, -1, 100)
	must(t, err)
	if page.Complete || len(page.Entries) != 1 || page.Entries[0].State != string(contract.StateCancelled) {
		t.Fatalf("expected cancellation without a creation entry: %+v", page)
	}
	copyDir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(copyDir, "projection.db")))
	must(t, RehearseUpgrade(t.Context(), copyDir, t.Output()))
	measureActivation(t, e)
}

func TestActivationEmptyNativeLedger(t *testing.T) {
	e, _, _ := migrateCommands(t, newEnv(t))
	legacyProjection(t, e)
	var ids []string
	for _, task := range []string{"first", "second"} {
		r, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, spec(task), workerChoices(e, 2))
		var id string
		must(t, json.Unmarshal(r.Result, &id))
		ids = append(ids, id)
		jobCommandAt(t, e, command.Request{Op: command.Cancel, First: id}, nil, workerChoices(e, 2))
	}
	// Reproduce the legacy ledger phase ending before the job row is removed.
	seq := e.data.Current().Sequence + 1
	activationEdit(t, e, func(b *paged.Batch) error {
		_, err := store.EditPaged(b, seq, t0.UnixNano(), new(paged.Cursor), func(tx *store.PagedTx) (bool, error) {
			for _, id := range ids {
				for range 2 {
					row, err := firstRow(b.View(), store.Ledger, "job", id)
					if err != nil {
						return false, err
					}
					if row == 0 {
						t.Fatal("missing fixture ledger")
					}
					if err := tx.PruneRow(store.Ledger, row); err != nil {
						return false, err
					}
				}
			}
			return true, nil
		})
		return err
	})
	dir := t.TempDir()
	must(t, paged.CopySeed(t.Context(), e.scratch, filepath.Join(dir, "projection.db")))
	var out strings.Builder
	if err := RehearseUpgrade(t.Context(), dir, &out); !LegacyPartial(err) {
		t.Fatal(err)
	}
	for _, id := range ids {
		if !strings.Contains(out.String(), fmt.Sprintf("would_refuse id=%q reader=Ledger reason=\"missing creation", id)) {
			t.Fatal(out.String())
		}
	}
	refusePartial(t, e, ids...)
}
