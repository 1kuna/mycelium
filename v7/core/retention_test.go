package core

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

type logCleanupStore struct {
	pruningStore
	reads      int
	afterRead  func()
	afterWrite func()
}

func (s *logCleanupStore) Read(fn func(*store.Tx) error) error {
	s.reads++
	err := s.pruningStore.Read(fn)
	if err == nil && s.afterRead != nil {
		s.afterRead()
	}
	return err
}

func (s *logCleanupStore) Write(fn func(*store.Tx) error) (uint64, error) {
	seq, err := s.pruningStore.Write(fn)
	if err == nil && s.afterWrite != nil {
		s.afterWrite()
	}
	return seq, err
}

func TestPruneLogsNoneAcrossBatches(t *testing.T) {
	e := newEnv(t)
	logsOff := spec("run")
	logsOff.Logs = "none"
	active := e.submit(logsOff)
	done := &store.Job{ID: "finished-private", Spec: logsOff, State: contract.StateFailed, FinishedAt: tptr(t0)}
	keep := spec("keep")
	keep.Logs = "keep"
	kept := e.submit(keep)
	unset := e.submit(spec("unset"))
	gone := &store.Job{ID: "vanishing-private", Spec: logsOff, State: contract.StateFailed, FinishedAt: tptr(t0)}
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(done); err != nil {
			return err
		}
		if err := tx.PutJob(gone); err != nil {
			return err
		}
		for _, id := range []string{active.ID, done.ID, kept.ID, unset.ID, "missing", gone.ID} {
			for range pruneBatch + 1 {
				row := store.LogRow{Job: id, Attempt: 1, At: t0, Text: "PRIVATE_LEGACY_OUTPUT_MARKER"}
				if _, err := tx.Append(store.Logs, row, id, t0.UnixNano()); err != nil {
					return err
				}
			}
		}
		return nil
	})
	must(t, err)
	db := &logCleanupStore{pruningStore: e.q.maintenance()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db.afterWrite = cancel
	if err := e.q.privateLogs.prune(ctx, db); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted pass returned %v", err)
	}
	must(t, e.q.read(func(tx *store.Tx) error {
		left, err := tx.Count(store.Logs, "job IN (?, ?)", active.ID, done.ID)
		if err != nil || left != pruneBatch+2 {
			t.Fatalf("after first batch: %d rows left, want %d: %v", left, pruneBatch+2, err)
		}
		return nil
	}))

	db.afterWrite = nil
	db.afterRead = func() {
		_, err := db.Write(func(tx *store.Tx) error {
			_, err := tx.Expire(store.Jobs, "id = ?", gone.ID)
			return err
		})
		must(t, err)
	}
	must(t, e.q.privateLogs.prune(t.Context(), db))
	must(t, e.q.read(func(tx *store.Tx) error {
		for id, want := range map[string]int{active.ID: 0, done.ID: 0, kept.ID: pruneBatch + 1, unset.ID: pruneBatch + 1, "missing": pruneBatch + 1, gone.ID: pruneBatch + 1} {
			n, err := tx.Count(store.Logs, "job=?", id)
			if err != nil || n != want {
				t.Fatalf("job %s has %d rows, want %d: %v", id, n, want, err)
			}
		}
		return nil
	}))
	db.afterRead = nil
	must(t, e.q.privateLogs.prune(t.Context(), db))
	if db.reads != 2 {
		t.Fatalf("cleanup read %d times, want one read per attempted pass", db.reads)
	}
}

func TestRecordRetentionHealthShowsOverduePass(t *testing.T) {
	e := newEnv(t)
	e.clock.Advance(2 * PruneEvery)
	if got := e.q.RecordRetentionHealth(); got.State != "overdue" || !got.LastPass.IsZero() {
		t.Fatalf("retention health with no pass = %+v", got)
	}
	if err := e.q.PruneRecords(e.ctx); err != nil {
		t.Fatal(err)
	}
	last := e.clock.Now()
	e.clock.Advance(2*PruneEvery - time.Nanosecond)
	if got := e.q.RecordRetentionHealth(); got.State != "idle" || got.LastPass != last {
		t.Fatalf("retention health before deadline = %+v", got)
	}
	e.clock.Advance(time.Nanosecond)
	if got := e.q.RecordRetentionHealth(); got.State != "overdue" || got.LastPass != last {
		t.Fatalf("retention health after deadline = %+v", got)
	}
	if err := e.q.PruneRecords(e.ctx); err != nil {
		t.Fatal(err)
	}
	if got := e.q.RecordRetentionHealth(); got.State != "idle" || got.LastPass != e.clock.Now() {
		t.Fatalf("retention health after recovery = %+v", got)
	}
}

func TestLegacyJobReads(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	s := spec("done")
	s.Logs = "none"
	s.ExpectedMinutes = 17
	s.Environment = contract.Environment{LockFile: "env.lock", Files: map[string][]byte{"env.lock": []byte("v1")}}
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "paused", State: contract.StatePaused, Spec: s, Queued: t0, Revision: 2, PauseRevision: 2, Pause: &contract.JobPause{Reason: "held"}}); err != nil {
			return err
		}
		return tx.PutJob(&store.Job{ID: "failed", Spec: s, Attempt: 1, Notify: "finish", State: contract.StateFailed, Queued: t0, FinishedAt: tptr(t0), Revision: 3, Reason: "stopped", Diagnostic: "infrastructure_retries_exhausted", Checkpoint: &store.Checkpoint{Generation: 3, Files: contract.FileManifest{"saved": ref(1)}}})
	})
	must(t, err)
	env.reopen()
	read := func() {
		m := env.q
		reply, err := m.Wait(t.Context(), contract.WaitRequest{IDs: []string{"failed", "paused"}})
		must(t, err)
		if len(reply.Jobs) != 2 || reply.Jobs[1].Hold == nil || reply.Jobs[1].Hold.Detail != "held" || reply.Jobs[0].Reason != "stopped" || reply.Jobs[0].Spec.ExpectedMinutes != 17 {
			t.Fatalf("reply: %+v", reply)
		}
		job, err := m.Job(t.Context(), "failed")
		must(t, err)
		if job.ResumeFiles == nil || job.ResumeFiles.Generation != 3 || job.ResumeFiles.Files["saved"] != ref(1) || len(job.Spec.Run.Command) == 0 {
			t.Fatalf("job lost checkpoint or command: %+v", job)
		}
		if files := job.Spec.Environment.Files; len(files) != 1 || string(files["env.lock"]) != "v1" {
			t.Fatalf("job lost its environment's files: %v", files)
		}
		heads, _, err := m.CompletionHeads(t.Context(), t0)
		must(t, err)
		if len(heads) != 1 || heads[0].ReceiverName != "finish" || heads[0].Payload.JobID != "failed" || heads[0].Payload.Reason != "stopped" || !strings.Contains(heads[0].Payload.Next, "retained checkpoint") {
			t.Fatalf("delivery: %+v", heads)
		}
	}
	read()
	env.reopen()
	read()
}

func TestSupersededCompletionRetryWindow(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.cfg.FileRetention = time.Hour
	env.reopen()
	// The replacement finished before the original. Only the original is
	// inside result retention, but both are inside the webhook window.
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		original := &store.Job{ID: "original", Spec: spec("original"), State: contract.StateSucceeded, FinishedAt: tptr(t0), Notify: "done"}
		if err := tx.PutJob(original); err != nil {
			return err
		}
		if err := tx.RecordCompletion(original.ID, contract.WebhookOutcome{Failures: 1, Error: "receiver_unreachable"}); err != nil {
			return err
		}
		replacement := spec("replacement")
		replacement.Supersedes = original.ID
		return tx.PutJob(&store.Job{ID: "replacement", Spec: replacement, State: contract.StateSucceeded, FinishedAt: tptr(t0.Add(-2 * time.Hour))})
	})
	must(t, err)
	heads, _, err := env.q.CompletionHeads(t.Context(), t0)
	must(t, err)
	causes, err := env.q.FailedCompletions(t.Context(), t0)
	must(t, err)
	if len(heads) != 0 || causes.Total() != 0 {
		t.Errorf("superseded completion has %d heads, retries %v", len(heads), causes)
	}
}

func TestPartialDelivery(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		old := t0.Add(-2 * RecordRetention)
		if err := tx.PutJob(&store.Job{ID: "expired", Spec: spec("old"), State: contract.StateCancelled, Queued: old, FinishedAt: &old, Revision: 2}); err != nil {
			return err
		}
		for range pruneBatch - 1 {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: "expired", At: old, Text: "line"}, "expired", old.UnixNano()); err != nil {
				return err
			}
		}
		failed := spec("failed")
		failed.Logs = "none"
		if err := tx.PutJob(&store.Job{ID: "failed", Spec: failed, State: contract.StateFailed, Attempt: 1, Queued: t0, FinishedAt: tptr(t0), Notify: "failed", Revision: 2}); err != nil {
			return err
		}
		if err := tx.PutAttempt(&store.Attempt{Ref: contract.AttemptRef{Job: "failed", Attempt: 1}, Released: true, EndedAt: tptr(t0)}); err != nil {
			return err
		}
		fresh := spec("fresh")
		fresh.Files = contract.FileManifest{}
		for i := range 256 {
			fresh.Files[fmt.Sprint(i)] = ref(1)
		}
		return tx.PutJob(&store.Job{ID: "pending", Spec: fresh, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Notify: "done", Outputs: contract.FileManifest{"out": ref(2)}, Revision: 2})
	})
	must(t, err)
	env.reopen()
	m := env.q
	must(t, m.PruneRecords(t.Context()))
	heads, _, err := m.CompletionHeads(t.Context(), t0)
	must(t, err)
	if len(heads) == 2 && heads[0].Payload.JobID == "failed" {
		heads[0], heads[1] = heads[1], heads[0]
	}
	if len(heads) != 2 || heads[1].Payload.JobID != "failed" || strings.Contains(heads[1].Payload.Next, "myce logs") || heads[0].Payload.JobID != "pending" || heads[0].ReceiverName != "done" || heads[0].Payload.ResultReference["out"] != ref(2) {
		t.Fatalf("heads: %+v", heads)
	}
	for _, head := range heads {
		result := head.Outcome.AfterPost(t0, "", "receiver_unreachable", time.Time{})
		must(t, m.RecordCompletionDelivery(t.Context(), head.Payload.JobID, result))
	}
	causes, err := m.FailedCompletions(t.Context(), t0)
	must(t, err)
	if causes.Total() != 2 || causes["receiver_unreachable"] != 2 {
		t.Fatalf("completion failure causes: %v", causes)
	}
	_, err = m.View(t.Context())
	must(t, err)
}

func TestWaitPieces(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		p := &store.Job{ID: "parent", Spec: spec("work"), State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
		for k := range 33 {
			id := fmt.Sprintf("piece%03d", k)
			child := &store.Job{ID: id, Spec: p.Spec, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Parent: p.ID, Piece: id, Revision: 1}
			switch k {
			case 31:
				child.State = contract.StateCancelled
			case 32:
				child.State = contract.StatePaused
				child.FinishedAt = nil
			default:
				child.Outputs = contract.FileManifest{}
				for i := range 256 {
					child.Outputs[fmt.Sprint(i)] = ref(1)
				}
			}
			p.Children = append(p.Children, id)
			if err := tx.PutJob(child); err != nil {
				return err
			}
		}
		return tx.PutJob(p)
	})
	must(t, err)
	env.reopen()
	got, err := env.q.Wait(t.Context(), contract.WaitRequest{IDs: []string{"parent", "piece031"}})
	must(t, err)
	detail, err := env.q.Job(t.Context(), "parent")
	must(t, err)
	if want := "31/33 pieces accepted, 1 paused, 1 cancelled"; len(got.Jobs) != 2 || got.Jobs[0].Reason != want || detail.Reason != want {
		t.Fatalf("wait %+v, detail %q", got.Jobs, detail.Reason)
	}
}

func TestRetainedFanOutRefusesIncompleteResults(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		parent := &store.Job{ID: "parent", Spec: spec("work"), State: contract.StateSucceeded,
			Children: []string{"first", "second"}, FinishedAt: tptr(t0)}
		if err := tx.PutJob(parent); err != nil {
			return err
		}
		for _, id := range parent.Children {
			if err := tx.PutJob(&store.Job{ID: id, Parent: parent.ID, Piece: id, Spec: parent.Spec,
				State: contract.StateSucceeded, FinishedAt: tptr(t0), Attempt: 1,
				Outputs: contract.FileManifest{"out": ref(1)}}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e.reopen()
	job, err := e.q.Job(t.Context(), "parent")
	must(t, err)
	if job.FanOut == nil || len(job.FanOut.Results) != 2 || job.CancellationScope == nil || len(job.CancellationScope.Pieces) != 2 {
		t.Fatalf("retained fan-out did not return both pieces: %+v", job)
	}
	_, err = e.q.db.Write(func(tx *store.Tx) error {
		return tx.Put(store.Jobs, "second", "invalid retained job row", "", 0, 0)
	})
	must(t, err)
	if job, err := e.q.Job(t.Context(), "parent"); err == nil || job.ID != "" {
		t.Fatalf("retained fan-out returned partial success: %+v, %v", job, err)
	}
	_, err = e.q.db.Write(func(tx *store.Tx) error {
		return tx.Delete(store.Jobs, "second")
	})
	must(t, err)
	if job, err := e.q.Job(t.Context(), "parent"); err == nil || job.ID != "" {
		t.Fatalf("retained fan-out returned success with a missing child: %+v, %v", job, err)
	}
}

func TestPruneSubmissionOwnership(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	hook := contract.Receiver{URL: "https://example.invalid/submitted", Event: contract.EventSubmitted}
	must(t, env.q.SetReceiver(env.ctx, "p", "hook", hook))
	fresh := submissionDelivery(&store.Job{ID: "fresh", Spec: spec("run"), Queued: t0}, "hook")
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		old := t0.Add(-2 * RecordRetention)
		if err := tx.PutJob(&store.Job{ID: "expired", Spec: spec("old"), State: contract.StateCancelled, Queued: old, FinishedAt: &old, Revision: 2}); err != nil {
			return err
		}
		return tx.Put(store.SubmissionDeliveries, fresh.Payload.ID, fresh)
	})
	must(t, err)
	env.reopen()
	m := env.q
	must(t, m.PruneRecords(t.Context()))
	heads, _, _, err := m.SubmissionHeads(t.Context(), t0)
	must(t, err)
	if len(heads) != 1 {
		t.Fatal("missing delivery")
	}
	if _, err := m.Job(t.Context(), "expired"); code(err) != contract.CodeJobUnknown {
		t.Fatalf("lookup of expired job: %v, want job unknown", err)
	}
	out := heads[0].Outcome.AfterPost(t0, "", "receiver_http_503", heads[0].Payload.Expires())
	must(t, m.RecordSubmissionDelivery(t.Context(), fresh.Payload.ID, out))
	causes, err := m.FailedSubmissions(t.Context())
	must(t, err)
	if causes.Total() != 1 || causes["receiver_http_503"] != 1 {
		t.Fatalf("submission failure causes: %v", causes)
	}
	heads, _, _, err = m.SubmissionHeads(t.Context(), t0.Add(time.Hour))
	must(t, err)
	if len(heads) != 1 || heads[0].Outcome.Failures != 1 {
		t.Fatal("delivery did not record the failure")
	}
	must(t, m.RecordSubmissionDelivery(t.Context(), fresh.Payload.ID, contract.WebhookOutcome{Delivered: true}))
	causes, err = m.FailedSubmissions(t.Context())
	must(t, err)
	if len(causes) != 0 {
		t.Fatalf("settled delivery still counted: %v", causes)
	}
	heads, oldest, _, err := m.SubmissionHeads(t.Context(), t0.Add(time.Hour))
	must(t, err)
	if len(heads) != 0 || oldest != nil {
		t.Fatal("settled delivery remains")
	}
}

// A job's records stay while an attempt of it may still hold a machine.
func TestRetentionWaitsForRelease(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	old := t0.Add(-2 * RecordRetention)
	a := &store.Attempt{Ref: contract.AttemptRef{Job: "held", Attempt: 1}, Machine: "gone", GrantedAt: old, EndedAt: &old, Outcome: contract.OutcomeHostFault}
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"held", "free"} {
			if err := tx.PutJob(&store.Job{ID: id, Spec: spec(id), Attempt: 1, State: contract.StateFailed, Queued: old, FinishedAt: &old, Revision: 2}); err != nil {
				return err
			}
		}
		return tx.PutAttempt(a)
	})
	must(t, err)
	env.reopen()
	must(t, env.q.PruneRecords(t.Context()))
	if s := env.q.RecordRetentionHealth(); s.FamiliesDetached != 1 || s.FamiliesDeferred != 1 {
		t.Fatalf("retention: %+v", s)
	}
	_, err = env.q.Job(t.Context(), "held")
	must(t, err)
	a.Released = true
	_, err = env.q.db.Write(func(tx *store.Tx) error { return tx.PutAttempt(a) })
	must(t, err)
	must(t, env.q.PruneRecords(t.Context()))
	if _, err := env.q.Job(t.Context(), "held"); code(err) != contract.CodeJobUnknown {
		t.Fatalf("lookup of released job: %v, want job unknown", err)
	}
}

func TestExpiredPrivateDeletion(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{
		"ephemeral", "host policy", "legacy ordinary", "legacy job policy", "legacy host policy",
		"legacy private report", "removed", "removed before expiry", "removed returns with data",
	} {
		t.Run(mode, func(t *testing.T) {
			e := newEnv(t)
			s := spec("run")
			if mode == "ephemeral" || mode == "legacy job policy" || strings.HasPrefix(mode, "removed") {
				s.Advanced = &contract.Advanced{WorkerData: contract.WorkerDataEphemeral}
			}
			job := e.submit(s)
			inv := inventory
			if mode == "host policy" || mode == "legacy host policy" {
				inv.StorageRole = contract.NoRetainedData
			}
			e.checkinInventory(e.clock.Now(), "m1", "s1", inv)
			e.tick()
			start := find(e.checkinInventory(e.clock.Now(), "m1", "s1", inv), contract.ActStart)
			if start == nil {
				t.Fatal("no start offer")
			}
			ref := start.Ref
			e.checkinInventory(e.clock.Now(), "m1", "s1", inv, running(ref))
			if strings.HasPrefix(mode, "legacy") || mode == "removed before expiry" {
				// Offers from before the upgrade or during a rollback omit
				// the effective mode.
				_, err := e.q.db.Write(func(tx *store.Tx) error {
					var a store.Attempt
					ok, err := tx.Get(store.Attempts, store.AttemptID(ref), &a)
					if err != nil || !ok {
						return fmt.Errorf("running attempt found=%v: %w", ok, err)
					}
					a.PrivateData = false
					return tx.PutAttempt(&a)
				})
				must(t, err)
				e.reopen()
			}
			if mode == "legacy private report" {
				report := running(ref)
				report.PrivateData = true
				e.checkin("m1", "s1", report)
			}
			must(t, e.complete("m1", "s1", ref, true, contract.OutcomeAccepted, nil))
			wantPending := mode != "legacy ordinary" && mode != "legacy host policy"
			checkHistory := func(pending bool) {
				t.Helper()
				j := e.job(job.ID)
				if (j.WorkerDataPending[ref.Attempt] == "m1") != pending || j.WorkerDataDeletions[ref.Attempt].Verified {
					t.Fatalf("before expiry: pending=%v receipts=%v", j.WorkerDataPending, j.WorkerDataDeletions)
				}
			}
			checkHistory(wantPending)
			switch mode {
			case "legacy ordinary":
				inv.StorageRole = contract.NoRetainedData
			case "legacy host policy", "host policy":
				inv.StorageRole = ""
			}
			e.checkinInventory(e.clock.Now(), "m1", "s1", inv)
			checkHistory(wantPending)
			r := contract.AttemptReport{Ref: ref, PrivateData: true, Phase: contract.PhaseReleased,
				Deletion: &contract.DeletionReceipt{Machine: "m1", At: e.clock.Now(), Removed: []string{"attempt_tree", "custody_payload"}}}
			if mode == "legacy host policy" {
				r.Deletion.Verified = true
				if reply := e.checkin("m1", "s1", r); !slices.Contains(reply.DeletionAcks, ref) {
					t.Fatalf("untracked legacy receipt: %+v", reply)
				}
			}
			remove := func() {
				t.Helper()
				waiting, err := e.q.Leave(e.ctx, "m1", false)
				must(t, err)
				if waiting {
					t.Fatal("removal is still waiting")
				}
				if _, err := e.q.HostState(e.ctx, "m1"); code(err) != contract.CodeMachineUnknown {
					t.Fatalf("removed machine lookup: %v", err)
				}
			}
			checkRecord := func(present, settled bool) {
				t.Helper()
				must(t, e.q.db.Read(func(tx *store.Tx) error {
					d, ok, err := tx.ExpiredDeletion(ref)
					if ok != present || ok && (d.Machine != "m1" || (d.SettledAt != 0) != settled) {
						t.Fatalf("expired deletion: %+v, present=%v, want present=%v settled=%v", d, ok, present, settled)
					}
					return err
				}))
			}
			e.clock.Advance(RecordRetention - time.Second)
			must(t, e.q.PruneRecords(e.ctx))
			_ = e.job(job.ID)
			checkRecord(false, false)
			if mode == "removed before expiry" || mode == "removed returns with data" {
				remove()
				e.checkin("m1", "s2")
				e.reopen()
				wantPending = false
				checkHistory(false)
				if mode == "removed returns with data" {
					r := contract.AttemptReport{Ref: ref, PrivateData: true, Phase: contract.PhaseExited}
					if d := find(e.checkin("m1", "s2", r), contract.ActRelease); d == nil || !d.ResultAccepted {
						t.Fatalf("returning private attempt did not get release: %+v", d)
					}
					wantPending = true
					checkHistory(true)
				}
			}
			e.clock.Advance(2 * time.Second)
			must(t, e.q.PruneRecords(e.ctx))
			e.reopen()
			if _, err := e.q.Job(e.ctx, job.ID); code(err) != contract.CodeJobUnknown {
				t.Fatalf("expired job lookup: %v", err)
			}
			must(t, e.q.db.Read(func(tx *store.Tx) error {
				n, err := tx.Count(store.Attempts, "job = ?", job.ID)
				if n != 0 {
					t.Fatalf("retention left %d attempt rows", n)
				}
				return err
			}))
			checkRecord(wantPending, false)

			if mode == "removed" {
				e.clock.Advance(machineLossGrace + time.Second)
				remove()
				e.reopen()
				checkRecord(false, false)
			}
			send := func(report contract.AttemptReport) contract.CheckinReply {
				return custodyCheckin(e, "m1", "s2", "s1", report)
			}
			if mode == "removed" || !wantPending {
				r.Deletion.Verified = true
				if reply := send(r); len(reply.DeletionAcks) != 0 || !slices.Contains(reply.Stale, ref) {
					t.Fatalf("report without obligation: %+v", reply)
				}
				return
			}
			replay := contract.AttemptReport{Ref: ref, PrivateData: true, Phase: contract.PhaseExited}
			if d := find(send(replay), contract.ActRelease); d == nil || !d.ResultAccepted || d.Ref != ref {
				t.Fatalf("expired result transfer: %+v", d)
			}
			if reply := send(r); len(reply.DeletionAcks) != 0 || len(reply.Stale) != 0 {
				t.Fatalf("unverified receipt: %+v", reply)
			}
			checkRecord(true, false)
			r.Deletion.Verified = true
			if reply := e.checkin("m2", "other", r); len(reply.DeletionAcks) != 0 || !slices.Contains(reply.Stale, ref) {
				t.Fatalf("foreign receipt: %+v", reply)
			}
			for range 2 {
				if reply := send(r); !slices.Contains(reply.DeletionAcks, ref) || len(reply.Stale) != 0 {
					t.Fatalf("verified receipt: %+v", reply)
				}
				e.reopen() // the worker may have lost the acknowledgement
				checkRecord(true, true)
			}
			e.clock.Advance(RecordRetention + time.Second)
			must(t, e.q.PruneRecords(e.ctx))
			checkRecord(false, false)
		})
	}
}

// A machine takes over with its clock days ahead: nothing goes by its age until
// other machines show the same time, whichever leads next. After a real stop of
// a week the time that passes since counts, even with nobody to ask.
func TestAClockThatIsAheadDeletesNothing(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	right := false
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		done := &store.Job{ID: "done", Spec: spec("done"), State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Outputs: contract.FileManifest{"out": ref(1)}, Revision: 2}
		return errors.Join(tx.PutJob(done), tx.Put(store.Files, ref(1).SHA256, store.File{OwnedFile: contract.OwnedFile{FileRef: ref(1)}, Seen: t0}, t0.UnixNano()))
	})
	must(t, err)
	env.cfg.TimeIsRight = func() bool { return right }
	kept := func(want bool) {
		t.Helper()
		must(t, env.q.PruneRecords(t.Context()))
		now, err := env.q.DeletionTime()
		must(t, err)
		files, err := env.q.CondemnFiles(t.Context(), now.Add(-DefaultFileRetention))
		must(t, err)
		_, missing := env.q.Job(t.Context(), "done")
		if (missing == nil) != want || (len(files) == 0) != want {
			t.Fatalf("job: %v, files to delete: %d; want them kept: %v", missing, len(files), want)
		}
	}
	jump := func(d time.Duration) {
		t.Helper()
		must(t, env.q.Close())
		env.clock.Advance(d)
		env.open()
	}
	jump(8 * 24 * time.Hour)
	kept(true)
	if env.job("done").FilesExpired {
		t.Error("a job's files count as expired")
	}
	jump(time.Minute) // another machine, as wrong as this one
	kept(true)
	right = true
	kept(false)
}

func TestAQueueThatWasOffCleansUp(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "done", Spec: spec("done"), State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Revision: 2})
	})
	must(t, err)
	must(t, env.q.Close())
	env.cfg.TimeIsRight = func() bool { return false }
	env.clock.Advance(8 * 24 * time.Hour)
	env.open()
	for day := range 8 {
		must(t, env.q.PruneRecords(t.Context()))
		if _, err := env.q.Job(t.Context(), "done"); err != nil {
			t.Fatalf("day %d: %v", day, err)
		}
		env.clock.Advance(24 * time.Hour)
	}
	must(t, env.q.PruneRecords(t.Context()))
	if _, err := env.q.Job(t.Context(), "done"); code(err) != contract.CodeJobUnknown {
		t.Errorf("lookup of finished job: %v, want job unknown", err)
	}
}

func TestResumeRefusesExpiredCheckpoint(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	save := ref(9)
	e.blobs.add(save)
	must(t, e.q.FileStored(e.ctx, save))
	// Older queues saved this terminal state on infrastructure failure.
	// The retained row remains readable after the file retention window.
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "failed-save", Spec: spec("resume"), State: contract.StateFailed,
			Diagnostic: "infrastructure_retries_exhausted", Queued: t0, FinishedAt: tptr(t0), Revision: 2,
			Checkpoint: &store.Checkpoint{Generation: 1, Files: contract.FileManifest{"save": save}}})
	})
	must(t, err)
	e.reopen()
	e.clock.Advance(DefaultFileRetention + time.Second)
	condemned, err := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-DefaultFileRetention))
	must(t, err)
	if len(condemned) != 1 || condemned[0] != save {
		t.Fatalf("expected the sweep to condemn the saved file, got %v", condemned)
	}
	e.blobs.expire(condemned...)
	must(t, e.q.FinishFileSweep(e.ctx, condemned))
	j := e.job("failed-save")
	if !j.FilesExpired {
		t.Fatal("fixture should report expired files")
	}
	if action := j.FailureAction(); strings.Contains(action, "resume") || !strings.Contains(action, "resubmit") {
		t.Errorf("failure action still promises a checkpoint: %q", action)
	}
	if got, err := e.q.Resume(e.ctx, j.ID, contract.ResumeJobRequest{IfRevision: j.PauseRevision}); code(err) != contract.CodeResultExpired {
		t.Errorf("resume with expired files: state %q, error %v", got.State, err)
	}
	if got := e.job(j.ID); got.State != contract.StateFailed || got.Revision != j.Revision {
		t.Fatalf("refused resume changed the retained job: state %q, revision %d", got.State, got.Revision)
	}
}
