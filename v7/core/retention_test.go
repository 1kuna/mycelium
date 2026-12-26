package core

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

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
	if _, err := m.Job(t.Context(), "expired"); err == nil {
		t.Fatal("expired job remains")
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
	if _, err := env.q.Job(t.Context(), "held"); err == nil {
		t.Fatal("the released job's records remain")
	}
}

func TestRetentionWaitsForEphemeralDeletion(t *testing.T) {
	t.Parallel()
	for _, source := range []string{"job", "inventory"} {
		t.Run(source, func(t *testing.T) {
			e := newEnv(t)
			s := spec("ephemeral")
			inv := inventory
			if source == "job" {
				s.WorkerData = contract.WorkerDataEphemeral
			} else {
				inv.StorageRole = contract.NoRetainedData
			}
			j := e.submit(s)
			e.checkinInventory(t0, "m1", "s1", inv)
			e.tick()
			d := find(e.checkinInventory(t0, "m1", "s1", inv), contract.ActStart)
			if d == nil || d.Launch.WorkerData != contract.WorkerDataEphemeral {
				t.Fatalf("expected an ephemeral launch: %+v", d)
			}
			a := d.Ref
			e.checkinInventory(t0, "m1", "s1", inv, running(a))
			must(t, e.complete("m1", "s1", a, true, contract.OutcomeAccepted, nil))
			e.clock.Advance(RecordRetention + time.Second)
			e.reopen()
			must(t, e.q.PruneRecords(t.Context()))
			if got := e.job(j.ID); got.WorkerDataPending[a.Attempt] != "m1" || !got.ReleaseConfirmed {
				t.Fatalf("pending %v released %v", got.WorkerDataPending, got.ReleaseConfirmed)
			}

			report := contract.AttemptReport{Ref: a, Phase: contract.PhaseReleased, PrivateData: true,
				Deletion: &contract.DeletionReceipt{Machine: "m1", Verified: true, At: e.clock.Now(), Removed: []string{"attempt_tree", "custody_payload"}}}
			reply := e.checkinInventory(e.clock.Now(), "m1", "s1", inv, report)
			if len(reply.DeletionAcks) != 1 || reply.DeletionAcks[0] != a {
				t.Fatalf("receipt was not acknowledged: %v", reply.DeletionAcks)
			}
			must(t, e.q.PruneRecords(t.Context()))
			if got := e.job(j.ID); !got.WorkerDataDeletions[a.Attempt].Verified || len(got.WorkerDataPending) != 0 {
				t.Fatalf("deletions %v pending %v", got.WorkerDataDeletions, got.WorkerDataPending)
			}

			e.clock.Advance(RecordRetention + time.Second)
			must(t, e.q.PruneRecords(t.Context()))
			if _, err := e.q.Job(t.Context(), j.ID); err == nil {
				t.Fatal("job is still present after the deletion receipt aged out")
			}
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
	if _, err := env.q.Job(t.Context(), "done"); err == nil {
		t.Error("the job is still there")
	}
}
