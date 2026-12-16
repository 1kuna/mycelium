package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

// Paged members expire the same records as the standalone queue, in
// bounded decisions: the finished job with its attempt, logs and
// observation goes; the recent and live jobs and the learning stay.
// A removal cut short by a decision's budget resumes in the next one, and
// a cancel succeeds between any two decisions, including while a fan-out's
// pieces outlive their expired parent.
func TestCommandRecordRetention(t *testing.T) {
	e := newEnv(t)
	// Imported observations are not in time order: a young row leads.
	young := contract.Observation{Machine: "m2", At: e.clock.Now().Add(RecordRetention + time.Hour), Outcome: contract.OutcomeAccepted, Work: "w", Run: time.Minute}
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		_, err := tx.Append(store.Observations, young, young.At.UnixNano())
		return err
	})
	must(t, err)
	split := spec("split")
	split.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}, {Key: "c"}}}
	family := e.submit(split)
	_, err = e.q.Cancel(e.ctx, family.ID)
	must(t, err)
	gone := append([]string{family.ID}, family.FanOut.Children...)
	var done contract.Job
	for range 5 {
		done = e.submit(spec("x"))
		ran := e.start("m1", "s1")
		must(t, e.complete("m1", "s1", ran, true, contract.OutcomeAccepted, nil))
		e.checkin("m1", "s1")
		e.checkin("m1", "s1")
		gone = append(gone, done.ID)
	}
	at := *e.stored(done.ID).FinishedAt
	_, err = e.q.db.Write(func(tx *store.Tx) error {
		for range 3 * pruneDecision {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: done.ID, At: at, Text: "line"}, done.ID, at.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e.clock.Advance(time.Hour)
	recent := e.submit(spec("y"))
	_, err = e.q.Cancel(e.ctx, recent.ID)
	must(t, err)
	live := e.submit(spec("z"))
	var spare []string
	for range 64 {
		spare = append(spare, e.submit(spec("z")).ID)
	}
	e.clock.Advance(RecordRetention - 30*time.Minute)
	r, _, _ := migrateCommands(t, e)
	cutoff := e.clock.Now().Add(-RecordRetention).UnixNano()
	decisions := 0
	// Pieces go in the pass after the one that removes their parent.
	for range 2 {
		for _, phase := range pruneOrder {
			var next uint64
			for {
				got := applyEvent(t, r, command.Event{Op: command.Prune, Phase: phase, Cutoff: cutoff, Ordinal: next}, testChoices(r))
				decisions++
				var res pruneResult
				must(t, json.Unmarshal(got.Result, &res))
				if res.Removed > pruneDecision {
					t.Fatalf("phase %d removed %d in one decision", phase, res.Removed)
				}
				if phase == pruneJobs && len(spare) > 0 {
					f := testChoices(r)
					f.Clock = e.clock.Now().UnixNano()
					jobCommandAt(t, r, command.Request{Op: command.Cancel, First: spare[0]}, nil, f)
					spare = spare[1:]
				}
				if phase == pruneJobs || phase == pruneObservations {
					if next = res.Next; next == 0 {
						break
					}
				} else if res.Removed == 0 {
					break
				}
			}
		}
	}
	if decisions < 4 {
		t.Fatalf("%d decisions: the logs alone need several", decisions)
	}
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		kept := map[string]bool{recent.ID: true, live.ID: true}
		for _, id := range gone {
			kept[id] = false
		}
		for id, want := range kept {
			_, err := store.PagedData(v, store.Jobs, id)
			if found := err == nil; found != want || err != nil && !errors.Is(err, paged.ErrMissing) {
				t.Errorf("job %s kept %v, want %v (%v)", id, found, want, err)
			}
		}
		for _, table := range []string{store.Attempts, store.Logs, store.Ledger} {
			n, err := firstRow(v, table, "job", done.ID)
			if err != nil || n != 0 {
				t.Errorf("%s row %d of the expired job remains (%v)", table, n, err)
			}
		}
		n, more, err := store.NextRow(v, store.Observations, paged.Key{})
		if err != nil || !more {
			t.Fatalf("young observation gone: %v", err)
		}
		if _, more, err := store.NextRow(v, store.Observations, store.AfterRow(store.Observations, n)); err != nil || more {
			t.Errorf("expired observation kept: %v", err)
		}
		var state learn.State
		if _, err := pagedRow(v, store.Settings, learnedSetting, &state); err != nil || state.Folded != 5 {
			t.Errorf("learned state folded %d (%v)", state.Folded, err)
		}
		return nil
	}))
}

func readMember(t *testing.T, env *env, e *executor) *Member {
	owner := &terminalOwner{clock: env.clock, ctx: t.Context(), term: 2, exec: e}
	return &Member{opened: readiness{2, workerChoices(e, 2).OpenedAt}, memberOwner: owner, clock: env.clock, config: env.cfg, exec: e}
}

func TestLegacyJobReads(t *testing.T) {
	env := newEnv(t)
	s := spec("done")
	s.Logs = "none"
	s.ExpectedMinutes = 17
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "paused", State: contract.StatePaused, Spec: s, Queued: t0, Revision: 2, PauseRevision: 2, Pause: &contract.JobPause{Reason: "held"}}); err != nil {
			return err
		}
		return tx.PutJob(&store.Job{ID: "failed", Spec: s, Attempt: 1, Notify: "finish", State: contract.StateFailed, Queued: t0, FinishedAt: tptr(t0), Revision: 3, Reason: "stopped", Diagnostic: "infrastructure_retries_exhausted", Checkpoint: &store.Checkpoint{Generation: 3, Files: contract.FileManifest{"saved": ref(1)}}})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	read := func() {
		m := readMember(t, env, e)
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
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			j, err := e.deliveries.waitJob(v, "failed")
			if err != nil {
				return err
			}
			if j.Checkpoint == nil || j.Checkpoint.Generation != 3 {
				t.Fatalf("completion checkpoint: %+v", j.Checkpoint)
			}
			return nil
		}))
		heads, _, err := m.CompletionHeads(t.Context(), t0)
		must(t, err)
		if len(heads) != 1 || heads[0].ReceiverName != "finish" || heads[0].Payload.JobID != "failed" || heads[0].Payload.Reason != "stopped" || !strings.Contains(heads[0].Payload.Next, "retained checkpoint") {
			t.Fatalf("delivery: %+v", heads)
		}
	}
	read()
	e = planCopy(t, e)
	read()
}

func TestPartialDelivery(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		old := t0.Add(-2 * RecordRetention)
		if err := tx.PutJob(&store.Job{ID: "expired", Spec: spec("old"), State: contract.StateCancelled, Queued: old, FinishedAt: &old, Revision: 2}); err != nil {
			return err
		}
		for range pruneDecision - 1 {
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
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(-RecordRetention).UnixNano()}, workerChoices(e, 2))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		j, err := loadControl(v, "expired")
		if err != nil {
			return err
		}
		if _, err := loadJob(v, j.ID); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("expected interrupted spec deletion for %d: %v", j.SpecRef, err)
		}
		return nil
	}))
	m := readMember(t, env, e)
	var meter paged.ReadMeter
	heads, _, err := m.CompletionHeads(meter.Context(t.Context()), t0)
	must(t, err)
	if meter.Pages.Load() > 32 {
		t.Fatalf("delivery read input manifests: %d pages", meter.Pages.Load())
	}
	if len(heads) == 2 && heads[0].Payload.JobID == "failed" {
		heads[0], heads[1] = heads[1], heads[0]
	}
	if len(heads) != 2 || heads[1].Payload.JobID != "failed" || strings.Contains(heads[1].Payload.Next, "myce logs") || heads[0].Payload.JobID != "pending" || heads[0].ReceiverName != "done" || heads[0].Payload.ResultReference["out"] != ref(2) {
		t.Fatalf("heads: %+v", heads)
	}
	_, err = m.View(t.Context())
	must(t, err)
}

type waitSubscription struct {
	memberOwner
	beforeSubscribe func()
}

func (o waitSubscription) Leadership(term uint64) (context.Context, error) {
	o.beforeSubscribe()
	return o.memberOwner.Leadership(term)
}

func TestWaitWithBusyWriter(t *testing.T) {
	synctest.Test(t, waitWithBusyWriter)
}

func waitWithBusyWriter(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "queued", State: contract.StateQueued, Spec: spec("work"), Queued: t0, WaitingSince: t0, Revision: 3})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	checkinCommand(t, e, workerRound(1), 2)
	m := readMember(t, env, e)
	// Commit revision four between the initial read and event replay.
	// Keep the next private transaction open through the wake-up and reread.
	m.memberOwner = waitSubscription{m.memberOwner, func() {
		jobCommandAt(t, e, command.Request{Op: command.Cancel, First: "queued"}, nil, workerChoices(e, 2))
		base := e.data.Current()
		binding := paged.Binding{Base: base, Next: paged.Position{Index: base.Index + 1, Term: base.Term, Sequence: base.Sequence + 1}, Command: [32]byte{1}}
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, _, err := e.data.AdvanceIndexed(t.Context(), binding, 0, func(*paged.Batch, *paged.Cursor) (bool, error) {
				close(entered)
				<-release
				return false, context.Canceled
			})
			done <- err
		}()
		select {
		case <-entered:
			t.Cleanup(func() {
				close(release)
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("writer: %v", err)
				}
			})
		case err := <-done:
			t.Fatalf("writer exited early: %v", err)
		}
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	reply, err := m.Wait(ctx, contract.WaitRequest{IDs: []string{"queued"}, After: map[string]uint64{"queued": 3}, Seconds: 30})
	must(t, err)
	if len(reply.Jobs) != 1 || reply.Jobs[0].Revision != 4 || reply.Jobs[0].State != contract.StateCancelled {
		t.Fatal(reply)
	}
	// Wait cancels its subscription when it returns. Let the subscriber
	// release the read slot before the store cleanup tries to close it.
	synctest.Wait()
}

func TestWaitPieces(t *testing.T) {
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
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneEvents}, workerChoices(e, 2))
	m := readMember(t, env, e)
	for round := range 2 {
		var meter paged.ReadMeter
		got, err := m.Wait(meter.Context(t.Context()), contract.WaitRequest{IDs: []string{"parent", "piece031"}})
		must(t, err)
		if len(got.Jobs) != 2 || got.Jobs[0].Reason != "31/33 pieces accepted, 1 paused, 1 cancelled" {
			t.Fatalf("wait: %+v", got)
		}
		t.Logf("round %d read %d pages", round, meter.Pages.Load())
		if round == 1 && meter.Pages.Load() > 15 {
			t.Fatal("warm wait reread finished pieces")
		}
		checkinCommand(t, e, workerRound(uint64(round+1)), 2)
	}
	detail, err := m.Job(t.Context(), "parent")
	must(t, err)
	if detail.Reason != "31/33 pieces accepted, 1 paused, 1 cancelled" {
		t.Fatalf("detail: %q", detail.Reason)
	}
}

func TestLegacyDeliveryChange(t *testing.T) {
	env := newEnv(t)
	specJob := spec("work")
	const doneJobs, readBudget = 62, 256 << 10
	outputs := contract.FileManifest{}
	// Long paths make the finished jobs exceed the read budget with
	// fewer indexed files per job.
	prefix := strings.Repeat("outputs/", 136)
	for i := range 8 {
		outputs[fmt.Sprint(prefix, i)] = ref(i + 1)
	}
	wire, err := json.Marshal(outputs)
	must(t, err)
	if doneJobs*len(wire) <= 2*readBudget {
		t.Fatal("unrelated output payloads would fit inside the delivery read budget")
	}
	_, err = env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "unrelated", Spec: specJob, State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}); err != nil {
			return err
		}
		for i := range doneJobs {
			if err := tx.PutJob(&store.Job{ID: fmt.Sprintf("done%02d", i), Spec: specJob, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Outputs: outputs, Revision: 2}); err != nil {
				return err
			}
		}
		if err := tx.PutJob(&store.Job{ID: "pending", Spec: specJob, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Notify: "done", Revision: 2}); err != nil {
			return err
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)

	e = planCopy(t, e)
	must(t, e.data.PrepareIndex(t.Context()))
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneEvents}, workerChoices(e, 2))
	m := readMember(t, env, e)
	for pass := range 3 {
		if pass == 2 {
			jobCommandAt(t, e, command.Request{Op: command.Reprioritize, First: "unrelated"}, contract.PriorityRequest{Project: specJob.Project, Priority: "urgent"}, workerChoices(e, 2))
		}
		var meter paged.ReadMeter
		heads, _, err := m.CompletionHeads(meter.Context(t.Context()), t0)
		must(t, err)
		if len(heads) != 1 || heads[0].Payload.JobID != "pending" {
			t.Fatalf("delivery: %+v", heads)
		}
		t.Logf("pass=%d pages=%d bytes=%d", pass, meter.Pages.Load(), meter.Bytes.Load())
		if pass == 1 && meter.Pages.Load() > 16 {
			t.Errorf("warm delivery reread group")
		}
		if meter.Bytes.Load() > readBudget {
			t.Errorf("delivery read unrelated payloads")
		}
	}
}

func TestWaitBuildProgress(t *testing.T) {
	env := newEnv(t)
	s := spec("build")
	s.Class = "production"
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"build", "old"} {
			j := &store.Job{ID: id, State: contract.StateQueued, Spec: s, StartWait: tptr(t0), StartBy: tptr(t0.Add(time.Hour)), StartBuildWait: &store.BuildWait{Machine: "builder", Receipt: id}, Queued: t0, WaitingSince: t0, Revision: 1}
			if err := tx.PutJob(j); err != nil {
				return err
			}
		}
		return tx.PutMachine(&store.Machine{ID: "builder", Preparation: &store.Preparation{ID: "build", Key: "recipe", ProgressUntil: t0.Add(15 * time.Minute)}})
	})
	must(t, err)
	env.clock.Advance(20 * time.Minute)
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneEvents}, workerChoices(e, 2))
	for _, mode := range []string{"seed", "restored"} {
		if mode == "restored" {
			e = planCopy(t, e)
		}
		m := readMember(t, env, e)
		reply, err := m.Wait(t.Context(), contract.WaitRequest{IDs: []string{"build", "old"}})
		must(t, err)
		if len(reply.Jobs) != 2 {
			t.Fatal(reply)
		}
		for _, job := range reply.Jobs {
			want := t0.Add(time.Hour)
			if job.ID == "build" {
				want = want.Add(15 * time.Minute)
			}
			if job.Spec.StartBy == nil || !job.Spec.StartBy.Equal(want) {
				t.Errorf("%s %s start_by=%v want %v", mode, job.ID, job.Spec.StartBy, want)
			}
		}
	}
}

func TestStatusRecipe(t *testing.T) {
	e, _, _ := migrateCommands(t, newEnv(t))
	s := spec("./run")
	s.Files = contract.FileManifest{"run": ref(1), ".myce-source.tar": ref(2), "input": ref(3)}
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "first"}, {Key: "second"}}}
	result, _ := jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
	var id string
	must(t, json.Unmarshal(result.Result, &id))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		parent, err := loadJob(v, id)
		if err != nil {
			return err
		}
		parent.Spec.Files = contract.FileManifest{}
		if err := parent.streamFiles(v, func(name string, ref contract.FileRef) error { parent.Spec.Files[name] = ref; return nil }); err != nil {
			return err
		}
		want := siblingRecipe(parent.Spec)
		cache := map[string]contract.WorkKey{}
		for _, child := range parent.Children {
			got, err := statusRecipe(v, cache, child)
			if err != nil || got != want {
				t.Fatalf("recipe %s want %s: %v", got, want, err)
			}
		}
		if len(cache) != 1 {
			t.Fatalf("shared family recipes: %d", len(cache))
		}
		return nil
	}))
}

func TestWaitDuringAttemptExpiry(t *testing.T) {
	env := newEnv(t)
	old := t0.Add(-2 * RecordRetention)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "failed", State: contract.StateFailed, Spec: spec("task"), Attempt: 3, Revision: 3, Queued: old, FinishedAt: &old}); err != nil {
			return err
		}
		for n := 1; n <= 3; n++ {
			if err := tx.PutAttempt(&store.Attempt{Ref: contract.AttemptRef{Job: "failed", Attempt: n}, StartedAt: &old, EndedAt: &old, Released: true}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(-RecordRetention).UnixNano()}, workerChoices(e, 2))
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		_, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: "failed", Attempt: 3})
		if ok || !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("expected interrupted source deletion: %v %v", ok, err)
		}
		return nil
	}))
	reply, err := readMember(t, env, e).Wait(t.Context(), contract.WaitRequest{IDs: []string{"failed"}})
	must(t, err)
	if len(reply.Jobs) != 1 || reply.Jobs[0].Revision != 3 || reply.Jobs[0].State != contract.StateFailed || reply.Jobs[0].StartedAt != nil {
		t.Fatal(reply)
	}
}

func TestStatusPeakExpiry(t *testing.T) {
	env := newEnv(t)
	old := t0.Add(-2 * RecordRetention)
	s := spec("work")
	s.ExcludedMachines = []string{"worker"}
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for _, id := range []string{"source", "target"} {
			at := t0
			if id == "source" {
				at = old
			}
			if err := tx.PutJob(&store.Job{ID: id, Spec: s, State: contract.StateSucceeded, Queued: at, FinishedAt: &at, Revision: 1}); err != nil {
				return err
			}
		}
		_, err := tx.Append(store.Observations, contract.Observation{Job: "source", At: t0, Peaks: map[string]contract.PoolPeak{"ram": {Clean: true, Bytes: 1234}}}, t0.UnixNano())
		return err
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	checkinCommand(t, e, workerRound(1), 2)
	peak := func(e *executor) int64 {
		job, err := readMember(t, env, e).Job(t.Context(), "target")
		must(t, err)
		if job.Portability == nil {
			t.Fatal("missing portability")
		}
		return int64(job.Portability.HostPeak)
	}
	if peak(e) != 1234 {
		t.Fatal("missing original peak")
	}
	applyEvent(t, e, command.Event{Op: command.Prune, Phase: pruneJobs, Cutoff: t0.Add(-RecordRetention).UnixNano()}, workerChoices(e, 2))
	warm, cold := peak(e), peak(planCopy(t, e))
	if warm != cold || cold != 0 {
		t.Fatalf("peak after deleting source: warm=%d cold=%d", warm, cold)
	}
}

func TestPruneSubmissionOwnership(t *testing.T) {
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
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	must(t, m.PruneRecords(t.Context()))
	heads, _, _, err := m.SubmissionHeads(t.Context(), t0)
	must(t, err)
	if len(heads) != 1 || heads[0].Outcome.Fence.Row != 1 {
		t.Fatal("missing delivery on row one")
	}
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		if _, err := loadControl(v, "expired"); !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("expired job: %v", err)
		}
		return nil
	}))
	out := contract.WebhookOutcome{Fence: heads[0].Outcome.Fence, Error: "receiver_http_503"}
	must(t, m.RecordSubmissionDelivery(t.Context(), fresh.Payload.ID, out))
	heads, _, _, err = m.SubmissionHeads(t.Context(), t0.Add(time.Hour))
	must(t, err)
	if len(heads) != 1 || heads[0].Outcome.Failures != 1 {
		t.Fatal("delivery did not record the failure")
	}
	must(t, m.RecordSubmissionDelivery(t.Context(), fresh.Payload.ID, contract.WebhookOutcome{Fence: heads[0].Outcome.Fence, Delivered: true}))
	heads, oldest, _, err := m.SubmissionHeads(t.Context(), t0.Add(time.Hour))
	must(t, err)
	if len(heads) != 0 || oldest != nil {
		t.Fatal("settled delivery remains")
	}
}
