package core

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Drive the three owners until this call and all resulting traffic settle.
func drive[T any](v *voters, call func() (T, error)) (T, error) {
	v.t.Helper()
	var result T
	var err error
	done := make(chan struct{})
	go func() { result, err = call(); close(done) }()
	v.drain()
	select {
	case <-done:
	default:
		v.t.Fatal("call stalled after draining voters")
	}
	return result, err
}

func TestLeaderAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		ctx := t.Context()
		if err := e.q.SetReceiver(ctx, "p", "created", contract.Receiver{URL: "https://example.invalid", Event: contract.EventSubmitted}); err != nil {
			t.Fatal(err)
		}
		v := newVoters(t, e)
		l := v.open(e.cfg)
		base := l.applied
		r := contract.SubmitRequest{Spec: spec("original")}
		r.Spec.SubmissionKey = "first"
		r.Spec.Files = contract.FileManifest{"in": ref(1)}
		e.blobs.add(ref(1))
		op := WithOperationID(ctx, "submit")
		abandoned, cancel := context.WithCancel(op)
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := l.Submit(abandoned, r); done <- err }()
		v.holdProposal()
		if !l.q.mu.TryLock() {
			t.Fatal("owner held queue lock across quorum wait")
		}
		premature := len(l.q.jobs) != 0 || l.applied != base || len(done) != 0
		l.q.mu.Unlock()
		if premature {
			t.Fatal("submitted before commit")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled request: %v", err)
		}
		r.Spec.Run.Command[0] = "reused"
		v.drain()
		if len(l.q.jobs) != 1 || l.applied != base+1 {
			t.Fatal("lost abandoned commit")
		}
		for _, j := range l.q.jobs {
			if j.Spec.Run.Command[0] != "original" {
				t.Fatal("published caller-owned command")
			}
		}
		r.Spec.Run.Command[0] = "original"
		e.blobs.expire(ref(1))
		submit := func(ctx context.Context) (contract.Job, error) {
			return drive(v, func() (contract.Job, error) { return l.Submit(ctx, r) })
		}
		job, err := submit(op)
		if err != nil || job.State != contract.StateQueued || l.applied != base+1 || e.blobs.stats != 1 {
			t.Fatalf("receipt retry repeated admission: %s %v", job.State, err)
		}
		r.NotifyTarget = "changed"
		if _, err := submit(op); !errors.Is(err, store.ErrOperationConflict) {
			t.Fatalf("changed notify reused receipt: %v", err)
		}
		r.NotifyTarget = ""
		repeat, err := submit(WithOperationID(ctx, "same-key"))
		if err != nil || repeat.ID != job.ID || e.blobs.stats != 1 {
			t.Fatalf("bound key repeated file checks: %v", err)
		}
		r.Spec.Run.Command[0] = "other"
		if _, err := submit(WithOperationID(ctx, "other")); code(err) != contract.CodeSubmissionConflict {
			t.Fatalf("different spec reused key: %v", err)
		}
		for _, d := range v.drivers[1:] {
			if err := d.LocalSnapshot(func(tx *store.Tx) error {
				sub, err := tx.Submission("p", "first")
				if err != nil || sub == nil || sub.Job != job.ID {
					t.Fatalf("missing replicated binding: %+v %v", sub, err)
				}
				j, err := tx.Job(job.ID)
				if err != nil || j == nil || j.Spec.Run.Command[0] != "original" {
					t.Fatalf("missing replicated job: %v", err)
				}
				heads, _, _, err := tx.SubmissionHeads(e.clock.Now())
				if err != nil || len(heads) != 1 || heads[0].Payload.JobID != job.ID {
					t.Fatalf("missing submitted obligation: %+v %v", heads, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestLeaderSubmissionFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		ctx := t.Context()
		r := contract.SubmitRequest{Spec: spec("test")}
		r.Spec.Files = contract.FileManifest{"in": ref(2)}
		r.Spec.SubmissionKey = "race"
		e.blobs.add(ref(2))
		block := make(chan struct{})
		e.blobs.block = block
		var j contract.Job
		var err error
		go func() { j, err = l.Submit(WithOperationID(ctx, "blocked"), r) }()
		v.drain()
		if e.blobs.stats != 1 || !l.q.mu.TryLock() {
			t.Fatal("verification blocked queue or never started")
		}
		l.q.mu.Unlock()
		c, cancelErr := drive(v, func() (contract.Cancellation, error) {
			return l.CancelKey(WithOperationID(ctx, "reserve"), "p", "race")
		})
		if cancelErr != nil || !c.WillNotRun || c.JobID != nil {
			t.Fatalf("reservation while verifying: %+v %v", c, cancelErr)
		}
		close(block)
		v.drain()
		if err != nil || j.State != contract.StateCancelled || j.ID == "" || len(l.q.jobs) != 0 {
			t.Fatalf("lost racing cancellation: %s %v", j.State, err)
		}
		l = v.open(e.cfg)
		got, err := drive(v, func() (contract.Job, error) { return l.Submit(WithOperationID(ctx, "retry"), r) })
		if err != nil || got.ID != j.ID || got.State != contract.StateCancelled || e.blobs.stats != 1 {
			t.Fatalf("lost cancellation binding on rebuild: %+v %v", got, err)
		}
		r.Spec.SubmissionKey = ""
		r.NotifyTarget = "missing"
		if _, err := drive(v, func() (contract.Job, error) { return l.Submit(WithOperationID(ctx, "notify"), r) }); code(err) != contract.CodeCompletionTargetUnregistered {
			t.Fatalf("missing receiver accepted: %v", err)
		}
		r.NotifyTarget = ""
		l.q.mu.Lock()
		l.q.condemned[ref(2).SHA256] = true
		l.q.mu.Unlock()
		if _, err := drive(v, func() (contract.Job, error) { return l.Submit(WithOperationID(ctx, "removed"), r) }); code(err) != contract.CodeFileStoreBusy {
			t.Fatalf("accepted condemned input: %v", err)
		}
	})
}

func TestLeaderJobControl(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		ctx := t.Context()
		op := func(id string) context.Context { return WithOperationID(ctx, id) }
		s := spec("split")
		s.Outputs = map[string]string{"out": "out"}
		s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
		submit := func(id string, s contract.Spec) (contract.Job, error) {
			return drive(v, func() (contract.Job, error) { return l.Submit(op(id), contract.SubmitRequest{Spec: s}) })
		}
		j, err := submit("create", s)
		if err != nil || j.FanOut == nil || len(j.FanOut.Children) != 2 {
			t.Fatalf("fan-out admission: %v", err)
		}
		prefix := j.ID[:12]
		pause := func() (contract.Job, error) {
			return drive(v, func() (contract.Job, error) {
				return l.Pause(op("pause"), prefix, contract.PauseJobRequest{Reason: "hold"})
			})
		}
		p, err := pause()
		if err != nil || p.State != contract.StatePaused || p.PauseRevision == 0 {
			t.Fatalf("pause: %s %v", p.State, err)
		}
		resume := func(rev uint64) (contract.Job, error) {
			return drive(v, func() (contract.Job, error) {
				return l.Resume(op("resume"), j.ID, contract.ResumeJobRequest{IfRevision: rev})
			})
		}
		if _, err := resume(0); code(err) != "job_pause_revision_conflict" {
			t.Fatalf("stale resume accepted: %v", err)
		}
		if got, err := resume(p.PauseRevision); err != nil || got.State != contract.StateQueued {
			t.Fatalf("resume: %s %v", got.State, err)
		}
		seq := l.applied
		if got, err := pause(); err != nil || got.State != contract.StateQueued || l.applied != seq {
			t.Fatalf("pause retry repeated transition: %s %v", got.State, err)
		}
		c, err := drive(v, func() (contract.Cancellation, error) { return l.Cancel(op("cancel"), prefix) })
		if err != nil || c.JobID == nil || *c.JobID != j.ID || !c.WillNotRun {
			t.Fatalf("cancel: %+v %v", c, err)
		}
		l = v.open(e.cfg)
		got, err := submit("create", s)
		if err != nil || got.ID != j.ID || got.State != contract.StateCancelled || got.CancellationScope == nil || len(got.CancellationScope.Pieces) != 2 {
			t.Fatalf("unkeyed retry lost cancelled pieces: %+v %v", got, err)
		}
		page, err := drive(v, func() (contract.LedgerPage, error) { return l.Ledger(ctx, prefix, 0, -1, 10) })
		if err != nil || page.JobID != j.ID || !page.Complete || len(page.Entries) != 4 {
			t.Fatalf("missing committed ledger: %+v %v", page, err)
		}
		logs, err := drive(v, func() ([]contract.Log, error) { return l.Logs(ctx, prefix, 0) })
		if err != nil || len(logs) != 0 {
			t.Fatalf("logs: %+v %v", logs, err)
		}
		consumer := spec("consumer")
		consumer.After = &contract.PieceDependency{Job: j.ID, Piece: "a", Outputs: map[string]string{"in": "out"}}
		child, err := submit("dependency", consumer)
		if err != nil || child.State != contract.StateCancelled {
			t.Fatalf("forgot finished producer: %s %v", child.State, err)
		}
	})
}

func TestLeaderJobReadIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("job"))
		v := newVoters(t, e)
		blocked := make(chan struct{})
		e.cfg.Portability = func(contract.Job, []contract.Variant, *contract.Extension, contract.View) *contract.JobPortability {
			<-blocked
			return nil
		}
		l := v.open(e.cfg)
		done := make(chan error, 1)
		go func() { _, err := l.Job(t.Context(), "missing"); done <- err }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("negative lookup bypassed quorum")
		}
		v.drain()
		if err := <-done; code(err) != contract.CodeJobUnknown {
			t.Fatalf("negative lookup: %v", err)
		}
		var got contract.Job
		go func() {
			var err error
			got, err = l.Job(t.Context(), j.ID)
			done <- err
		}()
		v.drain()
		if len(done) != 0 {
			t.Fatal("job returned before portability finished")
		}
		if !l.q.mu.TryLock() {
			t.Fatal("portability held queue lock")
		}
		l.q.mu.Unlock()
		m := pb.Message{Type: pb.MsgHeartbeat, From: 2, To: 1, Term: l.term + 1}
		frame, err := m.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		if err := v.drivers[1].Step(2, frame); err != nil {
			t.Fatal(err)
		}
		close(blocked)
		if err := <-done; err != nil || got.ID != j.ID || got.State != j.State {
			t.Fatalf("lost quorum-confirmed job after step-down: %+v %v", got, err)
		}
		if _, err := l.Job(t.Context(), j.ID); !errors.Is(err, shared.ErrUnavailable) {
			t.Fatalf("former leader admitted a new lookup: %v", err)
		}
	})
}
