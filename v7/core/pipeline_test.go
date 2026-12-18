package core

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestResidentPipelineLeaseCustody(t *testing.T) {
	t.Run("parent cancellation waits for an unleased resident", func(t *testing.T) {
		f := newPipelineFixture(t, 1)
		ack := func() string {
			t.Helper()
			c, err := f.e.q.Cancel(f.e.ctx, f.parent)
			if err != nil || c.Release == nil {
				t.Fatalf("cancel pipeline: %+v %v", c, err)
			}
			return *c.Release
		}
		if got := ack(); got != "pending" {
			t.Fatalf("parent release = %s while the resident holds custody", got)
		}
		f.e.tick()
		if err := f.e.complete(f.worker.Machine, f.worker.Session, f.worker.Replica, false, contract.OutcomePlanned, nil); err != nil {
			t.Fatal(err)
		}
		if got := ack(); got != "confirmed" {
			t.Fatalf("parent release = %s after the resident released", got)
		}
	})
	t.Run("restart and worker rebind", func(t *testing.T) {
		f := newPipelineFixture(t, 2)
		lease := f.pull(f.worker).Tasks[0]
		f.e.reopen()
		r := running(f.worker.Replica)
		r.LiveTree = true
		f.checkin(f.worker.Machine, "new", f.worker.Session, r)
		if _, err := f.e.q.PullPipeline(f.e.ctx, contract.PipelinePull{PipelineWorker: f.worker, Ready: f.ready}); !errors.Is(err, contract.ErrStale) {
			t.Fatalf("old worker session still holds a task: %v", err)
		}
		f.worker.Session = "new"
		got := f.pull(f.worker)
		if len(got.Tasks) != 1 || got.Tasks[0].Ref != lease.Ref {
			t.Fatalf("restart changed the resident's leased task: %+v", got)
		}
		f.finish(f.worker, lease.Ref, "")
		f.e.reopen()
		if j := f.e.job(lease.Ref.Job); j.State != contract.StateSucceeded || j.Pipeline.Attempts[0].DeletedAt == nil {
			t.Fatalf("rebound worker did not settle task: %+v", j.Pipeline)
		}
	})
	t.Run("planned release and requeue", func(t *testing.T) {
		f := newPipelineFixture(t, 1)
		lease := f.pull(f.worker).Tasks[0]
		if _, err := f.e.q.SetHostOff(f.e.ctx, contract.HostOff{Machine: f.worker.Machine, Off: true, Stop: true}); err != nil {
			t.Fatal(err)
		}
		if got := f.pull(f.worker); !got.Drain || !slices.Contains(got.Cancel, lease.Ref) || !custodyHeld(f.e, f.worker.Replica) {
			t.Fatalf("planned stop did not fence the resident while retaining its grant: %+v", got)
		}
		if err := f.e.complete(f.worker.Machine, f.worker.Session, f.worker.Replica, false, contract.OutcomePlanned, nil); err != nil {
			t.Fatal(err)
		}
		f.e.tick()
		if got := f.e.job(lease.Ref.Job); got.State != contract.StateQueued || got.InfrastructureRetries != 0 || custodyHeld(f.e, f.worker.Replica) {
			t.Fatalf("planned release did not return the unfinished lease: %s retries=%d", got.State, got.InfrastructureRetries)
		}
		next := f.start("m2")
		redo := f.pull(next).Tasks[0]
		if redo.Ref.Job != lease.Ref.Job || redo.Ref.Attempt != 2 {
			t.Fatalf("replacement changed item identity: %+v", redo)
		}
		f.finish(next, redo.Ref, "")
	})
	t.Run("lease loss and stale output", func(t *testing.T) {
		f := newPipelineFixture(t, 1)
		lease := f.pull(f.worker).Tasks[0]
		f.e.clock.Advance(machineLossGrace)
		f.e.tick()
		if err := f.e.q.SettlePipeline(f.e.ctx, f.result(f.worker, lease.Ref, "")); code(err) != contract.CodeCustodyPending {
			t.Fatalf("silent resident was not fenced: %v", err)
		}
		f.e.clock.Advance(machineLossGrace)
		f.e.tick()
		next := f.start("m2")
		redo := f.pull(next).Tasks[0]
		if redo.Ref.Job != lease.Ref.Job || redo.Ref.Attempt != 2 || !custodyHeld(f.e, f.worker.Replica) {
			t.Fatalf("loss changed task ID or inferred exact release: %+v", redo)
		}
		if err := f.e.q.SettlePipeline(f.e.ctx, f.result(f.worker, lease.Ref, "")); !errors.Is(err, contract.ErrStale) {
			t.Fatalf("expired resident could still publish: %v", err)
		}
		f.finish(next, redo.Ref, "")
	})
	t.Run("item failure and successful sibling", func(t *testing.T) {
		f := newPipelineFixture(t, 3)
		first := f.pull(f.worker).Tasks[0]
		f.finish(f.worker, first.Ref, "")
		batch := f.pull(f.worker)
		if len(batch.Tasks) != 2 {
			t.Fatalf("warm resident got %d items", len(batch.Tasks))
		}
		f.finish(f.worker, batch.Tasks[0].Ref, "unsupported frame")
		f.finish(f.worker, batch.Tasks[1].Ref, "")
		bad, good := f.e.job(batch.Tasks[0].Ref.Job), f.e.job(batch.Tasks[1].Ref.Job)
		if bad.State != contract.StateFailed || bad.Reason != "unsupported frame" || good.State != contract.StateSucceeded ||
			bad.Pipeline.Attempts[0].DeletedAt == nil || !custodyHeld(f.e, f.worker.Replica) {
			t.Fatalf("item failure affected sibling or released the card: %s %s", bad.State, good.State)
		}
		parent := f.e.job(f.parent)
		if !strings.Contains(bad.Next, "myce logs "+f.worker.Replica.Job) || parent.State != contract.StateFailed ||
			!strings.Contains(parent.Reason, "unsupported frame") || !strings.Contains(parent.Next, "task-stage IDs") {
			t.Fatalf("missing actionable failure from item or parent: %+v %+v", bad.Next, parent)
		}
	})
	t.Run("cancel during output verification", func(t *testing.T) {
		f := newPipelineFixture(t, 1)
		lease := f.pull(f.worker).Tasks[0]
		result := f.result(f.worker, lease.Ref, "")
		block, entered := make(chan struct{}), make(chan struct{})
		f.e.blobs.block, f.e.blobs.statEntered = block, entered
		done := make(chan error, 1)
		go func() { done <- f.e.q.SettlePipeline(f.e.ctx, result) }()
		<-entered
		c, err := f.e.q.Cancel(f.e.ctx, lease.Ref.Job)
		close(block)
		if err != nil || c.Release == nil || *c.Release != "pending" {
			t.Fatalf("cancel waited for output I/O or inferred cleanup: %+v %v", c, err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		got := f.e.job(lease.Ref.Job)
		if got.State != contract.StateCancelled || len(got.OutputRefs) != 0 || got.Pipeline.Attempts[0].DeletedAt == nil || !custodyHeld(f.e, f.worker.Replica) {
			t.Fatalf("cancel did not fence publication and keep model loaded: %+v", got.Pipeline)
		}
	})
}

type pipelineFixture struct {
	e      *env
	parent string
	worker contract.PipelineWorker
	ready  contract.PipelineReady
}

func newPipelineFixture(t *testing.T, tasks int) *pipelineFixture {
	e := newEnv(t)
	stage := spec("resident")
	stage.Outputs = map[string]string{"out": "file"}
	s := contract.Spec{Name: "synthetic pipeline", Project: "p", SubmissionKey: "pipeline", Pipeline: &contract.PipelineSpec{
		Stages: []contract.PipelineStage{{Job: stage, Name: "stage", Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 3}}}}}
	for i := range tasks {
		s.Pipeline.Tasks = append(s.Pipeline.Tasks, contract.PipelineTask{Key: "task-" + strconv.Itoa(i)})
	}
	parent := e.submit(s)
	e.blobs.add(ref(10))
	f := &pipelineFixture{e: e, parent: parent.ID, ready: contract.PipelineReady{Protocol: 1, MaxItems: 3}}
	f.worker = f.start("m1")
	return f
}

func (f *pipelineFixture) checkin(id, session, previous string, reports ...contract.AttemptReport) contract.CheckinReply {
	f.e.t.Helper()
	inv := inventory
	inv.ResidentStages = true
	out, err := f.e.q.Checkin(f.e.ctx, contract.Checkin{Machine: id, Session: session, PreviousSession: previous,
		Inventory: &inv, Attempts: reports, Sample: contract.Sample{At: f.e.clock.Now(), FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}}})
	if err != nil {
		f.e.t.Fatal(err)
	}
	return out
}

func (f *pipelineFixture) start(id string) contract.PipelineWorker {
	f.e.t.Helper()
	f.checkin(id, "initial", "")
	f.e.tick()
	start := find(f.checkin(id, "initial", ""), contract.ActStart)
	if start == nil || start.Launch == nil || start.Launch.Pipeline == nil {
		f.e.t.Fatalf("resident did not get an ordinary launch on %s: %+v", id, start)
	}
	f.checkin(id, "initial", "", running(start.Ref))
	return contract.PipelineWorker{Replica: start.Ref, Machine: id, Session: "initial"}
}

func (f *pipelineFixture) pull(w contract.PipelineWorker) contract.PipelineLeases {
	f.e.t.Helper()
	out, err := f.e.q.PullPipeline(f.e.ctx, contract.PipelinePull{PipelineWorker: w, Ready: f.ready})
	if err != nil {
		f.e.t.Fatal(err)
	}
	return out
}

func (f *pipelineFixture) result(w contract.PipelineWorker, r contract.AttemptRef, cause string) contract.PipelineSettlement {
	out := contract.PipelineSettlement{PipelineWorker: w, Ref: r, Error: cause, DeletedAt: f.e.clock.Now()}
	if cause == "" {
		out.Outputs = contract.FileManifest{"out": ref(10)}
	}
	return out
}

func (f *pipelineFixture) finish(w contract.PipelineWorker, r contract.AttemptRef, cause string) {
	f.e.t.Helper()
	if err := f.e.q.SettlePipeline(f.e.ctx, f.result(w, r, cause)); err != nil {
		f.e.t.Fatal(err)
	}
}
