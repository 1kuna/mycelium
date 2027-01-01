package core

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/author"
	"mycelium/v7/contract"
)

func TestKeyedPipelineReplayPreservesStagePriority(t *testing.T) {
	t.Parallel()
	const document = `{
		"name": "pipeline", "project": "p", "submission_key": "old-pipeline",
		"job_priority": "normal",
		"pipeline": {
			"stages": [{"name": "resident", "batch": {"protocol": 1, "max_items": 3},
				"job": {"priority": "urgent", "run": {"command": ["resident"]}}}],
			"tasks": [{"key": "task"}]
		}
	}`
	e := newEnv(t)
	var old contract.Spec
	must(t, json.Unmarshal([]byte(document), &old))
	first := e.submit(old)

	path := filepath.Join(t.TempDir(), "job.yaml")
	must(t, os.WriteFile(path, []byte(document), 0600))
	replay, err := author.Batch(path)
	must(t, err)
	if got := e.submit(replay.Spec); got.ID != first.ID {
		t.Fatalf("replayed job = %s, want %s", got.ID, first.ID)
	}
}

func TestResidentPipelineLeaseCustody(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"timed hold", "host off", "device off", "card remapped", "same slot new UUID", "qualification window"} {
		t.Run(change, func(t *testing.T) {
			e, inv, _ := wholeDeviceFixture(t)
			inv.Devices[0].Fingerprint = "model GPU-first driver 1"
			f := pipelineOn(e, 2, 0, *inv)
			lease := f.pull(f.worker).Tasks[0]
			switch change {
			case "card remapped", "same slot new UUID":
				f.inventory.Devices = slices.Clone(f.inventory.Devices)
				if change == "card remapped" {
					f.inventory.Devices[0].Identity = "second"
				} else {
					f.inventory.Devices[0].Fingerprint = "model GPU-second driver 1"
				}
				f.checkin("m1", "initial", "", running(f.worker.Replica))
			case "timed hold":
				_, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Action: "hold", Hold: &contract.HostHold{Reason: "quiet", Until: e.clock.Now().Add(time.Hour)}})
				must(t, err)
			case "qualification window":
				doc := "version: 1\nextension_device_holds:\n- {machine: m1, identity: original, qualification_only: true, digest: " + strings.Repeat("a", 64) + "}\n"
				_, err := e.q.SetPolicy(e.ctx, []byte(doc), 0)
				must(t, err)
			default:
				off := contract.HostOff{Machine: "m1", Off: true}
				if change == "device off" {
					off.Device = "cuda:0"
				}
				_, err := e.q.SetHostOff(e.ctx, off)
				must(t, err)
			}
			if got := f.pull(f.worker); got.Drain || len(got.Cancel) != 0 || len(got.Tasks) != 1 || got.Tasks[0].Ref != lease.Ref {
				t.Fatalf("lost issued lease: %+v", got)
			}
			f.finish(f.worker, lease.Ref, "")
			if got := f.pull(f.worker); !got.Drain || len(got.Tasks) != 0 {
				t.Fatalf("ineligible resident accepted another task: %+v", got)
			}
			if change == "device off" {
				must(t, e.complete("m1", f.worker.Session, f.worker.Replica, true, contract.OutcomeAccepted, nil))
				next := f.start("m2")
				batch := f.pull(next)
				if len(batch.Tasks) != 1 || batch.Tasks[0].Key == lease.Key || batch.Tasks[0].Ref.Attempt != 1 {
					t.Fatalf("wrong replacement batch: %+v", batch)
				}
				f.finish(next, batch.Tasks[0].Ref, "")
			}
		})
	}
	t.Run("batch fits remaining state volume", func(t *testing.T) {
		const gib = 1 << 30
		f := pipelineFixtureWithInput(t, 3, 6*gib)
		first := f.pull(f.worker).Tasks[0]
		f.finish(f.worker, first.Ref, "")
		f.e.q.mu.Lock()
		sample := &f.e.q.machines[f.worker.Machine].sample
		sample.Disk = []contract.DiskVolume{
			{ID: "cache", CacheRoot: true, RoomBytes: 100 * gib},
			{ID: "state", StateRoot: true, RoomBytes: 13 * gib, Writes: []contract.PendingWrite{{ID: 1, Peak: 3 * gib, Remaining: 3 * gib}}},
		}
		f.e.q.mu.Unlock()
		for range 2 {
			batch := f.pull(f.worker)
			if len(batch.Tasks) != 1 {
				t.Fatalf("expected one 6 GiB lease in 10 GiB of room, got %d", len(batch.Tasks))
			}
			f.finish(f.worker, batch.Tasks[0].Ref, "")
		}
	})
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
		e, inv, _ := wholeDeviceFixture(t)
		inv.Devices[0].Fingerprint = "model GPU-first driver 1"
		f := pipelineOn(e, 2, 0, *inv)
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
		if next := f.pull(f.worker); next.Drain || len(next.Tasks) != 1 || next.Tasks[0].Ref == lease.Ref {
			t.Fatalf("same card lost its resident across rebind: %+v", next)
		}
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
		f := newPipelineFixture(t, 4)
		first := f.pull(f.worker).Tasks[0]
		f.finish(f.worker, first.Ref, "")
		batch := f.pull(f.worker)
		if len(batch.Tasks) != 3 {
			t.Fatalf("warm resident got %d items", len(batch.Tasks))
		}
		f.finish(f.worker, batch.Tasks[0].Ref, "unsupported frame")
		f.finish(f.worker, batch.Tasks[1].Ref, "")
		f.finish(f.worker, batch.Tasks[2].Ref, "unsupported frame")
		bad, good := f.e.job(batch.Tasks[0].Ref.Job), f.e.job(batch.Tasks[1].Ref.Job)
		if bad.State != contract.StateFailed || bad.Reason != "unsupported frame" || good.State != contract.StateSucceeded ||
			bad.Pipeline.Attempts[0].DeletedAt == nil || !custodyHeld(f.e, f.worker.Replica) {
			t.Fatalf("item failure affected sibling or released the card: %s %s", bad.State, good.State)
		}
		parent := f.e.job(f.parent)
		keys := []string{batch.Tasks[0].Key + "/stage", batch.Tasks[2].Key + "/stage"}
		slices.Sort(keys)
		if !strings.Contains(bad.Next, "myce logs "+f.worker.Replica.Job) || parent.State != contract.StateFailed ||
			!strings.Contains(parent.Reason, strings.Join(keys, ", ")+": pipeline_task_failed: unsupported frame") ||
			strings.Count(parent.Reason, "unsupported frame") != 1 || !strings.Contains(parent.Next, "task-stage IDs") {
			t.Fatalf("missing actionable failure from item or parent: %+v %+v", bad.Next, parent)
		}
		must(t, f.e.q.SetReceiver(f.e.ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/hook"}))
		_, err := f.e.q.AttachNotify(f.e.ctx, parent.ID, contract.AttachNotifyRequest{Project: "p", Target: "done"})
		must(t, err)
		f.e.reopen()
		heads, _, err := f.e.q.CompletionHeads(f.e.ctx, f.e.clock.Now())
		must(t, err)
		if len(heads) != 1 || heads[0].Payload.Reason != parent.Reason || !strings.Contains(heads[0].Payload.Reason, "myce logs "+f.worker.Replica.Job) {
			t.Fatalf("reopened completion lost the resident failure: %+v", heads)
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
	inventory contract.Inventory
	e         *env
	parent    string
	worker    contract.PipelineWorker
	ready     contract.PipelineReady
}

func newPipelineFixture(t *testing.T, tasks int) *pipelineFixture {
	return pipelineFixtureWithInput(t, tasks, 0)
}

func pipelineFixtureWithInput(t *testing.T, tasks, size int) *pipelineFixture {
	return pipelineOn(newEnv(t), tasks, size, inventory)
}

func pipelineOn(e *env, tasks, size int, inv contract.Inventory) *pipelineFixture {
	stage := spec("resident")
	stage.Outputs = map[string]string{"out": "file"}
	s := contract.Spec{Name: "synthetic pipeline", Project: "p", SubmissionKey: "pipeline", Pipeline: &contract.PipelineSpec{
		Stages: []contract.PipelineStage{{Job: stage, Name: "stage", Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 3}}}}}
	for i := range tasks {
		task := contract.PipelineTask{Key: "task-" + strconv.Itoa(i)}
		if size != 0 {
			input := ref(size)
			e.blobs.add(input)
			task.Inputs = []contract.PipelineInput{{Stage: "stage", Name: "data", File: input}}
		}
		s.Pipeline.Tasks = append(s.Pipeline.Tasks, task)
	}
	parent := e.submit(s)
	e.blobs.add(ref(10))
	f := &pipelineFixture{e: e, parent: parent.ID, inventory: inv, ready: contract.PipelineReady{Protocol: 1, MaxItems: 3}}
	f.worker = f.start("m1")
	return f
}

func (f *pipelineFixture) checkin(id, session, previous string, reports ...contract.AttemptReport) contract.CheckinReply {
	f.e.t.Helper()
	inv := f.inventory
	inv.ResidentStages = true
	pools := []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}
	for _, device := range inv.Devices {
		pools = append(pools, contract.Pool{Name: device.ID, CapacityBytes: device.MemoryBytes, FreeBytes: device.MemoryBytes})
	}
	out, err := f.e.q.Checkin(f.e.ctx, contract.Checkin{Machine: id, Session: session, PreviousSession: previous,
		Inventory: &inv, Attempts: reports, Sample: contract.Sample{At: f.e.clock.Now(), FreeCPUs: 8, Pools: pools}})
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

// Cancelling one item must not cost its siblings their leases, however long
// the resident takes to reach a safe point. Alone with it, the resident gets
// one control window from when it could turn to that item.
func TestItemCancelKeepsSiblingLeases(t *testing.T) {
	f := newPipelineFixture(t, 3)
	f.finish(f.worker, f.pull(f.worker).Tasks[0].Ref, "")
	batch := f.pull(f.worker).Tasks
	if len(batch) != 2 {
		t.Fatalf("leases: %+v", batch)
	}
	_, err := f.e.q.Cancel(f.e.ctx, batch[0].Ref.Job)
	must(t, err)
	pass := func(seconds int) contract.PipelineLeases {
		for range seconds {
			f.e.clock.Advance(time.Second)
			f.checkin("m1", "initial", "", running(f.worker.Replica))
			f.e.tick()
		}
		return f.pull(f.worker)
	}
	if got := pass(60); got.Drain || len(got.Tasks) != 2 {
		t.Fatalf("a sibling's cancel stopped the resident: %+v", got)
	}
	f.finish(f.worker, batch[1].Ref, "")
	if got := f.e.job(batch[1].Ref.Job); got.State != contract.StateSucceeded || len(got.Pipeline.Attempts) != 1 {
		t.Fatalf("sibling: %s %+v", got.State, got.Pipeline)
	}
	if got := pass(2); got.Drain {
		t.Fatal("stopped before the resident could reach the cancelled item")
	}
	if got := pass(30); !got.Drain {
		t.Fatal("kept a resident that ignores the cancel of its only item")
	}
}

func TestPipelineSubmitReportsIndependentStageErrors(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	stage := spec("resident")
	stage.After = &contract.PieceDependency{Job: "upstream"}
	stage.Isolation = "native"
	s := contract.Spec{Name: "pipeline", Project: "p", SubmissionKey: "invalid-stage",
		Pipeline: &contract.PipelineSpec{
			Stages: []contract.PipelineStage{{Name: "stage", Job: stage, IdleTimeout: "tomorrow"}},
			Tasks:  []contract.PipelineTask{{Key: "task"}},
		}}
	_, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s})
	var refusal *contract.APIError
	if !errors.As(err, &refusal) || refusal.Status != 400 {
		t.Fatalf("submit error: %v", err)
	}
	for _, message := range []string{
		"stage edges and task inputs belong to the pipeline",
		"resident stages require the sandboxed mailbox runtime",
		"protocol 1 takes 1 to 256 items",
		"idle_timeout must be a nonnegative duration",
	} {
		if !strings.Contains(refusal.Message, message) {
			t.Errorf("missing %q from %v", message, refusal)
		}
	}
}

func TestPipelinePreparedResultSurvivesRestart(t *testing.T) {
	f := newPipelineFixture(t, 2)
	e := f.e
	item := f.pull(f.worker).Tasks[0].Ref
	result := f.result(f.worker, item, "")
	output := result.Outputs["out"]
	prepare := result
	prepare.Custody, prepare.DeletedAt = true, time.Time{}
	e.blobs.expire(output)
	if err := e.q.SettlePipeline(e.ctx, prepare); code(err) != contract.CodeFileStoreBusy {
		t.Fatalf("missing upload should request a resend: %v", err)
	}
	if j := e.job(item.Job); j.State != contract.StateRunning || j.Attempt != item.Attempt {
		t.Fatalf("failed preparation changed the item: %+v", j)
	}
	e.blobs.add(output)
	must(t, e.q.SettlePipeline(e.ctx, prepare))
	assertUnpublished := func() {
		t.Helper()
		j := e.job(item.Job)
		if j.State != contract.StateRunning || len(j.OutputRefs) != 0 || j.Pipeline.Attempts[0].DeletedAt != nil {
			t.Fatalf("preparation published or released the item: %+v", j)
		}
	}
	assertUnpublished()

	e.cfg.FileRetention = time.Nanosecond
	e.reopen()
	report := running(f.worker.Replica)
	report.LiveTree = true
	f.checkin(f.worker.Machine, "restarted", f.worker.Session, report)
	if err := e.q.SettlePipeline(e.ctx, prepare); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("old session prepared the item: %v", err)
	}
	prepare.Session = "restarted"
	result.Session, result.Custody = prepare.Session, true
	wrong := result
	wrong.Outputs = contract.FileManifest{"out": ref(11)}
	if err := e.q.SettlePipeline(e.ctx, wrong); err == nil {
		t.Fatal("accepted deletion receipt for a different result")
	}
	assertUnpublished()

	unheld := ref(12)
	must(t, e.q.FileStored(e.ctx, unheld))
	e.clock.Advance(time.Second)
	condemned, err := e.q.CondemnFiles(e.ctx, e.clock.Now())
	must(t, err)
	if slices.Contains(condemned, output) || !slices.Contains(condemned, unheld) {
		t.Fatalf("retention did not distinguish the held and unheld files: %v", condemned)
	}
	must(t, e.q.FinishFileSweep(e.ctx, nil))
	must(t, e.q.SettlePipeline(e.ctx, prepare))
	must(t, e.q.SettlePipeline(e.ctx, result))
	must(t, e.q.SettlePipeline(e.ctx, result))
	if j := e.job(item.Job); j.State != contract.StateSucceeded || j.Attempt != item.Attempt ||
		j.OutputRefs["out"] != output || j.Pipeline.Attempts[0].DeletedAt == nil {
		t.Fatalf("prepared result did not settle exactly once: %+v", j)
	}
}

func TestPipelineReceiptAfterRestoringQueueBeforePreparation(t *testing.T) {
	f := newPipelineFixture(t, 1)
	item := f.pull(f.worker).Tasks[0].Ref
	// A worker that already removed its copy may send the old custody
	// flag after the queue is restored to before preparation.
	receipt := f.result(f.worker, item, "")
	receipt.Custody = true
	must(t, f.e.q.SettlePipeline(f.e.ctx, receipt))
	if got := f.e.job(item.Job); got.State != contract.StateSucceeded || got.Pipeline.Attempts[0].DeletedAt == nil {
		t.Fatalf("restored queue did not accept the stored output: %+v", got)
	}
}
