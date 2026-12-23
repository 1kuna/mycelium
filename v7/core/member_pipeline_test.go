package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
)

func TestPipeline(t *testing.T) {
	t.Parallel()
	for _, failures := range []bool{false, true} {
		t.Run(fmt.Sprintf("failures=%t", failures), func(t *testing.T) {
			eachEngine(t, func(t *testing.T, r *rig) { testPipeline(t, r, failures) })
		})
	}
}

func previewSpec(t *testing.T, view contract.View, s contract.Spec) environment.ResolveReport {
	t.Helper()
	b, err := json.Marshal(map[string]any{"spec": s})
	must(t, err)
	out, err := environment.Resolve(t.Context(), b, view)
	must(t, err)
	return out.(environment.ResolveReport)
}

func TestPipelineProductionRank(t *testing.T) {
	t.Parallel()
	eachEngine(t, func(t *testing.T, r *rig) {
		ctx := t.Context()
		w := r.station("worker")
		w.Inventory.ResidentStages = true
		w.SetupPermits = 1
		w.report(t)
		stage := spec("resident")
		stage.Needs.CPUCores, stage.Needs.MemoryGB = 8, 1
		pipeline := contract.Spec{Name: "urgent-pipeline", Project: "p", JobPriority: "urgent", SubmissionKey: "rank",
			Pipeline: &contract.PipelineSpec{
				Stages: []contract.PipelineStage{{Name: "stage", Job: stage, Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}}},
				Tasks:  []contract.PipelineTask{{Key: "item"}},
			}}
		before, err := r.View(ctx)
		must(t, err)
		if got := previewSpec(t, before, pipeline); len(got.Resolved) != 1 || len(got.Findings) != 0 {
			t.Fatalf("resident on single-writer queue: %+v", got)
		}
		parent := r.queue(t, pipeline)
		production := stage
		production.Name, production.Class = "production", "production"
		head := r.queue(t, production)
		r.plan(t)
		view, err := r.View(ctx)
		must(t, err)
		if len(view.Plan.Ranked) != 2 || view.Plan.Ranked[0] != head.ID {
			t.Fatalf("expected production followed by a resident: %+v", view.Plan.Ranked)
		}
		resident := r.read(t, view.Plan.Ranked[1])
		if resident.Pipeline == nil || resident.Pipeline.Pipeline != parent.ID || resident.Spec.JobPriority != "urgent" {
			t.Fatalf("ranked job did not inherit pipeline priority: %+v", resident)
		}
		if got := w.start(t); got.Job != head.ID {
			t.Fatalf("production did not get the only start: %v", got)
		}
	})
}

func testPipeline(t *testing.T, r *rig, failures bool) {
	ctx := t.Context()
	connect := func() *client.Client {
		t.Helper()
		server := httptest.NewServer(api.Handler(r.Queue, r.blobs, api.Options{Token: "fixture", Pipeline: r.Queue.(contract.PipelineControl)}))
		t.Cleanup(server.Close)
		c, err := client.New(client.Config{Queue: server.URL, Token: "fixture", HTTP: server.Client()})
		must(t, err)
		return c
	}
	apiClient := connect()
	w := r.station("worker")
	w.Inventory.ResidentStages = true
	w.SetupPermits = 1
	var live []contract.AttemptReport
	w.report(t)
	stage := spec("resident")
	stage.Needs.CPUCores, stage.Needs.MemoryGB = 1, 1
	stage.Outputs = map[string]string{"out": "file"}
	stage.Files = contract.FileManifest{"setup": ref(20)}
	r.blobs.add(ref(20))
	batch := contract.PipelineBatch{Protocol: 1, MaxItems: 3}
	project := "p"
	if failures {
		project = strings.Repeat("project", 150)
	}
	req := contract.SubmitRequest{Spec: contract.Spec{Name: "pipeline", Project: project, SubmissionKey: "returned-pipeline",
		Pipeline: &contract.PipelineSpec{Stages: []contract.PipelineStage{
			{Name: "first", Job: stage, Batch: batch},
			{Name: "second", Job: stage, Batch: batch, From: map[string]string{"source": "out"}},
		}}}}
	for i := range 3 {
		req.Spec.Pipeline.Tasks = append(req.Spec.Pipeline.Tasks, contract.PipelineTask{Key: "task-" + strconv.Itoa(i)})
	}
	parent, err := r.Submit(ctx, req)
	must(t, err)
	if len(parent.PipelineTasks) != 3 {
		t.Fatalf("wrong pipeline routes: %+v", parent)
	}
	start := func(reportStart bool) contract.PipelineWorker {
		t.Helper()
		r.plan(t)
		w.SetupPermits = 1
		reply := w.exchange(t, live...)
		d := find(reply, contract.ActStart)
		if d == nil {
			view, _ := r.View(ctx)
			t.Fatalf("no resident start: %+v", view.Plan)
		}
		resident := r.read(t, d.Ref.Job)
		if resident.Spec.Project != project {
			t.Fatalf("resident lost its project label: %q", resident.Spec.Project)
		}
		if l := w.launch(t, d); l.Pipeline == nil || l.Pipeline.MaxItems != 3 || l.Ref != d.Ref {
			t.Fatalf("resident launch lost its mailbox settings: %+v", l.Pipeline)
		}
		started := running(d.Ref)
		started.StartedAt = tptr(r.clock.Now())
		live = append(live, started)
		if reportStart {
			w.report(t, live...)
		}
		return contract.PipelineWorker{Replica: d.Ref, Machine: w.Machine, Session: w.Session}
	}
	first := start(true)
	pull := func(w contract.PipelineWorker, n int) []contract.PipelineLease {
		t.Helper()
		res, err := apiClient.PullPipeline(ctx, contract.PipelinePull{PipelineWorker: w, Ready: contract.PipelineReady{Protocol: 1, MaxItems: 3}})
		must(t, err)
		if len(res.Tasks) != n {
			t.Fatalf("got %+v, expected %d leases", res, n)
		}
		return res.Tasks
	}
	inFlight := pull(first, 1)[0]
	r.restart(t)
	apiClient = connect()
	w.report(t, live...)
	if !failures {
		_, err := r.SetPolicy(ctx, []byte("version: 1\nprojects: {p: {classes: {experiment: {allowed_machines: [elsewhere]}}}}\n"), 0)
		must(t, err)
	}
	if replay := pull(first, 1)[0]; replay.Ref != inFlight.Ref {
		t.Fatalf("restart lost lease: %+v", replay)
	}
	retry, err := r.Submit(ctx, req)
	must(t, err)
	if retry.ID != parent.ID {
		t.Fatalf("submission replay returned %s, want %s", retry.ID, parent.ID)
	}
	changed := req
	changed.Spec.Name = "different"
	if _, err := r.Submit(ctx, changed); err == nil {
		t.Fatal("accepted different submission under the same key")
	}
	done := contract.PipelineSettlement{PipelineWorker: first, Ref: inFlight.Ref,
		Outputs: contract.FileManifest{"out": ref(10)}, DeletedAt: r.clock.Now()}
	if err := r.Queue.(contract.PipelineControl).SettlePipeline(ctx, done); err == nil {
		t.Fatal("accepted missing output bytes")
	}
	r.blobs.add(ref(10))
	bad := done
	bad.Session = "stale"
	if err := r.Queue.(contract.PipelineControl).SettlePipeline(ctx, bad); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("settled with stale session: %v", err)
	}
	must(t, r.Queue.(contract.PipelineControl).SettlePipeline(ctx, done))
	must(t, r.Queue.(contract.PipelineControl).SettlePipeline(ctx, done))
	next, err := r.Job(ctx, parent.PipelineTasks[inFlight.Key]["second"])
	must(t, err)
	if next.Dependency == nil || next.Dependency.State != "ready" || next.Dependency.ReadyAt == nil || !next.Dependency.ReadyAt.Equal(r.clock.Now()) {
		t.Fatalf("handoff did not become ready: %+v", next)
	}
	if !failures {
		reply, err := apiClient.PullPipeline(ctx, contract.PipelinePull{PipelineWorker: first, Ready: contract.PipelineReady{Protocol: 1, MaxItems: 3}})
		must(t, err)
		if !reply.Drain || len(reply.Tasks) != 0 || len(reply.Cancel) != 0 {
			t.Fatalf("excluded resident pulled new items: %+v", reply)
		}
		_, err = r.SetPolicy(ctx, []byte(DefaultPolicy), 1)
		must(t, err)
		_, err = r.SetHostOff(ctx, contract.HostOff{Machine: first.Machine, Off: true})
		must(t, err)
		reply, err = apiClient.PullPipeline(ctx, contract.PipelinePull{PipelineWorker: first, Ready: contract.PipelineReady{Protocol: 1, MaxItems: 3}})
		must(t, err)
		if !reply.Drain || len(reply.Tasks) != 0 {
			t.Fatalf("resident pulled new items during maintenance: %+v", reply)
		}
		_, err = r.SetHostOff(ctx, contract.HostOff{Machine: first.Machine})
		must(t, err)
	}
	upstream := pull(first, 2)
	second := start(true)
	downstream := pull(second, 1)[0]
	if downstream.TaskID != inFlight.TaskID || downstream.Inputs["source"] != ref(10) {
		t.Fatalf("wrong downstream lease: %+v", downstream)
	}
	result := done
	result.PipelineWorker, result.Ref = second, downstream.Ref
	if failures {
		result.Error, result.Outputs = "synthetic failure", nil
	}
	must(t, apiClient.SettlePipeline(ctx, result))
	for _, lease := range upstream {
		done.Ref = lease.Ref
		must(t, r.Queue.(contract.PipelineControl).SettlePipeline(ctx, done))
	}
	leases := pull(second, 2)
	if !failures {
		for _, lease := range leases {
			done.PipelineWorker, done.Ref = second, lease.Ref
			must(t, apiClient.SettlePipeline(ctx, done))
		}
		final, err := r.Job(ctx, parent.ID)
		must(t, err)
		if final.State != contract.StateSucceeded || len(final.OutputRefs) != 6 {
			t.Fatalf("pipeline did not publish all six stage results: %+v", final)
		}
		return
	}
	done.PipelineWorker, done.Ref, done.Abandoned = second, leases[0].Ref, true
	must(t, apiClient.SettlePipeline(ctx, done))
	done.Ref, done.Abandoned = leases[1].Ref, false
	must(t, apiClient.SettlePipeline(ctx, done))
	reissued := pull(second, 1)[0]
	if reissued.Ref.Job != leases[0].Ref.Job || reissued.Ref.Attempt != leases[0].Ref.Attempt+1 {
		t.Fatalf("abandoned lease did not return as the same task with a newer attempt: %+v", reissued)
	}
	cancel, err := r.Cancel(ctx, reissued.Ref.Job)
	must(t, err)
	if cancel.Release == nil || *cancel.Release != "pending" {
		t.Fatalf("logical cancellation lost its held lease: %+v", cancel)
	}
	observed, err := apiClient.PullPipeline(ctx, contract.PipelinePull{PipelineWorker: second,
		Ready: contract.PipelineReady{Protocol: 1, MaxItems: 3}, Observe: true})
	must(t, err)
	if len(observed.Cancel) != 1 || observed.Cancel[0] != reissued.Ref {
		t.Fatalf("resident did not receive cancellation for the exact task: %+v", observed)
	}
	done.Ref = reissued.Ref
	must(t, apiClient.SettlePipeline(ctx, done))
	cancelled, err := r.Job(ctx, done.Ref.Job)
	must(t, err)
	if cancelled.State != contract.StateCancelled || !cancelled.ReleaseConfirmed || len(cancelled.OutputRefs) != 0 ||
		cancelled.Pipeline.Attempts[done.Ref.Attempt-1].DeletedAt == nil {
		t.Fatalf("cancelled task did not retain its deletion proof: %+v", cancelled)
	}
	final, err := r.Job(ctx, parent.ID)
	must(t, err)
	if final.State != contract.StateFailed ||
		!strings.Contains(final.Reason, downstream.Key+"/second: pipeline_task_failed: synthetic failure (myce logs "+second.Replica.Job+")") ||
		!strings.Contains(final.Reason, reissued.Key+"/second: cancelled") {
		t.Fatalf("pipeline did not report the failed task: %+v", final)
	}
	must(t, r.SetReceiver(ctx, project, "done", contract.Receiver{URL: "https://example.invalid/hook"}))
	_, err = r.AttachNotify(ctx, parent.ID, contract.AttachNotifyRequest{Project: project, Target: "done"})
	must(t, err)
	heads, _, err := r.CompletionHeads(ctx, r.clock.Now())
	must(t, err)
	if len(heads) != 1 || heads[0].Payload.Reason != final.Reason || heads[0].Payload.Next != final.Next {
		t.Fatalf("completion disagrees with failed parent: %+v", heads)
	}

	for _, worker := range []contract.PipelineWorker{first, second} {
		must(t, r.Queue.Complete(ctx, contract.AttemptResult{Ref: worker.Replica, Machine: worker.Machine,
			Session: worker.Session, Success: true, Released: true}))
	}
	live = nil
	w.report(t)
	req.Spec.SubmissionKey = "resident-failure"
	failed, err := r.Submit(ctx, req)
	must(t, err)
	// The first resident has exited but is still sending its item receipt.
	// A replacement can fail the stage before that receipt arrives.
	draining := start(false)
	late := pull(draining, 1)[0]
	live[0].Phase = contract.PhaseExited
	live[0].Stopping = true
	live[0].StopKind = contract.StopPipeline
	live[0].Cause = &contract.Cause{Operation: "staging", Class: "host", Code: contract.CauseDiskHeadroom}
	live[0].RefusedDisk = &contract.DiskRetry{At: r.clock.Now(), Room: map[string]uint64{"root": 0}}
	w.report(t, live...)
	r.plan(t)
	w.idle(t, live...) // the draining resident's disk refusal holds its replacement
	r.clock.Advance(memberPlanEvery)
	w.Sample.DiskAt = r.clock.Now()
	w.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 128 << 30, FreeBytes: 72 << 30, LentBytes: 50 << 30, RoomBytes: 12 << 30}}
	w.report(t, live...)
	worker := start(true)
	leased := pull(worker, 1)[0]
	exitCode := 17
	crashed := contract.AttemptResult{Ref: worker.Replica, Machine: worker.Machine, Session: worker.Session,
		Outcome: contract.OutcomeJobFault, Released: true, ExitCode: &exitCode}
	must(t, r.Queue.Complete(ctx, crashed))
	final, err = r.Job(ctx, failed.ID)
	must(t, err)
	if final.State != contract.StateFailed || !strings.Contains(final.Reason, "exited with code 17") {
		t.Fatalf("resident command failure did not reach the parent: %+v", final)
	}
	receipt := contract.PipelineSettlement{PipelineWorker: draining, Ref: late.Ref, DeletedAt: r.clock.Now(), Abandoned: true}
	must(t, r.Queue.(contract.PipelineControl).SettlePipeline(ctx, receipt))
	must(t, r.Queue.(contract.PipelineControl).SettlePipeline(ctx, receipt))
	terminal, err := r.Job(ctx, late.Ref.Job)
	must(t, err)
	if terminal.State != contract.StateFailed || terminal.Pipeline.Attempts[0].DeletedAt == nil {
		t.Fatalf("late deletion changed the terminal result or lost its receipt: %+v", terminal)
	}
	must(t, r.Queue.Complete(ctx, contract.AttemptResult{Ref: draining.Replica, Machine: draining.Machine, Session: draining.Session, Released: true, Success: true}))
	live = []contract.AttemptReport{{Ref: worker.Replica, Phase: contract.PhaseReleased, PrivateData: true,
		Deletion: &contract.DeletionReceipt{Machine: worker.Machine, At: r.clock.Now(), Verified: true,
			Removed: []string{"attempt_tree", "custody_payload"}}}}
	ack := w.report(t, live...)
	if len(ack.DeletionAcks) != 1 || ack.DeletionAcks[0] != worker.Replica {
		t.Fatalf("missing whole-tree deletion acknowledgment: %+v", ack)
	}
	item, err := r.Job(ctx, leased.Ref.Job)
	must(t, err)
	if !item.ReleaseConfirmed {
		t.Fatalf("whole-tree deletion did not settle the fenced item: %+v", item)
	}
	r.clock.Advance(RecordRetention + time.Hour)
	if m, ok := r.Queue.(*Member); ok {
		must(t, m.ExpireFiles(ctx, r.clock.Now()))
	}
	must(t, r.Queue.(interface{ PruneRecords(context.Context) error }).PruneRecords(ctx))
	if _, err := r.Job(ctx, failed.ID); code(err) != contract.CodeJobUnknown {
		t.Fatalf("settled pipeline family did not expire: %v", err)
	}
}
