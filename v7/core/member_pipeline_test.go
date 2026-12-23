package core

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/launch"
	"mycelium/v7/internal/paged"
)

func TestReturnedMemberPipeline(t *testing.T) {
	t.Parallel()
	t.Run("successful handoff", func(t *testing.T) {
		testReturnedMemberPipeline(t, false)
	})
	t.Run("failure and cancellation", func(t *testing.T) {
		testReturnedMemberPipeline(t, true)
	})
}

func TestReturnedMemberPipelineMeasuredStaging(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	open, generation := returnedMemberFixture(t, e.cfg)
	m, _ := open()
	ctx := t.Context()
	stage := isolatedStagingSpec(t)
	variants, err := environment.Variants(stage, nil)
	must(t, err)
	key := variants[0].Environment.ImageKey
	root, err := contract.PublishStaging(map[string]uint64{key: 3 << 30}, func(raw []byte) (contract.WorkerVersion, error) {
		return m.PublishEvidence(ctx, raw)
	})
	must(t, err)
	report := workerRound(1)
	report.Inventory.ResidentStages = true
	report.Inventory.WheelImages, report.Inventory.IsolatedEnvironmentBuilds = true, "ready"
	report.Sample.DiskAt = t0
	report.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true,
		TotalBytes: 48 << 30, FreeBytes: 48 << 30, RoomBytes: 8 << 30, LentBytes: 8 << 30}}
	report.SetupPermits = 1
	report.TerminalGeneration, report.ControlBytes = generation.Generation, contract.ControlBytes
	bulk := report.DetachEvidence()
	bulk.StagingRoot = &root
	raw, err := json.Marshal(bulk)
	must(t, err)
	version, err := m.PublishEvidence(ctx, raw)
	must(t, err)
	report.Evidence = &version
	_, err = m.Checkin(ctx, report)
	must(t, err)
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())

	// Both request validation and commit must price the measured 6 GiB
	// build instead of rejecting the 10 GiB cold estimate.
	pipeline := contract.Spec{Name: "measured", Project: "p", SubmissionKey: "measured",
		Pipeline: &contract.PipelineSpec{
			Stages: []contract.PipelineStage{{Name: "stage", Job: stage, Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}}},
			Tasks:  []contract.PipelineTask{{Key: "item"}},
		}}
	_, err = m.Submit(ctx, contract.SubmitRequest{Spec: pipeline})
	must(t, err)
}

func previewSpec(t *testing.T, view contract.View, s contract.Spec) environment.ResolveReport {
	t.Helper()
	b, err := json.Marshal(map[string]any{"spec": s})
	must(t, err)
	out, err := environment.Resolve(t.Context(), b, view)
	must(t, err)
	return out.(environment.ResolveReport)
}

func TestReturnedMemberPipelineProductionRank(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	open, generation := returnedMemberFixture(t, e.cfg)
	m, _ := open()
	ctx := t.Context()
	report := workerRound(1)
	report.Inventory.ResidentStages = true
	report.SetupPermits = 1
	report.TerminalGeneration, report.ControlBytes = generation.Generation, contract.ControlBytes
	_, err := m.Checkin(ctx, report)
	must(t, err)
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())

	stage := spec("resident")
	stage.Needs.CPUCores, stage.Needs.MemoryGB = 8, 1
	pipeline := contract.Spec{Name: "urgent-pipeline", Project: "p", JobPriority: "urgent", SubmissionKey: "rank",
		Pipeline: &contract.PipelineSpec{
			Stages: []contract.PipelineStage{{Name: "stage", Job: stage, Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}}},
			Tasks:  []contract.PipelineTask{{Key: "item"}},
		}}
	before, err := m.View(ctx)
	must(t, err)
	if r := previewSpec(t, before, pipeline); len(r.Resolved) != 1 || len(r.Findings) != 0 {
		t.Fatalf("resident on single-writer queue: %+v", r)
	}
	parent, err := m.Submit(ctx, contract.SubmitRequest{Spec: pipeline})
	must(t, err)
	production := stage
	production.Name, production.Class = "production", "production"
	head, err := m.Submit(ctx, contract.SubmitRequest{Spec: production})
	must(t, err)
	e.clock.Advance(time.Second)
	must(t, m.Tick(ctx))
	report.Round++
	report.Sample.At, report.Sample.Sequence = e.clock.Now(), report.Round
	report.Inventory = nil
	reply, err := m.Checkin(ctx, report)
	must(t, err)
	if len(reply.Offers) != 1 || reply.Offers[0].Ref.Job != head.ID {
		t.Fatalf("production did not get the only offer: %+v", reply.Offers)
	}
	view, err := m.View(ctx)
	must(t, err)
	if len(view.Plan.Ranked) != 2 || view.Plan.Ranked[0] != head.ID {
		t.Fatalf("expected production followed by a resident: %+v", view.Plan.Ranked)
	}
	resident, err := m.Job(ctx, view.Plan.Ranked[1])
	must(t, err)
	if resident.Pipeline == nil || resident.Pipeline.Pipeline != parent.ID || resident.Spec.JobPriority != "urgent" {
		t.Fatalf("ranked job did not inherit pipeline priority: %+v", resident)
	}
}

func testReturnedMemberPipeline(t *testing.T, failures bool) {
	e := newEnv(t)
	open, generation := returnedMemberFixture(t, e.cfg)
	m, closeMember := open()
	ctx := t.Context()
	connect := func() *client.Client {
		t.Helper()
		server := httptest.NewServer(api.Handler(m, e.blobs, api.Options{Token: "fixture", Pipeline: m}))
		t.Cleanup(server.Close)
		c, err := client.New(client.Config{Queue: server.URL, Token: "fixture", HTTP: server.Client()})
		must(t, err)
		return c
	}
	apiClient := connect()
	report := workerRound(1)
	report.Inventory.ResidentStages = true
	report.SetupPermits = 1
	report.TerminalGeneration, report.ControlBytes = generation.Generation, contract.ControlBytes
	checkin := func() contract.CheckinReply {
		t.Helper()
		report.Sample.At, report.Sample.Sequence = e.clock.Now(), report.Round
		reply, err := m.Checkin(ctx, report)
		must(t, err)
		report.Inventory = nil
		report.Round++
		return reply
	}
	checkin()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	stage := spec("resident")
	stage.Needs.CPUCores, stage.Needs.MemoryGB = 1, 1
	stage.Outputs = map[string]string{"out": "file"}
	stage.Files = contract.FileManifest{"setup": ref(20)}
	e.blobs.add(ref(20))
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
	parent, err := m.Submit(ctx, req)
	must(t, err)
	if len(parent.PipelineTasks) != 3 {
		t.Fatalf("wrong pipeline routes: %+v", parent)
	}
	start := func(reportStart bool) contract.PipelineWorker {
		t.Helper()
		e.clock.Advance(time.Second)
		must(t, m.Tick(ctx))
		offers := checkin().Offers
		if len(offers) != 1 {
			view, _ := m.View(ctx)
			t.Fatalf("got %d offers, want one: %+v", len(offers), view.Plan)
		}
		resident, err := m.Job(ctx, offers[0].Ref.Job)
		must(t, err)
		if resident.Spec.Project != project {
			t.Fatalf("resident lost its project label: %q", resident.Spec.Project)
		}
		var data bytes.Buffer
		must(t, m.FetchLaunch(ctx, contract.LaunchRequest{Machine: report.Machine, Session: report.Session, Ledger: report.Ledger, Version: offers[0]}, &data))
		size := binary.BigEndian.Uint32(data.Next(4))
		var header launch.Header
		must(t, json.Unmarshal(data.Next(int(size)), &header))
		if header.Launch.Pipeline == nil || header.Launch.Pipeline.MaxItems != 3 || header.Launch.Ref != offers[0].Ref || header.Files[launch.Shared].Bytes == 0 {
			t.Fatalf("resident launch lost its mailbox settings: %+v", header.Launch.Pipeline)
		}
		report.Staged = offers
		a := find(checkin(), contract.ActStart)
		report.Staged = nil
		if a == nil || a.Permit == nil {
			t.Fatalf("missing resident permit: %+v", a)
		}
		live := running(a.Ref)
		live.StartedAt = tptr(e.clock.Now())
		report.Attempts = append(report.Attempts, live)
		if reportStart {
			checkin()
		}
		return contract.PipelineWorker{Replica: a.Ref, Machine: report.Machine, Session: report.Session}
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
	closeMember()
	m, closeMember = open()
	apiClient = connect()
	defer closeMember()
	checkin()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	if !failures {
		_, err := m.SetPolicy(ctx, []byte("version: 1\nprojects: {p: {classes: {experiment: {allowed_machines: [elsewhere]}}}}\n"), 0)
		must(t, err)
	}
	if replay := pull(first, 1)[0]; replay.Ref != inFlight.Ref {
		t.Fatalf("restart lost lease: %+v", replay)
	}
	retry, err := m.Submit(ctx, req)
	must(t, err)
	if retry.ID != parent.ID {
		t.Fatalf("submission replay returned %s, want %s", retry.ID, parent.ID)
	}
	changed := req
	changed.Spec.Name = "different"
	if _, err := m.Submit(ctx, changed); err == nil {
		t.Fatal("accepted different submission under the same key")
	}
	r := contract.PipelineSettlement{PipelineWorker: first, Ref: inFlight.Ref,
		Outputs: contract.FileManifest{"out": ref(10)}, DeletedAt: e.clock.Now()}
	if err := m.SettlePipeline(ctx, r); err == nil {
		t.Fatal("accepted missing output bytes")
	}
	e.blobs.add(ref(10))
	bad := r
	bad.Session = "stale"
	if err := m.SettlePipeline(ctx, bad); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("settled with stale session: %v", err)
	}
	must(t, m.SettlePipeline(ctx, r))
	must(t, m.SettlePipeline(ctx, r))
	next, err := m.Job(ctx, parent.PipelineTasks[inFlight.Key]["second"])
	must(t, err)
	if next.Dependency == nil || next.Dependency.State != "ready" || next.Dependency.ReadyAt == nil || !next.Dependency.ReadyAt.Equal(e.clock.Now()) {
		t.Fatalf("handoff did not become ready: %+v", next)
	}
	if !failures {
		reply, err := apiClient.PullPipeline(ctx, contract.PipelinePull{PipelineWorker: first, Ready: contract.PipelineReady{Protocol: 1, MaxItems: 3}})
		must(t, err)
		if !reply.Drain || len(reply.Tasks) != 0 || len(reply.Cancel) != 0 {
			t.Fatalf("excluded resident pulled new items: %+v", reply)
		}
		_, err = m.SetPolicy(ctx, []byte(DefaultPolicy), 1)
		must(t, err)
		_, err = m.SetHostOff(ctx, contract.HostOff{Machine: first.Machine, Off: true})
		must(t, err)
		reply, err = apiClient.PullPipeline(ctx, contract.PipelinePull{PipelineWorker: first, Ready: contract.PipelineReady{Protocol: 1, MaxItems: 3}})
		must(t, err)
		if !reply.Drain || len(reply.Tasks) != 0 {
			t.Fatalf("resident pulled new items during maintenance: %+v", reply)
		}
		_, err = m.SetHostOff(ctx, contract.HostOff{Machine: first.Machine})
		must(t, err)
	}
	upstream := pull(first, 2)
	second := start(true)
	downstream := pull(second, 1)[0]
	if downstream.TaskID != inFlight.TaskID || downstream.Inputs["source"] != ref(10) {
		t.Fatalf("wrong downstream lease: %+v", downstream)
	}
	result := r
	result.PipelineWorker, result.Ref = second, downstream.Ref
	if failures {
		result.Error, result.Outputs = "synthetic failure", nil
	}
	must(t, apiClient.SettlePipeline(ctx, result))
	for _, lease := range upstream {
		r.Ref = lease.Ref
		must(t, m.SettlePipeline(ctx, r))
	}
	leases := pull(second, 2)
	if !failures {
		for _, lease := range leases {
			r.PipelineWorker, r.Ref = second, lease.Ref
			must(t, apiClient.SettlePipeline(ctx, r))
		}
		final, err := m.Job(ctx, parent.ID)
		must(t, err)
		if final.State != contract.StateSucceeded || len(final.OutputRefs) != 6 {
			t.Fatalf("pipeline did not publish all six stage results: %+v", final)
		}
		return
	}
	r.PipelineWorker, r.Ref, r.Abandoned = second, leases[0].Ref, true
	must(t, apiClient.SettlePipeline(ctx, r))
	r.Ref, r.Abandoned = leases[1].Ref, false
	must(t, apiClient.SettlePipeline(ctx, r))
	reissued := pull(second, 1)[0]
	if reissued.Ref.Job != leases[0].Ref.Job || reissued.Ref.Attempt != leases[0].Ref.Attempt+1 {
		t.Fatalf("abandoned lease did not return as the same task with a newer attempt: %+v", reissued)
	}
	cancel, err := m.Cancel(ctx, reissued.Ref.Job)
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
	r.Ref = reissued.Ref
	must(t, apiClient.SettlePipeline(ctx, r))
	cancelled, err := m.Job(ctx, r.Ref.Job)
	must(t, err)
	if cancelled.State != contract.StateCancelled || !cancelled.ReleaseConfirmed || len(cancelled.OutputRefs) != 0 ||
		cancelled.Pipeline.Attempts[r.Ref.Attempt-1].DeletedAt == nil {
		t.Fatalf("cancelled task did not retain its deletion proof: %+v", cancelled)
	}
	final, err := m.Job(ctx, parent.ID)
	must(t, err)
	if final.State != contract.StateFailed ||
		!strings.Contains(final.Reason, downstream.Key+"/second: pipeline_task_failed: synthetic failure (myce logs "+second.Replica.Job+")") ||
		!strings.Contains(final.Reason, reissued.Key+"/second: cancelled") {
		t.Fatalf("pipeline did not report the failed task: %+v", final)
	}
	must(t, m.SetReceiver(ctx, project, "done", contract.Receiver{URL: "https://example.invalid/hook"}))
	_, err = m.AttachNotify(ctx, parent.ID, contract.AttachNotifyRequest{Project: project, Target: "done"})
	must(t, err)
	heads, _, err := m.CompletionHeads(ctx, e.clock.Now())
	must(t, err)
	if len(heads) != 1 || heads[0].Payload.Reason != final.Reason || heads[0].Payload.Next != final.Next {
		t.Fatalf("completion disagrees with failed parent: %+v", heads)
	}

	for _, worker := range []contract.PipelineWorker{first, second} {
		must(t, m.Complete(ctx, contract.AttemptResult{Ref: worker.Replica, Machine: worker.Machine,
			Session: worker.Session, Success: true, Released: true}))
	}
	report.Attempts = nil
	checkin()
	req.Spec.SubmissionKey = "resident-failure"
	failed, err := m.Submit(ctx, req)
	must(t, err)
	// The first resident has exited but is still sending its item receipt.
	// A replacement can fail the stage before that receipt arrives.
	draining := start(false)
	late := pull(draining, 1)[0]
	report.Attempts[0].Phase = contract.PhaseExited
	report.Attempts[0].Stopping = true
	report.Attempts[0].StopKind = contract.StopPipeline
	report.Attempts[0].Cause = &contract.Cause{Operation: "staging", Class: "host", Code: contract.CauseDiskHeadroom}
	report.Attempts[0].RefusedDisk = &contract.DiskRetry{At: e.clock.Now(), Room: map[string]uint64{"root": 0}}
	checkin()
	e.clock.Advance(time.Second)
	must(t, m.Tick(ctx))
	if offers := checkin().Offers; len(offers) != 0 {
		t.Fatalf("replacement bypassed the draining resident's disk refusal: %+v", offers)
	}
	e.clock.Advance(memberPlanEvery)
	report.Sample.DiskAt = e.clock.Now()
	report.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 128 << 30, FreeBytes: 72 << 30, LentBytes: 50 << 30, RoomBytes: 12 << 30}}
	checkin()
	worker := start(true)
	leased := pull(worker, 1)[0]
	exitCode := 17
	crashed := contract.AttemptResult{Ref: worker.Replica, Machine: worker.Machine, Session: worker.Session,
		Outcome: contract.OutcomeJobFault, Released: true, ExitCode: &exitCode}
	must(t, m.Complete(ctx, crashed))
	final, err = m.Job(ctx, failed.ID)
	must(t, err)
	if final.State != contract.StateFailed || !strings.Contains(final.Reason, "exited with code 17") {
		t.Fatalf("resident command failure did not reach the parent: %+v", final)
	}
	receipt := contract.PipelineSettlement{PipelineWorker: draining, Ref: late.Ref, DeletedAt: e.clock.Now(), Abandoned: true}
	must(t, m.SettlePipeline(ctx, receipt))
	must(t, m.SettlePipeline(ctx, receipt))
	terminal, err := m.Job(ctx, late.Ref.Job)
	must(t, err)
	if terminal.State != contract.StateFailed || terminal.Pipeline.Attempts[0].DeletedAt == nil {
		t.Fatalf("late deletion changed the terminal result or lost its receipt: %+v", terminal)
	}
	must(t, m.Complete(ctx, contract.AttemptResult{Ref: draining.Replica, Machine: draining.Machine, Session: draining.Session, Released: true, Success: true}))
	report.Attempts = []contract.AttemptReport{{Ref: worker.Replica, Phase: contract.PhaseReleased, PrivateData: true,
		Deletion: &contract.DeletionReceipt{Machine: worker.Machine, At: e.clock.Now(), Verified: true,
			Removed: []string{"attempt_tree", "custody_payload"}}}}
	ack := checkin()
	if len(ack.DeletionAcks) != 1 || ack.DeletionAcks[0] != worker.Replica {
		t.Fatalf("missing whole-tree deletion acknowledgment: %+v", ack)
	}
	item, err := m.Job(ctx, leased.Ref.Job)
	must(t, err)
	if item.Pipeline.Attempts[0].DeletedAt == nil || !item.ReleaseConfirmed {
		t.Fatalf("whole-tree deletion did not settle the fenced item: %+v", item)
	}
	var recipe paged.Key
	must(t, m.read(ctx, func(v *paged.View) error {
		row, err := loadControl(v, item.ID)
		if err == nil {
			recipe = paged.Key{Space: paged.JobSpec, Owner: row.SpecRef}
		}
		return err
	}))
	e.clock.Advance(RecordRetention + time.Hour)
	must(t, m.ExpireFiles(ctx, e.clock.Now()))
	must(t, m.PruneRecords(ctx))
	if _, err := m.Job(ctx, failed.ID); code(err) != contract.CodeJobUnknown {
		t.Fatalf("settled pipeline family did not expire: %v", err)
	}
	must(t, m.read(ctx, func(v *paged.View) error {
		r, err := v.Seek(recipe)
		if err == nil && r.Key == recipe {
			t.Fatalf("expired task recipe remains: %+v", r)
		}
		if err == io.EOF {
			return nil
		}
		return err
	}))
}
