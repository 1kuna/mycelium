package scenario

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func pipelineSpec(n int, first contract.Spec, second *contract.Spec) contract.Spec {
	first.Outputs = map[string]string{"out": "file"}
	first.WorkerData = contract.WorkerDataEphemeral
	batch := contract.PipelineBatch{Protocol: contract.PipelineProtocol, MaxItems: 4, MaxUnits: 6}
	p := &contract.PipelineSpec{Stages: []contract.PipelineStage{{Name: "first", Job: first, Batch: batch}}}
	if second != nil {
		second.Outputs = first.Outputs
		second.WorkerData = contract.WorkerDataEphemeral
		p.Stages = append(p.Stages, contract.PipelineStage{Name: "next", Job: *second, Batch: batch,
			From: map[string]string{"upstream": "out"}})
	}
	for i := range n {
		p.Tasks = append(p.Tasks, contract.PipelineTask{Key: fmt.Sprintf("task-%02d", i), Units: map[string]int{"first": 2}})
	}
	return contract.Spec{Name: "pipeline", Project: "proj", Class: "test", Pipeline: p, SubmissionKey: "resident-pipeline"}
}

func (m *machine) pullPipeline(a contract.AttemptRef) contract.PipelineLeases {
	m.f.t.Helper()
	r, err := m.c.PullPipeline(m.f.ctx, contract.PipelinePull{Replica: a, Machine: m.id, Session: m.session,
		Ready: contract.PipelineReady{Protocol: contract.PipelineProtocol, MaxItems: 4}})
	if err != nil {
		m.f.t.Fatal(err)
	}
	return r
}

func (m *machine) completePipeline(a contract.AttemptRef, task contract.PipelineLease, output contract.FileRef, success bool) {
	m.f.t.Helper()
	now := m.f.clock.Now()
	r := contract.AttemptResult{Ref: task.Ref, Machine: m.id, Session: m.session, Success: success,
		Released: true, StartedAt: &now}
	if success {
		r.Outputs = contract.FileManifest{"out": output}
	} else {
		r.Outcome = contract.OutcomeJobFault
		r.Cause = &contract.Cause{Class: "job", Code: "invalid_recording", Reason: "repair the input header and resubmit"}
	}
	if err := m.c.Complete(m.f.ctx, r); err != nil {
		m.f.t.Fatal(err)
	}
	if err := m.c.PipelineDeletion(m.f.ctx, contract.PipelineDeletion{
		Ref: task.Ref, Replica: a, Machine: m.id, Session: m.session, At: now,
	}); err != nil {
		m.f.t.Fatal(err)
	}
}

func TestPipelineThirtyTasksOneResident(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.m[f.order[0]]
	output := f.put("first-stage result")
	spec := pipelineSpec(30, gpu("first", 4), nil)
	j := f.submit(spec)
	if replay := f.submit(spec); replay.ID != j.ID || replay.PipelineTasks["task-00"]["first"] != j.PipelineTasks["task-00"]["first"] {
		t.Fatal("replay changed pipeline or task identity")
	}
	f.until("one resident model load", func() bool { return len(m.running()) == 1 })
	a := m.running()[0]
	var completed, largest int
	for completed < 30 {
		b := m.pullPipeline(a)
		if b.Drain || len(b.Tasks) == 0 || completed == 0 && len(b.Tasks) != 1 {
			t.Fatalf("after %d tasks: %+v", completed, b)
		}
		largest = max(largest, len(b.Tasks))
		// A lost pull response returns the identical attempt; it cannot lease
		// another batch to this resident while it holds these tasks.
		if got := m.pullPipeline(a); got.Tasks[0].Ref != b.Tasks[0].Ref || len(got.Tasks) != len(b.Tasks) {
			t.Fatalf("pull replay reassigned a lease: %+v", got)
		}
		for _, task := range b.Tasks {
			m.completePipeline(a, task, output, true)
			completed++
			got := f.job(task.Ref.Job)
			if got.Resident == nil || *got.Resident != a || !got.WorkerDataDeletions[1].Verified || got.OutputRefs["out"] != output {
				t.Fatalf("task proof: %+v", got)
			}
		}
		f.step()
	}
	if got := m.pullPipeline(a); !got.Drain || len(got.Tasks) != 0 {
		t.Fatalf("drained replica got %+v", got)
	}
	if m.starts != 1 || largest != 3 || f.state(j.ID) != contract.StateSucceeded {
		t.Fatalf("starts %d, max batch %d, pipeline %s", m.starts, largest, f.state(j.ID))
	}
	if err := m.exit(a.Job, 0, nil); err != nil {
		t.Fatal(err)
	}
}

func TestPipelineStageOverlap(t *testing.T) {
	f := newFleet(t, twoGPU)
	m := f.m[f.order[0]]
	output := f.put("verified bytes")
	stage := sized(gpu("second", 4), 2)
	stage.ExclusiveDevice = true
	first := sized(gpu("first", 4), 2)
	first.ExclusiveDevice = true
	j := f.submit(pipelineSpec(8, first, &stage))
	f.until("two first-stage replicas", func() bool { return len(m.running()) == 2 })
	a := m.running()[0]
	b := m.pullPipeline(a).Tasks[0]
	if f.reason(j.PipelineTasks[b.Key]["next"]) != contract.ReasonUpstream {
		t.Fatal("downstream task became ready before the result")
	}
	m.completePipeline(a, b, output, true)
	f.until("upstream replica yielding a card", func() bool {
		for _, ref := range m.running() {
			if m.stopped(ref.Job) != nil {
				return true
			}
		}
		return false
	})
	var continuing contract.AttemptRef
	for _, ref := range m.running() {
		if m.stopped(ref.Job) != nil {
			if err := m.exit(ref.Job, 1, nil); err != nil {
				t.Fatal(err)
			}
		} else {
			continuing = ref
		}
	}
	var downstream contract.AttemptRef
	f.until("overlapping stages on two cards", func() bool {
		for _, ref := range m.running() {
			if f.job(ref.Job).PipelineMember.Stage == "next" {
				downstream = ref
			}
		}
		return downstream.Job != "" && m.runs(continuing.Job)
	})
	lease := m.pullPipeline(downstream).Tasks[0]
	if lease.Key != b.Key || lease.TaskID != b.Ref.Job || lease.Ref.Job == lease.TaskID || lease.Inputs["upstream"] != output || f.state(j.ID).Terminal() {
		t.Fatalf("downstream lease: %+v", lease)
	}
	m.completePipeline(downstream, lease, output, true)
}

func TestPipelinePlacesOneReplicaPerCard(t *testing.T) {
	f := newFleet(t, twoGPU)
	m := f.m[f.order[0]]
	f.submit(pipelineSpec(6, sized(gpu("first", 4), 2), nil))
	f.until("two replicas", func() bool { return len(m.running()) == 2 })
	a, b := m.running()[0], m.running()[1]
	da, db := m.attempt(a.Job).launch.Devices, m.attempt(b.Job).launch.Devices
	if len(da) != 1 || len(db) != 1 || da[0] == db[0] {
		t.Fatalf("replica grants: %v and %v", da, db)
	}
	first, second := m.pullPipeline(a).Tasks, m.pullPipeline(b).Tasks
	if len(first) != 1 || len(second) != 1 || first[0].Ref == second[0].Ref {
		t.Fatalf("replica leases: %v and %v", first, second)
	}
}

func TestPipelineCPUStageStartsWhileGPUReplicaRuns(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.m[f.order[0]]
	second := command("second")
	second.Needs.MemoryGB = 1
	j := f.submit(pipelineSpec(8, sized(gpu("first", 4), 2), &second))
	f.until("first-stage resident", func() bool { return len(m.running()) == 1 })
	first := m.running()[0]
	lease := m.pullPipeline(first).Tasks[0]
	m.checkin() // record the command start and its first sample
	if got := m.checkin().Period; got != time.Second {
		t.Fatalf("stable resident check-in takes %s; an eligible next stage can be ready every task", got)
	}
	output := f.put("verified bytes")
	m.completePipeline(first, lease, output, true)
	f.until("CPU and GPU stages sharing a host", func() bool { return len(m.running()) == 2 })
	for _, ref := range m.running() {
		if ref != first {
			next := m.pullPipeline(ref).Tasks[0]
			if next.Key != lease.Key || next.Inputs["upstream"] != output || f.state(j.ID).Terminal() {
				t.Fatalf("unexpected downstream lease: %+v", next)
			}
		}
	}
}

func TestPipelineTaskFailureKeepsResident(t *testing.T) {
	f := newFleet(t, smallGPU, cpuBox)
	m := f.m[f.order[0]]
	second := command("second")
	j := f.submit(pipelineSpec(3, gpu("first", 4), &second))
	f.until("one first-stage replica", func() bool { return len(m.running()) == 1 })
	a := m.running()[0]
	bad := m.pullPipeline(a).Tasks[0]
	m.completePipeline(a, bad, contract.FileRef{}, false)
	if f.job(j.PipelineTasks[bad.Key]["next"]).DiagnosticCode != "upstream_failed" {
		t.Fatal("task's own downstream was not failed")
	}
	if !f.job(bad.Ref.Job).WorkerDataDeletions[1].Verified {
		t.Fatal("missing failed task deletion receipt")
	}
	output := f.put("other task completed")
	batch := m.pullPipeline(a)
	if batch.Drain || len(batch.Tasks) != 2 {
		t.Fatalf("the same resident must continue: %+v", batch)
	}
	for _, task := range batch.Tasks {
		m.completePipeline(a, task, output, true)
	}
	if m.starts != 1 || f.job(j.PipelineTasks[batch.Tasks[0].Key]["next"]).State.Terminal() {
		t.Fatal("task failure affected other tasks")
	}
}

func TestPipelineMoveRequeuesUnfinishedTask(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.m[f.order[0]]
	j := f.submit(pipelineSpec(4, gpu("first", 4), nil))
	f.until("resident", func() bool { return len(m.running()) == 1 })
	a := m.running()[0]
	accepted := m.pullPipeline(a).Tasks[0]
	output := f.put("kept from original attempt")
	m.completePipeline(a, accepted, output, true)
	batch := m.pullPipeline(a).Tasks
	pending := batch[0]
	m.checkin()
	oldSession := m.session
	f.restart()
	m.restartWorker()
	m.checkin()
	if replay := m.pullPipeline(a); !slices.EqualFunc(replay.Tasks, batch, func(a, b contract.PipelineLease) bool { return a.Ref == b.Ref }) {
		t.Fatalf("restart changed an active lease: %+v", replay)
	}
	stale := contract.AttemptResult{Ref: pending.Ref, Machine: m.id, Session: oldSession,
		Success: true, Released: true, Outputs: contract.FileManifest{"out": output}}
	var api *contract.APIError
	if err := f.c.Complete(f.ctx, stale); !errors.As(err, &api) || api.Code != contract.CodeRequestStale {
		t.Fatalf("previous session accepted output: %v", err)
	}
	if _, err := f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: m.id, Off: true, Stop: true, Reason: "scenario move"}); err != nil {
		t.Fatal(err)
	}
	f.until("replica stop", func() bool { return m.stopped(a.Job) != nil })
	if !m.pullPipeline(a).Drain {
		t.Fatal("stopping worker received additional tasks")
	}
	if err := m.exit(a.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	// A replica that exited before its task cleanup could send a receipt
	// still proves that task's deletion when its complete tree is removed.
	ack, err := m.c.Checkin(f.ctx, contract.Checkin{Machine: m.id, Session: m.session, Version: "v7-scenario", Sample: m.sample(),
		PipelineProtocol: contract.PipelineProtocol, Attempts: []contract.AttemptReport{{Ref: a, Phase: contract.PhaseReleased, PrivateData: true,
			Deletion: &contract.DeletionReceipt{Machine: m.id, At: f.clock.Now(), Verified: true, Removed: []string{"attempt_tree", "custody_payload"}}}}})
	if err != nil || len(ack.DeletionAcks) != 1 || !f.job(pending.Ref.Job).WorkerDataDeletions[1].Verified {
		t.Fatalf("deletion proof did not cover the interrupted task: acks %v, error %v", ack.DeletionAcks, err)
	}
	late := contract.AttemptResult{Ref: pending.Ref, Machine: m.id, Session: m.session,
		Success: true, Released: true, Outputs: contract.FileManifest{"out": output}}
	if err := f.c.Complete(f.ctx, late); !errors.As(err, &api) || api.Code != contract.CodeRequestStale {
		t.Fatalf("old lease accepted output: %v", err)
	}
	target := f.join(smallGPU, "second")
	f.until("replacement resident", func() bool { return len(target.running()) == 1 })
	f.clock.Advance(time.Second)
	replacement := target.running()[0]
	for i := 0; i < 4 && !f.state(j.ID).Terminal(); i++ {
		for _, task := range target.pullPipeline(replacement).Tasks {
			target.completePipeline(replacement, task, output, true)
		}
	}
	got, retried := f.job(accepted.Ref.Job), f.job(pending.Ref.Job)
	if f.state(j.ID) != contract.StateSucceeded || got.Attempt != 1 || got.OutputRefs["out"] != output || retried.Attempt != 2 || retried.Losses != 0 {
		t.Fatalf("move altered accepted work or spent an infrastructure retry: %d, %d, %d", got.Attempt, retried.Attempt, retried.Losses)
	}
}

func TestPipelineLeaseLossUsesCustodyDeadline(t *testing.T) {
	for _, tc := range []struct {
		name    string
		grace   time.Duration
		returns bool
	}{
		{"one silent machine", 75 * time.Second, true},
		{"silent majority", 150 * time.Second, true},
		{"recovery window ends", 75 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFleet(t, smallGPU, cpuBox)
			original, peer := f.m[f.order[0]], f.m[f.order[1]]
			f.submit(pipelineSpec(1, gpu("first", 4), nil))
			f.until("original resident", func() bool { return len(original.running()) == 1 })
			resident := original.running()[0]
			lease := original.pullPipeline(resident).Tasks[0]
			original.checkin()
			peer.checkin()

			f.clock.Advance(tc.grace - time.Second)
			if tc.grace == 75*time.Second {
				peer.checkin()
			}
			f.tick()
			if got := f.job(lease.Ref.Job); got.State != contract.StateRunning || got.Losses != 0 {
				t.Fatalf("lease expired before %v: %s, losses %d", tc.grace, got.State, got.Losses)
			}
			f.clock.Advance(time.Second)
			f.tick()
			if got := f.job(lease.Ref.Job); got.State != contract.StateQueued || got.Losses != 0 || got.ReleaseConfirmed {
				t.Fatalf("expiry did not suspend the lease and hold custody: %+v", got)
			}

			result := contract.AttemptResult{Ref: lease.Ref, Machine: original.id, Session: original.session, Released: true,
				Success: true, Outputs: contract.FileManifest{"out": f.put("recovered output")}}
			assertPipelineResultCode(t, f.node.Queue.Complete(f.ctx, result), contract.CodeCustodyPending)
			if !tc.returns {
				f.clock.Advance(75 * time.Second)
				assertPipelineResultCode(t, f.node.Queue.Complete(f.ctx, result), contract.CodeRequestStale)
				if got := f.job(lease.Ref.Job); got.State != contract.StateQueued || got.Losses != 1 || got.ReleaseConfirmed {
					t.Fatalf("recovery timeout did not settle the lease: %+v", got)
				}
				return
			}
			f.restart()
			original.restartWorker()
			reportPipelineCustody(t, original, resident, contract.PhaseRecovering, false)
			result.Session = original.session
			assertPipelineResultCode(t, f.node.Queue.Complete(f.ctx, result), contract.CodeCustodyPending)
			reportPipelineCustody(t, original, resident, contract.PhaseExited, false)
			if err := f.node.Queue.Complete(f.ctx, result); err != nil {
				t.Fatal(err)
			}
			if got := f.job(lease.Ref.Job); got.State != contract.StateSucceeded || got.Attempt != lease.Ref.Attempt || got.Losses != 0 {
				t.Fatalf("exit proof did not recover the same lease: %+v", got)
			}
			if got := f.job(resident.Job); got.ReleaseConfirmed {
				t.Fatal("accepting a task result released the process grant")
			}
		})
	}
}

func TestPipelineReplacementFencesOnlyItsLease(t *testing.T) {
	f := newFleet(t, smallGPU, smallGPU)
	original, peer := f.m[f.order[0]], f.m[f.order[1]]
	spec := pipelineSpec(3, gpu("first", 4), nil)
	spec.Class = "production"
	j := f.submit(spec)
	f.until("two residents", func() bool {
		return len(original.running()) == 1 && len(peer.running()) == 1
	})
	resident, replacement := original.running()[0], peer.running()[0]
	output := f.put("accepted output")
	committed := original.pullPipeline(resident).Tasks[0]
	original.completePipeline(resident, committed, output, true)
	batch := original.pullPipeline(resident).Tasks
	if len(batch) != 2 {
		t.Fatalf("want two sibling leases, got %+v", batch)
	}
	original.checkin()
	original.online = false
	f.clock.Advance(75 * time.Second)
	peer.checkin()
	f.tick()

	// This resident was already running. Only a task lease is offered here.
	newLease := peer.pullPipeline(replacement).Tasks[0] // first pull commits exactly one lease
	idx := slices.IndexFunc(batch, func(task contract.PipelineLease) bool { return task.Ref.Job == newLease.Ref.Job })
	if idx < 0 || newLease.Ref.Attempt != batch[idx].Ref.Attempt+1 {
		t.Fatalf("expected replacement of one of %+v, got %v", batch, newLease.Ref)
	}
	old, sibling := batch[idx], batch[1-idx]
	late := contract.AttemptResult{Ref: old.Ref, Machine: original.id, Session: original.session, Released: true,
		Success: true, Outputs: contract.FileManifest{"out": f.put("late output")}}
	// The peer need not finish, or even receive the pull reply, to fence old.
	assertPipelineResultCode(t, f.node.Queue.Complete(f.ctx, late), contract.CodeRequestStale)
	if got := f.job(old.Ref.Job); got.Losses != 1 || got.InfrastructureRetries != 1 {
		t.Fatalf("replacement did not settle exactly one loss: %+v", got)
	}
	f.restart()
	original.restartWorker()
	reportPipelineCustody(t, original, resident, contract.PhaseRunning, true)

	late.Session = original.session
	assertPipelineResultCode(t, original.c.Complete(f.ctx, late), contract.CodeRequestStale)
	replay := late
	replay.Ref = committed.Ref
	assertPipelineResultCode(t, original.c.Complete(f.ctx, replay), contract.CodeRequestStale)
	original.completePipeline(resident, sibling, output, true)
	peer.completePipeline(replacement, newLease, output, true)
	if got := f.job(sibling.Ref.Job); f.state(j.ID) != contract.StateSucceeded || got.Attempt != sibling.Ref.Attempt || got.Losses != 0 {
		t.Fatalf("replacement interfered with a sibling lease: %+v", got)
	}
}

func TestPipelineTaskDeadlineFencesLeaseAtLoss(t *testing.T) {
	f := newFleet(t, smallGPU, cpuBox)
	original, peer := f.m[f.order[0]], f.m[f.order[1]]
	spec := pipelineSpec(1, gpu("first", 4), nil)
	deadline := f.clock.Now().Add(90 * time.Second)
	spec.Pipeline.Tasks[0].Deadline = &deadline
	f.submit(spec)
	f.until("original resident", func() bool { return len(original.running()) == 1 })
	resident := original.running()[0]
	lease := original.pullPipeline(resident).Tasks[0]

	f.clock.Advance(deadline.Sub(f.clock.Now()) - 75*time.Second)
	original.checkin()
	f.clock.Advance(75 * time.Second)
	peer.checkin()
	f.tick()

	if got := f.job(lease.Ref.Job); got.State != contract.StateFailed || got.DiagnosticCode != "pipeline_task_deadline" {
		t.Fatalf("deadline did not settle the expired task: %s %s", got.State, got.DiagnosticCode)
	}
	result := contract.AttemptResult{Ref: lease.Ref, Machine: original.id, Session: original.session, Released: true}
	assertPipelineResultCode(t, f.node.Queue.Complete(f.ctx, result), contract.CodeRequestStale)
}

func TestPipelineDrainingResidentMustYieldToProduction(t *testing.T) {
	gpuHost := xpuHost
	gpuHost.devices = gpuHost.devices[:1]
	f := newFleet(t, gpuHost)
	m := f.m[f.order[0]]
	stage := gpu("first", 4)
	stage.Needs.Platform.Required = []string{"xpu"}
	stage.ExclusiveDevice = true
	f.submit(pipelineSpec(1, stage, nil))
	f.until("resident", func() bool { return len(m.running()) == 1 })
	resident := m.running()[0]
	m.completePipeline(resident, m.pullPipeline(resident).Tasks[0], f.put("output"), true)
	if !m.pullPipeline(resident).Drain {
		t.Fatal("finished stage did not issue a drain")
	}
	m.checkin() // The resident stays alive after receiving the drain.
	production := stage
	production.Name, production.Class = "urgent", "production"
	deadline := f.clock.Now().Add(20 * time.Second)
	production.StartBy = &deadline
	job := f.submit(production)
	f.step()
	stop := m.stopped(resident.Job)
	if stop == nil || stop.Action != contract.ActStop || stop.Cause != contract.StopPreempt || !stop.Save || stop.Grace <= 0 {
		t.Fatalf("draining resident did not receive a cooperative move: %+v", stop)
	}
	if m.runs(job.ID) {
		t.Fatal("production got the XPU before exact release")
	}
	if err := m.exit(resident.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production start after exact release", m.runsAny(job.ID))
	if !f.clock.Now().Before(deadline) {
		t.Fatalf("production missed its start after release: %s", f.state(job.ID))
	}
}

func TestPipelineProductionReclaimsDrainingCardBeforeBusyCard(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.m[f.order[0]]
	setCardOff := func(off bool) {
		t.Helper()
		if _, err := f.node.Queue.SetHostOff(f.ctx, contract.HostOff{Machine: m.id, Device: "xpu:1", Off: off}); err != nil {
			t.Fatal(err)
		}
	}
	setCardOff(true)
	stage := sized(gpu("first", 4), 2)
	stage.Needs.Platform.Required = []string{"xpu"}
	stage.ExclusiveDevice = true
	second := command("next")
	second.Needs.MemoryGB = 1
	spec := pipelineSpec(6, stage, &second)
	spec.Pipeline.Stages[1].QueueLimit = 2
	f.submit(spec)
	f.until("first replica on the only available card", func() bool { return len(m.running()) == 1 })
	older := m.running()[0]
	first := m.pullPipeline(older).Tasks[0]
	f.step() // the second card opens at a later fake-clock instant
	setCardOff(false)
	f.until("newer replica", func() bool { return len(m.running()) == 2 })
	busy := m.running()[0]
	if busy == older {
		busy = m.running()[1]
	}
	if !m.attempt(busy.Job).began.After(*m.attempt(older.Job).began) {
		t.Fatal("the busy replica must be newer than the draining replica")
	}
	if b := m.pullPipeline(busy); b.Drain || len(b.Tasks) != 1 {
		t.Fatalf("newer replica should hold the second downstream slot: %+v", b)
	}
	m.checkin() // record both replicas as started before comparing victims
	m.completePipeline(older, first, f.put("first output"), true)
	if b := m.pullPipeline(older); !b.Drain || len(b.Tasks) != 0 {
		t.Fatalf("older replica should drain when downstream is full: %+v", b)
	}
	production := stage
	production.Name, production.Class = "urgent", "production"
	job := f.submit(production)
	f.step()
	if stop := m.stopped(busy.Job); stop != nil {
		t.Fatalf("production tried to stop the busy replica: %+v", stop)
	}
	if stop := m.stopped(older.Job); stop == nil || stop.Action != contract.ActStop || stop.Cause != contract.StopPreempt || !stop.Save {
		t.Fatalf("draining replica did not receive a cooperative move: %+v", stop)
	}
	if m.runs(job.ID) {
		t.Fatal("production started before exact release")
	}
	if err := m.exit(older.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production on released card", m.runsAny(job.ID))
	if !m.runs(busy.Job) || m.stopped(busy.Job) != nil {
		t.Fatal("the busy replica lost its card")
	}
}

func TestPipelineProductionUsesAlternateCardAfterDrainWindow(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.m[f.order[0]]
	stage := sized(gpu("first", 4), 2)
	stage.Needs.Platform.Required = []string{"xpu"}
	stage.ExclusiveDevice = true
	f.submit(pipelineSpec(1, stage, nil))
	f.until("first resident", func() bool { return len(m.running()) == 1 })
	stalled := m.running()[0]
	output := f.put("output")
	m.completePipeline(stalled, m.pullPipeline(stalled).Tasks[0], output, true)
	if !m.pullPipeline(stalled).Drain {
		t.Fatal("finished stage did not issue a drain")
	}
	drainedAt := f.clock.Now()
	other := pipelineSpec(1, stage, nil)
	other.SubmissionKey = "second-pipeline"
	f.submit(other)
	f.until("healthy resident on alternate card", func() bool { return len(m.running()) == 2 })
	healthy := m.running()[0]
	if healthy == stalled {
		healthy = m.running()[1]
	}
	if b := m.pullPipeline(healthy); b.Drain || len(b.Tasks) != 1 {
		t.Fatalf("healthy resident did not take work: %+v", b)
	}
	alternate := m.attempt(healthy.Job).launch.Devices[0]
	for remaining := drainedAt.Add(contract.FirstSaveWindow - 5*time.Second).Sub(f.clock.Now()); remaining > 0; {
		jump := min(remaining, 30*time.Second)
		f.clock.Advance(jump)
		m.checkin()
		remaining -= jump
	}
	f.restart()
	m.checkin()

	production := stage
	production.Name, production.Class = "urgent", "production"
	deadline := f.clock.Now().Add(20 * time.Second)
	production.StartBy = &deadline
	job := f.submit(production)
	f.step()
	if stop := m.stopped(stalled.Job); stop == nil || stop.Action != contract.ActStop || m.stopped(healthy.Job) != nil {
		t.Fatalf("expected only a cooperative stop on the draining card: stalled %+v, healthy %+v", stop, m.stopped(healthy.Job))
	}
	f.clock.Advance(5 * time.Second)
	m.checkin()
	f.step()
	if stop := m.stopped(healthy.Job); stop == nil || stop.Action != contract.ActStop || stop.Cause != contract.StopPreempt || !stop.Save {
		t.Fatalf("production did not ask the healthy resident to yield after the drain window: %+v", stop)
	}
	if m.runs(job.ID) || !m.runs(stalled.Job) || f.job(stalled.Job).ReleaseConfirmed {
		t.Fatal("a card was treated as released before its resident exited")
	}
	if err := m.exit(healthy.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production start on the alternate card", m.runsAny(job.ID))
	if a := m.attempt(job.ID); !a.began.Before(deadline) || !slices.Equal(a.launch.Devices, []string{alternate}) || !m.runs(stalled.Job) {
		t.Fatalf("production start %v on %v while stalled resident live = %t", a.began, a.launch.Devices, m.runs(stalled.Job))
	}
}

func TestPipelineDrainFaultKeepsQueuedTasks(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.m[f.order[0]]
	stage := gpu("first", 4)
	stage.Needs.Platform.Required = []string{"xpu"}
	second := command("next")
	second.Needs.MemoryGB = 1
	spec := pipelineSpec(2, stage, &second)
	spec.Pipeline.Stages[1].QueueLimit = 1
	j := f.submit(spec)
	f.until("first resident", func() bool { return len(m.running()) > 0 })
	resident := m.running()[0]
	leased := m.pullPipeline(resident).Tasks[0]
	m.completePipeline(resident, leased, f.put("output"), true)
	if !m.pullPipeline(resident).Drain {
		t.Fatal("full downstream stage did not issue a drain")
	}
	const peak = 12 * gib
	if err := m.c.Complete(f.ctx, contract.AttemptResult{Ref: resident, Machine: m.id, Session: m.session,
		Released: true, StartedAt: m.attempt(resident.Job).began, StopKind: contract.StopDrain, Outcome: contract.OutcomeJobFault,
		Cause: &contract.Cause{Operation: "run", Class: "job", Code: "memory_killed"},
		Peaks: map[string]contract.PoolPeak{"ram": {Bytes: peak, OverE: true, Killed: true}},
	}); err != nil {
		t.Fatal(err)
	}
	for key, stages := range j.PipelineTasks {
		want := contract.StateQueued
		if key == leased.Key {
			want = contract.StateSucceeded
		}
		if got := f.job(stages["first"]); got.State != want || got.Losses != 0 {
			t.Fatalf("task %s after OOM drain: %s (%s), losses %d", key, got.State, got.DiagnosticCode, got.Losses)
		}
	}
	a := f.job(resident.Job)
	if len(a.MemoryAttempts) != 1 {
		t.Fatalf("missing resident attempt history: %+v", a.MemoryAttempts)
	}
	history := a.MemoryAttempts[0]
	if history.MemoryPeak == nil || history.MemoryPeak.HostGB != 12 {
		t.Fatalf("resident memory history lost the OOM peak: %+v", a.MemoryAttempts)
	}
	if stop := history.Stop; stop == nil || stop.Kind != contract.StopDrain || stop.Outcome != contract.OutcomeJobFault || stop.Cause == nil || stop.Cause.Code != "memory_killed" {
		t.Fatalf("resident history lost the cause of the drain exit: %+v", stop)
	}
}

func TestPipelineReplacesDrainingReplicaWhenDownstreamRoomReopens(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.m[f.order[0]]
	secondCard := contract.HostOff{Machine: m.id, Device: "xpu:1", Off: true}
	if _, err := f.node.Queue.SetHostOff(f.ctx, secondCard); err != nil {
		t.Fatal(err)
	}
	stage := sized(gpu("first", 4), 2)
	stage.Needs.Platform.Required = []string{"xpu"}
	stage.ExclusiveDevice = true
	second := command("next")
	second.Needs.MemoryGB = 1
	spec := pipelineSpec(2, stage, &second)
	spec.Pipeline.Stages[1].QueueLimit = 1
	f.submit(spec)
	f.until("first replica", func() bool { return len(m.running()) == 1 })
	draining := m.running()[0]
	output := f.put("output")
	m.completePipeline(draining, m.pullPipeline(draining).Tasks[0], output, true)
	if !m.pullPipeline(draining).Drain {
		t.Fatal("full downstream stage did not drain the original")
	}
	var downstream contract.AttemptRef
	f.until("CPU downstream replica", func() bool {
		for _, ref := range m.running() {
			if ref != draining {
				downstream = ref
				return true
			}
		}
		return false
	})
	m.completePipeline(downstream, m.pullPipeline(downstream).Tasks[0], output, true)
	secondCard.Off = false
	if _, err := f.node.Queue.SetHostOff(f.ctx, secondCard); err != nil {
		t.Fatal(err)
	}
	f.until("replacement on idle card while the original drains", func() bool {
		for _, ref := range m.running() {
			if ref != draining && ref != downstream {
				replica := m.attempt(ref.Job)
				if !slices.Equal(replica.launch.Devices, []string{"xpu:1"}) || !m.runs(draining.Job) {
					t.Fatalf("replacement grant %v while original live = %t", replica.launch.Devices, m.runs(draining.Job))
				}
				if b := m.pullPipeline(ref); b.Drain || len(b.Tasks) != 1 {
					t.Fatalf("replacement did not serve the queued task: %+v", b)
				}
				return true
			}
		}
		return false
	})
}

func TestPipelineCancelledTaskReleasesOnScopedDeletion(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.m[f.order[0]]
	f.submit(pipelineSpec(3, gpu("first", 4), nil))
	f.until("resident", func() bool { return len(m.running()) == 1 })
	resident := m.running()[0]
	output := f.put("output")
	m.completePipeline(resident, m.pullPipeline(resident).Tasks[0], output, true)
	batch := m.pullPipeline(resident).Tasks
	if len(batch) != 2 {
		t.Fatalf("expected two leases, got %+v", batch)
	}
	cancelled, sibling := batch[0], batch[1]
	ack, err := f.c.Cancel(f.ctx, cancelled.Ref.Job)
	if err != nil || ack.Release == nil || *ack.Release != "pending" {
		t.Fatalf("cancel before deletion: %+v, %v", ack, err)
	}
	m.completePipeline(resident, sibling, output, true)
	err = m.c.PipelineDeletion(f.ctx, contract.PipelineDeletion{Ref: cancelled.Ref, Replica: resident, Machine: m.id, Session: m.session, At: f.clock.Now()})
	if err != nil {
		t.Fatal(err)
	}
	ack, err = f.c.Cancel(f.ctx, cancelled.Ref.Job)
	got := f.job(cancelled.Ref.Job)
	if err != nil || ack.Release == nil || *ack.Release != "confirmed" || got.State != contract.StateCancelled || !got.WorkerDataDeletions[1].Verified {
		t.Fatalf("scoped deletion did not settle cancellation: %+v, %v, state %s", ack, err, got.State)
	}
	if f.job(resident.Job).ReleaseConfirmed || !m.runs(resident.Job) {
		t.Fatal("task deletion released the resident")
	}
}

func TestPipelineLeaseRecoveryRespectsDownstreamQueueLimit(t *testing.T) {
	f := newFleet(t, smallGPU, smallGPU)
	second := command("second")
	spec := pipelineSpec(2, gpu("first", 4), &second)
	spec.Pipeline.Stages[1].QueueLimit = 1
	f.submit(spec)
	var original, peer *machine
	f.until("original resident", func() bool {
		for i, id := range f.order {
			if m := f.m[id]; len(m.running()) == 1 {
				original, peer = m, f.m[f.order[1-i]]
				return true
			}
		}
		return false
	})
	resident := original.running()[0]
	lease := original.pullPipeline(resident).Tasks[0]
	original.checkin()
	original.online = false
	f.clock.Advance(75 * time.Second)
	peer.checkin()
	f.tick()
	f.until("peer resident", func() bool { return len(peer.running()) == 1 })
	peerResident := peer.running()[0]
	other := peer.pullPipeline(peerResident).Tasks[0]
	if other.Ref.Job == lease.Ref.Job || f.state(lease.Ref.Job) != contract.StateQueued {
		t.Fatalf("peer must take the only reservation for a different task: original %v, peer %v", lease.Ref, other.Ref)
	}
	// Return before the recovery deadline with a checked live tree. The
	// peer owns the only slot and has not committed a replacement lease.
	original.restartWorker()
	if _, err := original.c.Checkin(f.ctx, contract.Checkin{Machine: original.id, Session: original.session, PreviousSession: original.prev,
		Sample: original.sample(), PipelineProtocol: contract.PipelineProtocol,
		Attempts: []contract.AttemptReport{{Ref: resident, Phase: contract.PhaseRunning, LiveTree: true}}}); err != nil {
		t.Fatal(err)
	}
	late := contract.AttemptResult{Ref: lease.Ref, Machine: original.id, Session: original.session, Released: true}
	assertPipelineResultCode(t, f.node.Queue.Complete(f.ctx, late), contract.CodeRequestStale)
	if got := f.job(lease.Ref.Job); got.State != contract.StateQueued || got.Losses != 1 || got.ReleaseConfirmed {
		t.Fatalf("full reservation did not fence the original lease: %+v", got)
	}
	peer.completePipeline(peerResident, other, f.put("peer output"), true)
}

func TestPipelineFencedReplicaRecordsWholeTreeDeletion(t *testing.T) {
	f := newFleet(t, smallGPU)
	original := f.m[f.order[0]]
	f.submit(pipelineSpec(1, gpu("first", 4), nil))
	f.until("original resident", func() bool { return len(original.running()) == 1 })
	resident := original.running()[0]
	lease := original.pullPipeline(resident).Tasks[0]
	original.checkin()
	original.online = false
	peer := f.join(smallGPU, "peer")
	f.clock.Advance(75 * time.Second)
	peer.checkin()
	f.tick()
	f.until("peer resident", func() bool { return len(peer.running()) == 1 })
	peerResident := peer.running()[0]
	replacement := peer.pullPipeline(peerResident).Tasks[0]
	if replacement.Ref.Job != lease.Ref.Job || replacement.Ref.Attempt != lease.Ref.Attempt+1 {
		t.Fatalf("expected replacement lease: %+v", replacement)
	}
	// The fenced custodian proves exact release and whole-tree deletion
	// together. It never transferred a replica result.
	original.restartWorker()
	report := contract.Checkin{Machine: original.id, Session: original.session, PreviousSession: original.prev,
		Sample: original.sample(), PipelineProtocol: contract.PipelineProtocol,
		Attempts: []contract.AttemptReport{{Ref: resident, Phase: contract.PhaseReleased, PrivateData: true,
			Deletion: &contract.DeletionReceipt{Machine: original.id, At: f.clock.Now(), Verified: true, Removed: []string{"attempt_tree", "custody_payload"}}}}}
	ack, err := original.c.Checkin(f.ctx, report)
	if err != nil || !slices.Contains(ack.DeletionAcks, resident) {
		t.Fatalf("fenced resident deletion was not acknowledged: %+v, %v", ack, err)
	}
	f.restart()
	ack, err = original.c.Checkin(f.ctx, report)
	if err != nil || !slices.Contains(ack.DeletionAcks, resident) {
		t.Fatalf("deletion replay after exact release: %+v, %v", ack, err)
	}
	got := f.job(lease.Ref.Job)
	d := got.WorkerDataDeletions[lease.Ref.Attempt]
	if !d.Verified || !slices.Equal(d.Removed, []string{"replica_tree", "replica_custody_payload"}) || got.Attempt != replacement.Ref.Attempt || got.State != contract.StateRunning {
		t.Fatalf("whole-tree receipt did not survive reload on the old lease: %+v, task %s attempt %d", d, got.State, got.Attempt)
	}
}

func reportPipelineCustody(t *testing.T, m *machine, resident contract.AttemptRef, phase contract.AttemptPhase, live bool) {
	t.Helper()
	reply, err := m.c.Checkin(m.f.ctx, contract.Checkin{Machine: m.id, Session: m.session, PreviousSession: m.prev,
		Sample: m.sample(), PipelineProtocol: contract.PipelineProtocol,
		Attempts: []contract.AttemptReport{{Ref: resident, Phase: phase, LiveTree: live}}})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(reply.Stale, resident) {
		t.Fatalf("replica with an outstanding lease was fenced on %s proof", phase)
	}
	m.prev = ""
}

func assertPipelineResultCode(t *testing.T, err error, code string) {
	t.Helper()
	if code == contract.CodeRequestStale && errors.Is(err, contract.ErrStale) {
		return
	}
	var api *contract.APIError
	if !errors.As(err, &api) || api.Code != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
}

func TestPipelineHiddenSpareCannotExpireQueuedTasks(t *testing.T) {
	f := newFleet(t, smallGPU, cpuBox)
	m := f.m[f.order[0]]
	spec := pipelineSpec(5, gpu("first", 4), nil)
	spec.Class = "production"
	j := f.submit(spec)
	f.until("one compatible resident", func() bool { return len(m.running()) == 1 })
	resident := m.running()[0]
	output := f.put("task output")
	m.completePipeline(resident, m.pullPipeline(resident).Tasks[0], output, true)
	batch := m.pullPipeline(resident).Tasks
	if len(batch) != 3 {
		t.Fatalf("expected three active tasks and one queued, got %d active", len(batch))
	}
	f.tick()
	f.clock.Advance(5 * time.Minute)
	for _, id := range f.order {
		f.m[id].checkin()
	}
	f.tick()
	for _, lease := range batch {
		m.completePipeline(resident, lease, output, true)
	}
	last := m.pullPipeline(resident).Tasks
	if len(last) != 1 {
		t.Fatalf("spare's start window consumed a queued task: %+v", last)
	}
	m.completePipeline(resident, last[0], output, true)
	if f.state(j.ID) != contract.StateSucceeded || m.starts != 1 {
		t.Fatalf("one resident could not complete the stage: state %s, starts %d", f.state(j.ID), m.starts)
	}
}

func TestPipelineRejectsTopLevelHostExclusions(t *testing.T) {
	f := newFleet(t, smallGPU)
	spec := pipelineSpec(1, gpu("first", 4), nil)
	spec.ExcludedMachines = []string{f.order[0]}
	var api *contract.APIError
	if _, err := f.c.Submit(f.ctx, spec, ""); !errors.As(err, &api) || api.Code != "pipeline_invalid" || api.Field != "excluded_machines" {
		t.Fatalf("expected a typed exclusion refusal, got %v", err)
	}
}

func TestPipelineMemoryMoveDoesNotChargeTasks(t *testing.T) {
	f := newFleet(t, smallGPU)
	m := f.m[f.order[0]]
	spec := pipelineSpec(1, gpu("first", 4), nil)
	spec.Class = "production"
	f.submit(spec)
	f.until("resident", func() bool { return len(m.running()) == 1 })
	resident := m.running()[0]
	lease := m.pullPipeline(resident).Tasks[0]
	a := m.attempt(resident.Job)
	if err := m.c.Complete(f.ctx, contract.AttemptResult{Ref: resident, Machine: m.id, Session: m.session, StartedAt: a.began,
		Released: true, Outcome: contract.OutcomeJobFault, StopKind: contract.StopMemory,
		Cause: &contract.Cause{Operation: "memory", Class: "job", Code: contract.CauseMemoryOverExpected, RAMAtReserve: true}}); err != nil {
		t.Fatal(err)
	}
	if got := f.job(lease.Ref.Job); got.State != contract.StateQueued || got.Losses != 0 || got.InfrastructureRetries != 0 || !got.ReleaseConfirmed {
		t.Fatalf("replica memory move charged the task: %+v", got)
	}
}
