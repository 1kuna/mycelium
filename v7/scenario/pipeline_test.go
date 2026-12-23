package scenario

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestPipelineProductionFencesThreeCardsWhileStopsRelease(t *testing.T) {
	host := xpuHost
	host.residentStages = true
	host.sandbox = []string{"landlock"}
	host.devices = append(slices.Clone(host.devices),
		contract.Device{ID: "xpu:2", Platform: "xpu", Selector: "2", Fingerprint: "x2", MemoryBytes: 24 * gib},
		contract.Device{ID: "xpu:3", Platform: "xpu", Selector: "3", Fingerprint: "x3", MemoryBytes: 24 * gib})
	for i := range host.devices {
		host.devices[i].Identity = "slot-" + host.devices[i].Selector
	}
	f := newFleet(t, host)
	m := f.m[f.order[0]]
	stage := sized(gpu("resident", 4), 2)
	stage.Needs.Platform.Required = []string{"xpu"}
	stage.ExclusiveDevice = true
	spec := func(key string, keys ...string) contract.Spec {
		p := &contract.PipelineSpec{Stages: []contract.PipelineStage{
			{Name: "infer", Job: stage, Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}},
		}}
		for _, key := range keys {
			p.Tasks = append(p.Tasks, contract.PipelineTask{Key: key})
		}
		return contract.Spec{Name: "batch", Project: stage.Project, SubmissionKey: key, Pipeline: p}
	}
	worker := func(ref contract.AttemptRef) contract.PipelineWorker {
		return contract.PipelineWorker{Replica: ref, Machine: m.id, Session: m.session}
	}
	pull := func(ref contract.AttemptRef) contract.PipelineLeases {
		t.Helper()
		batch, err := m.c.PullPipeline(f.ctx, contract.PipelinePull{PipelineWorker: worker(ref),
			Ready: contract.PipelineReady{Protocol: 1, MaxItems: 1}})
		if err != nil {
			t.Fatal(err)
		}
		return batch
	}

	f.submit(spec("first", "a"))
	f.until("first resident", func() bool { return len(m.running()) == 1 })
	draining := m.running()[0]
	batch := pull(draining)
	if len(batch.Tasks) != 1 {
		t.Fatalf("first resident leases: %+v", batch)
	}
	if err := m.c.SettlePipeline(f.ctx, contract.PipelineSettlement{PipelineWorker: worker(draining),
		Ref: batch.Tasks[0].Ref, DeletedAt: f.clock.Now()}); err != nil {
		t.Fatal(err)
	}
	if !pull(draining).Drain {
		t.Fatal("finished resident did not drain")
	}

	busy := f.submit(spec("busy", "b", "c"))
	f.until("both replicas and one free card", func() bool { return len(m.running()) == 3 })
	leased := map[string]bool{}
	for _, ref := range m.running() {
		if ref == draining {
			continue
		}
		batch = pull(ref)
		if len(batch.Tasks) != 1 || batch.Tasks[0].Ref.Job != busy.PipelineTasks[batch.Tasks[0].Key]["infer"] ||
			leased[batch.Tasks[0].Key] {
			t.Fatalf("replica %v did not lease a distinct item of the same stage: %+v", ref, batch)
		}
		leased[batch.Tasks[0].Key] = true
	}
	m.checkin()
	f.wait(time.Minute)

	production := stage
	production.Name, production.Class = "urgent", "production"
	production.Needs.MinDeviceMemoryGB = 60
	production.Needs.GPU = &contract.GPUSelection{Shardable: true}
	head := f.submit(production)
	f.step()
	var stopped contract.AttemptRef
	for _, ref := range m.running() {
		if stop := m.stopped(ref.Job); ref != draining && stop != nil && stop.Cause == contract.StopPreempt {
			stopped = ref
		}
	}
	if stopped.Job == "" || m.runs(head.ID) {
		t.Fatal("production must request preemption and wait for exact release")
	}
	view, err := f.node.Queue.View(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	fenced := 0
	for _, fence := range view.Plan.Fences {
		if fence.Head == head.ID && slices.ContainsFunc(host.devices, func(d contract.Device) bool { return d.ID == fence.Pool }) {
			fenced++
		}
	}
	if fenced != 3 {
		t.Fatalf("production fenced %d GPU cards while awaiting release, want three", fenced)
	}
	tail := f.submit(keyed(stage, "lower-priority"))
	f.step()
	if m.runs(tail.ID) {
		t.Fatal("lower-priority job took the free card while production waited")
	}
	if err := m.exit(stopped.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.step()
	if m.runs(head.ID) || m.runs(tail.ID) {
		t.Fatal("the partial release started an attempt while production still needed room")
	}
	if err := m.exit(draining.Job, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production starts after both exact releases", m.runsAny(head.ID))
	if got := m.attempt(head.ID).launch.Devices; len(got) != 3 {
		t.Fatalf("production received %v, want three cards", got)
	}
}
