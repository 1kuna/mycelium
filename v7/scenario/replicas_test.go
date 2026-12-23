package scenario

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

func replicaSpec(key string) contract.Spec {
	s := keyed(xpuJob("serve", "interactive", ""), key)
	s.Preemptible = true
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "first"}, {Key: "second"}}}
	return s
}

func queueReplica(t *testing.T, f *fleet, s contract.Spec) contract.Job {
	t.Helper()
	status, body := f.call("POST", "/api/jobs/replicas/queue", s)
	var parent contract.Job
	if status != 200 || json.Unmarshal(body, &parent) != nil || parent.FanOut == nil ||
		!parent.FanOut.Replicas || len(parent.FanOut.Children) != len(s.FanOut.Pieces) {
		t.Fatalf("queue replicas: %d %s", status, body)
	}
	return parent
}

func TestReplicaQueuedBeforeExclusiveExperiment(t *testing.T) {
	t.Parallel()
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	exclusive := xpuJob("exclusive", "experiment", "")
	exclusive.Advanced = &contract.Advanced{Exclusive: "device"}
	holder := f.submit(exclusive)
	f.until("non-saving experiment running", m.runsAny(holder.ID))
	saving := f.submit(resumable(xpuJob("saving", "experiment", "")))
	f.until("other card occupied", m.runsAny(saving.ID))
	f.step()
	batch := f.submit(exclusive)
	s := replicaSpec("desired")
	parent := queueReplica(t, f, s)
	f.until("replica requests a checkpoint", func() bool { return m.stopped(saving.ID) != nil })
	if !m.stopped(saving.ID).Save || m.stopped(holder.ID) != nil {
		t.Fatal("legacy sets may only displace resumable work")
	}
	if ack, err := m.save(saving.ID, 1, "state"); err != nil || !ack.Accepted {
		t.Fatalf("save %+v: %v", ack, err)
	}
	if err := m.exit(saving.ID, 143, nil); err != nil {
		t.Fatal(err)
	}
	a, b := parent.FanOut.Children[0], parent.FanOut.Children[1]
	f.until("one replica starts", func() bool { return m.runs(a) || m.runs(b) })
	f.step()
	f.restart()
	m.checkin()
	f.step()
	if queueReplica(t, f, s).ID != parent.ID || m.stopped(holder.ID) != nil || m.runs(batch.ID) {
		t.Fatal("lost queued replica or displaced non-saving work on restart")
	}
	for _, path := range []string{"/api/jobs", "/api/jobs/replicas"} {
		if status, _ := f.call("POST", path, s); status != 409 {
			t.Fatalf("%s adopted a queued replica key", path)
		}
	}
	if err := m.exit(holder.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("second replica takes the opening", func() bool { return m.runs(a) && m.runs(b) })
	if f.state(batch.ID) != contract.StateQueued || f.job(batch.ID).Attempt != 0 {
		t.Fatal("exclusive experiment took the opening")
	}
}

func TestOnDemandReclaim(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                            string
		drain                           int
		preemptible, immediate, reclaim bool
	}{
		{"queued", 1800, true, false, true},
		{"immediate", 1800, true, true, true},
		{"legacy", 0, true, false, false},
		{"protected", 1800, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			single := xpuHost
			single.devices = single.devices[:1]
			f := newFleet(t, single)
			m := f.machine("xpu-a")
			batch := xpuJob("batch", "experiment", "")
			batch.Preemptible = tc.preemptible
			holder := f.submit(batch)
			f.until("batch running", m.runsAny(holder.ID))
			f.step()
			s := replicaSpec("chat")
			s.FanOut.Pieces = s.FanOut.Pieces[:1]
			s.ReplicaDrainSeconds = tc.drain
			var parent contract.Job
			if tc.immediate {
				status, body := f.call("POST", "/api/jobs/replicas", s)
				if status != 200 || json.Unmarshal(body, &parent) != nil {
					t.Fatalf("admission %d %s", status, body)
				}
			} else {
				parent = queueReplica(t, f, s)
			}
			child := parent.FanOut.Children[0]
			if !tc.reclaim {
				f.step()
				m.checkin()
				if m.stopped(holder.ID) != nil || f.state(child) != contract.StateQueued {
					t.Fatal("displaced protected work")
				}
				return
			}
			f.until("interactive reclaim", func() bool { return m.stopped(holder.ID) != nil })
			if d := m.stopped(holder.ID); d.Save || d.Cause != contract.StopPreempt || m.runs(child) {
				t.Fatalf("unexpected stop: %+v", d)
			}
			if err := m.exit(holder.ID, 143, nil); err != nil {
				t.Fatal(err)
			}
			f.until("engine starts after release", m.runsAny(child))
			if f.state(holder.ID) != contract.StateQueued {
				t.Fatal("displaced batch was not requeued")
			}
		})
	}
}

func TestReplicaDrainOnPriorityReclaim(t *testing.T) {
	t.Parallel()
	single := xpuHost
	single.devices = single.devices[:1]
	f := newFleet(t, single)
	m := f.machine("xpu-a")
	s := replicaSpec("elastic")
	s.FanOut.Pieces = s.FanOut.Pieces[:1]
	s.ReplicaDrainSeconds = 1801
	if status, _ := f.call("POST", "/api/jobs/replicas/queue", s); status != 400 {
		t.Fatalf("unbounded drain accepted: %d", status)
	}
	s.ReplicaDrainSeconds = 1800
	if status, _ := f.call("POST", "/api/jobs", s); status != 400 {
		t.Fatalf("ordinary job requested replica drain: %d", status)
	}
	child := queueReplica(t, f, s).FanOut.Children[0]
	f.until("engine starts", m.runsAny(child))
	batch := f.submit(xpuJob("batch", "experiment", ""))
	f.step()
	ref := contract.AttemptRef{Job: child, Attempt: f.job(child).Attempt}
	status, body := f.call("POST", "/api/idle-release", []contract.IdleEngine{{AttemptRef: ref, ReloadMS: 86400001}})
	var advice contract.IdleRelease
	if status != 200 || json.Unmarshal(body, &advice) != nil || advice.Head != batch.ID ||
		len(advice.Engines) != 1 || advice.Engines[0] != ref {
		t.Fatalf("voluntary handoff: %d %s", status, body)
	}
	f.step()
	if m.runs(batch.ID) || m.stopped(child) != nil {
		t.Fatal("lower tier drained replica")
	}
	incoming := f.submit(xpuJob("incoming", "production", ""))
	f.until("planner requests drain", func() bool { return m.stopped(child) != nil })
	if d := m.stopped(child); d.Cause != contract.StopPreempt || d.Grace < 30*time.Minute || m.runs(incoming.ID) {
		t.Fatalf("unsafe drain: %+v", d)
	}
	if err := m.exit(child, 143, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production starts after handback", m.runsAny(incoming.ID))
	job := f.job(child)
	if job.State != contract.StateCancelled {
		t.Fatal("requeued a yielded engine")
	}
	if job.Reason != "model unloaded for higher-priority work" {
		t.Fatalf("unexpected model release reason: %q", job.Reason)
	}
}

func TestReplicaPreviewDuringExclusiveReclaim(t *testing.T) {
	t.Parallel()
	spare := xpuHost
	spare.devices = []contract.Device{xpuHost.devices[0]}
	spare.devices[0].MemoryBytes = 32 * gib
	f := newFleet(t, largeGPU, spare)
	cuda, xpu := f.machine("large-gpu-a"), f.machine("xpu-b")
	model := func(backend string) contract.Spec {
		s := replicaSpec("serve-" + backend)
		s.FanOut.Pieces = s.FanOut.Pieces[:1]
		s.Needs.Platform.Required = []string{backend}
		s.Needs.MemoryGB, s.ExclusiveDevice, s.ReplicaDrainSeconds = 25.2, true, 1800
		return s
	}
	request := contract.ReplicaPreviewRequest{Sets: []contract.Spec{model("cuda"), model("xpu")}}
	check := func(cudaReady, xpuReady bool) {
		t.Helper()
		status, body := f.call("POST", "/api/resolve?replica_preview=1", request)
		var q contract.ReplicaPreview
		if status != 200 || json.Unmarshal(body, &q) != nil || len(q.Sets) != 2 ||
			len(q.Sets[0]) != 1 || len(q.Sets[1]) != 1 || q.Sets[0][0].Ready != cudaReady || q.Sets[1][0].Ready != xpuReady {
			t.Fatalf("want CUDA ready %v, XPU ready %v, got %d %s", cudaReady, xpuReady, status, body)
		}
	}
	check(true, true)
	engine := queueReplica(t, f, model("cuda")).FanOut.Children[0]
	f.until("CUDA resident", cuda.runsAny(engine))
	f.step()
	job := sized(class(gpu("exclusive", 36.8), "production"), 8)
	job.ExclusiveDevice = true
	head := f.submit(job)
	check(false, true)
	f.until("drain while production waits", func() bool { return cuda.stopped(engine) != nil })
	f.restart()
	f.step()
	check(false, true)
	peer := queueReplica(t, f, model("xpu")).FanOut.Children[0]
	f.until("XPU serving during drain", xpu.runsAny(peer))
	if cuda.runs(head.ID) || !cuda.runs(engine) {
		t.Fatal("reused the exclusive card before handback")
	}
	if err := cuda.exit(engine, 143, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production takes CUDA", cuda.runsAny(head.ID))
	if err := xpu.exit(peer, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.step()
	check(false, true)
	if err := cuda.exit(head.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.step()
	check(true, true)
	if f.state(engine) != contract.StateCancelled || f.job(engine).Attempt != 1 {
		t.Fatal("released resident restarted without demand")
	}
}

// Chat outranks an experiment, so an ordinary replica takes the one card a
// waiting experiment can run on. Another copy of a model that is already
// serving must leave it.
func TestSpareReplicaLeavesTheOnlyUsableCard(t *testing.T) {
	t.Parallel()
	f := newFleet(t, largeGPU, largeGPU)
	short, other := f.machine("large-gpu-a"), f.machine("large-gpu-b")
	model := func(key string, spare bool) contract.Spec {
		s := replicaSpec(key)
		s.FanOut.Pieces = s.FanOut.Pieces[:1]
		s.Needs.Platform.Required = []string{"cuda"}
		s.ExclusiveDevice, s.ReplicaDrainSeconds, s.ReplicaSpare = true, 1800, spare
		return s
	}
	load := func(key string, spare bool, on *machine) {
		t.Helper()
		var parent contract.Job
		if status, body := f.call("POST", "/api/jobs/replicas", model(key, spare)); status != 200 || json.Unmarshal(body, &parent) != nil {
			t.Fatalf("%s: %d %s", key, status, body)
		}
		engine := parent.FanOut.Children[0]
		f.until(key+" serving", on.runsAny(engine))
		if err := on.exit(engine, 0, nil); err != nil {
			t.Fatal(err)
		}
		f.until(key+" gone", func() bool { return f.state(engine).Terminal() && !on.runs(engine) })
		f.step()
	}
	refused := func(key string) {
		t.Helper()
		if status, body := f.call("POST", "/api/jobs/replicas", model(key, true)); status != 409 {
			t.Fatalf("%s: %d %s, want a refusal", key, status, body)
		}
		_, body := f.call("POST", "/api/resolve?replica_preview=1", contract.ReplicaPreviewRequest{Sets: []contract.Spec{model("preview", true)}})
		var q contract.ReplicaPreview
		if json.Unmarshal(body, &q) != nil || len(q.Sets) != 1 || q.Sets[0][0].Ready {
			t.Fatalf("%s: preview disagrees with admission: %s", key, body)
		}
	}
	short.ownerRAM = 200 * gib
	batch := sized(class(gpu("batch", 8), "experiment"), 100)
	batch.AllowedMachines = []string{short.id}
	waiting := f.submit(batch).ID
	f.step()
	if f.state(waiting) != contract.StateQueued {
		t.Fatal("the experiment should wait for host RAM")
	}
	load("elsewhere", true, other)

	busy := class(gpu("busy", 60), "experiment")
	busy.ExclusiveDevice, busy.AllowedMachines = true, []string{other.id}
	running := f.submit(busy).ID
	f.until("the other card is busy", other.runsAny(running))
	f.step()
	refused("last-card")
	if other.stopped(running) != nil {
		t.Fatal("a spare replica stopped running work")
	}
	load("ordinary", false, short)
	if _, err := f.c.Cancel(f.ctx, waiting); err != nil {
		t.Fatal(err)
	}
	f.step()
	load("free-again", true, short)
}

// Two cards of three are busy and a job waits for two. The open card is one of
// the two it will use, so a spare replica leaves it until both are secure.
func TestSpareReplicaLeavesEnoughCardsForAWaitingJob(t *testing.T) {
	t.Parallel()
	three := twoGPU
	three.name = "three-gpu"
	three.devices = append(slices.Clone(three.devices), contract.Device{ID: "cuda:2", Platform: "cuda", Selector: "2", Fingerprint: "c4", MemoryBytes: 24 * gib})
	f := newFleet(t, three)
	m := f.machine("three-gpu-a")
	job := func(name string, gb float64) contract.Spec {
		s := sized(class(gpu(name, gb), "experiment"), 8)
		s.ExclusiveDevice, s.Needs.GPU = true, &contract.GPUSelection{Shardable: gb > 24}
		return s
	}
	var busy []string
	for _, name := range []string{"one", "two"} {
		busy = append(busy, f.submit(job(name, 20)).ID)
		f.until(name+" running", m.runsAny(busy[len(busy)-1]))
	}
	f.step()
	pair := f.submit(job("pair", 40)).ID
	f.step()

	spare := replicaSpec("spare")
	spare.FanOut.Pieces = spare.FanOut.Pieces[:1]
	spare.Needs.Platform.Required = []string{"cuda"}
	spare.ExclusiveDevice, spare.ReplicaDrainSeconds, spare.ReplicaSpare = true, 1800, true
	engine := queueReplica(t, f, spare).FanOut.Children[0]
	f.wait(10 * time.Second)
	if m.runs(engine) || !strings.Contains(f.job(engine).Hold.Detail, "kept for "+pair) {
		t.Fatalf("spare replica: running %v, %s", m.runs(engine), f.job(engine).Hold.Detail)
	}
	if err := m.exit(busy[0], 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("the pair takes the open card and the released one", m.runsAny(pair))
	if m.stopped(busy[1]) != nil || m.runs(engine) {
		t.Fatal("the spare replica took part in placing the pair")
	}
	if err := m.exit(busy[1], 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("the spare replica takes the card nobody waits for", m.runsAny(engine))
}

// Each of two machines has a free card but too little RAM for a waiting job, and
// nothing says which will have room first. A spare replica takes neither.
func TestSpareReplicaWaitsForTheWholeJobToFit(t *testing.T) {
	t.Parallel()
	f := newFleet(t, largeGPU, largeGPU)
	var beside []string
	for _, id := range f.order {
		s := sized(class(command("beside "+id), "experiment"), 200)
		s.AllowedMachines = []string{id}
		beside = append(beside, f.submit(s).ID)
		f.until("RAM is taken", f.machine(id).runsAny(beside[len(beside)-1]))
	}
	waiting := f.submit(sized(class(gpu("waiting", 60), "experiment"), 100)).ID
	f.step()
	spare := replicaSpec("spare")
	spare.FanOut.Pieces = spare.FanOut.Pieces[:1]
	spare.Needs.Platform.Required = []string{"cuda"}
	spare.ExclusiveDevice, spare.ReplicaDrainSeconds, spare.ReplicaSpare = true, 1800, true
	engine := queueReplica(t, f, spare).FanOut.Children[0]
	f.wait(10 * time.Second)
	if f.state(engine) != contract.StateQueued || !strings.Contains(f.job(engine).Hold.Detail, waiting) {
		t.Fatalf("spare replica %s: %+v", f.state(engine), f.job(engine).Hold)
	}
	last := f.machine(f.order[1])
	if err := last.exit(beside[1], 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("the job starts where RAM came back", last.runsAny(waiting))
	f.until("the engine takes the other card", f.machine(f.order[0]).runsAny(engine))
}

// An added engine must be able to ask for its environment, and a model's own
// waiting load must not count against the recipe that would replace it.
func TestSpareReplicaPreparesAndReplacesAWaitingLoad(t *testing.T) {
	t.Parallel()
	f := newFleet(t, smallGPU)
	m := f.machine("small-gpu-a")
	m.publicEnvironments = true
	locked, _ := gpuLock("serve")
	spare := keyed(class(locked, "interactive"), "spare")
	spare.Preemptible, spare.ExclusiveDevice, spare.ReplicaSpare = true, true, true
	spare.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "only"}}}
	variants, err := env.Variants(spare, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := variants[0].Environment.Key
	engine := queueReplica(t, f, spare).FanOut.Children[0]
	f.step()
	if m.reply.PrepareKey != key || f.job(engine).Hold.Kind != contract.ReasonPreparing {
		t.Fatalf("no build requested: %q, %+v", m.reply.PrepareKey, f.job(engine).Hold)
	}

	small := spare
	small.SubmissionKey, small.Environment, small.Needs.MemoryGB = "preview", contract.Environment{}, 4
	ready := func(replaces string) bool {
		t.Helper()
		_, body := f.call("POST", "/api/resolve?replica_preview=1",
			contract.ReplicaPreviewRequest{Sets: []contract.Spec{small}, Queued: true, Replaces: []string{replaces}})
		var q contract.ReplicaPreview
		if err := json.Unmarshal(body, &q); err != nil {
			t.Fatal(err)
		}
		return q.Best != nil
	}
	if ready("") || !ready(engine) {
		t.Fatal("only the load being replaced should hold the card against its replacement")
	}
	m.ready = []string{key}
	f.until("the engine starts once its environment is built", m.runsAny(engine))
	f.step()
	if ready(engine) {
		t.Fatal("a running engine still holds its card")
	}
}

// The queue names the one recipe to load, and none while the load it would
// replace stands as well.
func TestPreviewChoosesWhereToLoad(t *testing.T) {
	t.Parallel()
	f := newFleet(t, largeGPU, xpuHost)
	cuda, xpu := f.machine("large-gpu-a"), f.machine("xpu-b")
	recipe := func(platform string) contract.Spec {
		s := replicaSpec(platform)
		s.FanOut.Pieces = s.FanOut.Pieces[:1]
		s.Needs.Platform.Required, s.ExclusiveDevice = []string{platform}, true
		return s
	}
	check := func(want int, replaces ...string) {
		t.Helper()
		_, body := f.call("POST", "/api/resolve?replica_preview=1", contract.ReplicaPreviewRequest{Queued: true,
			Sets: []contract.Spec{recipe("cuda"), recipe("xpu")}, LoadMS: []int64{40000, 30000}, Replaces: replaces})
		var q contract.ReplicaPreview
		if json.Unmarshal(body, &q) != nil || (q.Best == nil) != (want < 0) || q.Best != nil && *q.Best != want {
			t.Fatalf("want %d: %s", want, body)
		}
	}
	const none, onCUDA, onXPU = -1, 0, 1
	check(onXPU) // the faster load
	var production []string
	for _, d := range xpuHost.devices {
		busy := xpuJob("busy "+d.ID, "production", "")
		busy.ExclusiveDevice = true
		production = append(production, f.submit(busy).ID)
		f.until("XPU busy", xpu.runsAny(production[len(production)-1]))
	}
	f.step()
	check(onCUDA)
	stuck := queueReplica(t, f, recipe("xpu")).FanOut.Children[0]
	f.step()
	check(onCUDA, stuck)

	cuda.refuse = &contract.Cause{Operation: "launch", Class: "host", Code: "launcher_failed"}
	refused := queueReplica(t, f, recipe("cuda")).FanOut.Children[0]
	f.until("the launch was refused", func() bool { j := f.job(refused); return j.Attempt > 0 && j.State == contract.StateQueued })
	f.step()
	check(none, refused, stuck)
	if _, err := f.c.Cancel(f.ctx, refused); err != nil {
		t.Fatal(err)
	}
	cuda.refuse = nil
	engine := recipe("cuda")
	engine.SubmissionKey = "again"
	lost := queueReplica(t, f, engine).FanOut.Children[0]
	f.until("the engine started", cuda.runsAny(lost))
	f.step()
	check(none, lost)
	for _, id := range production {
		if err := xpu.exit(id, 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.c.Cancel(f.ctx, stuck); err != nil {
		t.Fatal(err)
	}
	f.step()
	check(none, lost)
	cuda.online = false
	f.wait(time.Minute)
	check(onXPU, lost)
}

func TestReplicaResizeBeforeRelease(t *testing.T) {
	t.Parallel()
	single := xpuHost
	single.devices = single.devices[:1]
	f := newFleet(t, single)
	m := f.machine("xpu-a")
	s := replicaSpec("small")
	s.FanOut.Pieces = s.FanOut.Pieces[:1]
	old := queueReplica(t, f, s)
	child := old.FanOut.Children[0]
	f.until("old engine running", m.runsAny(child))
	f.step()
	exclusive := xpuJob("exclusive", "experiment", "")
	exclusive.Advanced = &contract.Advanced{Exclusive: "device"}
	batch := f.submit(exclusive)
	s.SubmissionKey, s.Needs.MemoryGB = "large", 20
	next := queueReplica(t, f, s).FanOut.Children[0]
	f.step()
	if m.stopped(child) != nil || f.state(next) != contract.StateQueued {
		t.Fatal("replacement must wait for explicit release")
	}
	if _, err := f.c.Cancel(f.ctx, old.ID); err != nil {
		t.Fatal(err)
	}
	f.until("old engine draining", func() bool { return m.stopped(child) != nil })
	if err := m.exit(child, 143, nil); err != nil && code(err) != contract.CodeRequestStale {
		t.Fatal(err)
	}
	f.until("new engine running", m.runsAny(next))
	if f.job(batch.ID).Attempt != 0 {
		t.Fatal("batch took the resize gap")
	}
}

func TestReplicaAdmission(t *testing.T) {
	t.Parallel()
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	const path = "/api/jobs/replicas"
	s := replicaSpec("pool")
	prod := f.submit(xpuJob("prod", "production", ""))
	f.until("production holds one card", m.runsAny(prod.ID))
	f.step()
	preview := func() int {
		t.Helper()
		seq := f.node.Queue.EventSequence()
		status, body := f.call("POST", "/api/resolve?replica_preview=1", contract.ReplicaPreviewRequest{Sets: []contract.Spec{s}})
		var out contract.ReplicaPreview
		if status != 200 || json.Unmarshal(body, &out) != nil || len(out.Sets) != 1 || len(out.Sets[0]) != 2 ||
			out.Sequence != seq || f.node.Queue.EventSequence() != seq {
			t.Fatalf("expected a read-only preview, got %d %s", status, body)
		}
		ready := 0
		for _, piece := range out.Sets[0] {
			if piece.Ready {
				ready++
			}
		}
		return ready
	}
	if n := preview(); n != 1 {
		t.Fatalf("preview with production on one card: %d ready", n)
	}
	status, body := f.call("POST", path, s)
	var refusal contract.APIError
	if status != 409 || json.Unmarshal(body, &refusal) != nil || refusal.Code != "model_not_loaded" ||
		strings.Contains(string(body), `"available":`) || strings.Contains(string(body), "replicas") || !strings.Contains(refusal.Message, "production") {
		t.Fatalf("capacity response %d %s", status, body)
	}
	view, err := f.node.Queue.View(f.ctx)
	if err != nil || len(view.Jobs) != 1 || m.stopped(prod.ID) != nil {
		t.Fatalf("refused request changed the fleet: %d jobs, %v", len(view.Jobs), err)
	}
	if err := m.exit(prod.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.step()
	if n := preview(); n != 2 {
		t.Fatalf("preview after release: %d ready", n)
	}
	submit := func() contract.Job {
		status, body := f.call("POST", path, s)
		var j contract.Job
		if status != 200 || json.Unmarshal(body, &j) != nil || j.FanOut == nil || len(j.FanOut.Children) != 2 {
			t.Fatalf("submit %d %s", status, body)
		}
		return j
	}
	parent := submit()
	replicas := func() []contract.ReplicaDevice {
		t.Helper()
		status, body := f.call("GET", "/api/status", nil)
		var fleetStatus contract.CompactStatus
		if status != 200 || json.Unmarshal(body, &fleetStatus) != nil || len(fleetStatus.Replicas) != 2 {
			t.Fatalf("missing device status: %d %+v", status, fleetStatus.Replicas)
		}
		return fleetStatus.Replicas
	}
	for _, row := range replicas() {
		if row.Starting != 1 || row.Running != 0 || row.Reason != "" {
			t.Fatalf("immediately after admission: %+v", row)
		}
	}
	first, second := parent.FanOut.Children[0], parent.FanOut.Children[1]
	both := func() bool { return m.runs(first) && m.runs(second) }
	f.until("both replicas start", both)
	f.step()
	f.restart()
	m.checkin()
	if submit().ID != parent.ID {
		t.Fatal("lost binding on restart")
	}
	if code, _ := f.call("POST", "/api/jobs", s); code != 409 {
		t.Fatal("ordinary submit adopted a replica key")
	}
	incoming := f.submit(xpuJob("incoming", "production", ""))
	f.until("one replica drains", func() bool { return m.stopped(first) != nil || m.stopped(second) != nil })
	victim := first
	if m.stopped(second) != nil {
		victim = second
	}
	if d := m.stopped(victim); d.Cause != contract.StopPreempt || d.Grace <= 0 || m.runs(incoming.ID) {
		t.Fatalf("preemption before release: %+v", d)
	}
	device := m.attempt(victim).launch.Devices[0]
	for _, row := range replicas() {
		if row.Device == device && row.Draining != 1 {
			t.Fatalf("before release: %+v", row)
		}
	}
	if err := m.exit(victim, 143, nil); err != nil {
		t.Fatal(err)
	}
	for _, row := range replicas() {
		if row.Device == device && (row.Draining+row.Starting+row.Running != 0 || row.Reason == "") {
			t.Fatalf("immediately after release: %+v", row)
		}
	}
	f.until("production starts", m.runsAny(incoming.ID))
	f.step()
	f.tick()
	for _, row := range replicas() {
		if row.Parent != parent.ID || row.Machine != m.id {
			t.Fatalf("wrong replica identity: %+v", row)
		}
		if row.Device == m.attempt(incoming.ID).launch.Devices[0] {
			if row.Running != 0 || !strings.Contains(row.Reason, "production") {
				t.Fatalf("empty card: %+v", row)
			}
		} else if row.Running != 1 || row.Reason != "" {
			t.Fatalf("remaining replica: %+v", row)
		}
	}
	if err := m.exit(incoming.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("resident returns", both)
	if j := f.job(victim); j.Attempt != 2 || j.Losses != 0 || j.InfrastructureRetries != 0 {
		t.Fatalf("return attempt %d, losses %d, retries %d", j.Attempt, j.Losses, j.InfrastructureRetries)
	}
}

func TestQualifiedReplicaSharingAcrossRestart(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	s := replicaSpec("bound")
	s.FanOut.Pieces = s.FanOut.Pieces[:1]
	s.Needs.GPU = &contract.GPUSelection{Devices: []string{"xpu:0"}}
	s.RequirementReasons = map[string]string{"device": "architecture: measured card"}
	s.ExclusiveDevice, s.ReplicaDrainSeconds = true, 1800
	row := contract.PlacementTime{Machine: m.id, Inventory: "fp-" + m.id, Device: "xpu:0",
		Fingerprint: xpuHost.devices[0].Fingerprint, LowUS: 10, HighUS: 20}
	peer := row
	peer.HostPeers, peer.HighUS = 1, 40
	for _, change := range []func(*contract.PlacementTime){
		func(r *contract.PlacementTime) { r.HostPeers = 2 },
		func(r *contract.PlacementTime) { r.DevicePeers = 1 },
		func(r *contract.PlacementTime) { r.Fingerprint = "other" },
	} {
		bad := peer
		change(&bad)
		s.PlacementCost = &contract.PlacementCost{Version: 2, Rows: []contract.PlacementTime{row, bad}}
		if status, body := f.call("POST", "/api/jobs/replicas/queue", s); status != 400 {
			t.Fatalf("invalid sharing grid: %d %s", status, body)
		}
	}
	s.PlacementCost = &contract.PlacementCost{Version: 2, Rows: []contract.PlacementTime{row, peer}}
	child := queueReplica(t, f, s).FanOut.Children[0]
	f.until("qualified load", m.runsAny(child))
	if reply := f.job(child); reply.ReplicaHostLimit != 2 || reply.Spec.PlacementCost != nil {
		t.Fatal("public reply must confirm only the enforced limit")
	}
	cpu := f.submit(sized(command("cpu"), 1))
	f.until("first host peer", m.runsAny(cpu.ID))
	f.restart()
	other := f.submit(sized(command("other"), 1))
	f.step()
	if m.runs(other.ID) || !m.runs(child) || !m.runs(cpu.ID) {
		t.Fatal("lost a live sharing commitment on restart")
	}
	if err := m.exit(cpu.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("next peer after release", m.runsAny(other.ID))
	if !m.runs(child) || f.job(child).Attempt != 1 {
		t.Fatal("unnecessarily replaced the resident")
	}
	// Production can still reclaim over the sharing limit, but only
	// after the resident's actual release.
	head := f.submit(sized(class(command("production"), "production"), 1))
	f.until("production requests drain", func() bool { return m.stopped(child) != nil })
	if m.runs(head.ID) {
		t.Fatal("counted a draining replica as released")
	}
	if err := m.exit(child, 143, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production after drain", m.runsAny(head.ID))
}

func TestReplicaAdmissionRepricesAfterPreview(t *testing.T) {
	t.Parallel()
	for _, layout := range []string{"one host", "two hosts"} {
		for _, path := range []string{"/api/jobs/replicas", "/api/jobs/replicas/queue"} {
			t.Run(layout+path, func(t *testing.T) {
				host := xpuHost
				if layout == "two hosts" {
					host.devices = host.devices[:1]
				}
				f := newFleet(t, host)
				first := f.machine("xpu-a")
				second := first
				if layout == "two hosts" {
					host.devices = xpuHost.devices[1:]
					second = f.join(host, "xpu-b")
				}
				s := replicaSpec("priced")
				s.FanOut.Pieces = s.FanOut.Pieces[:1]
				s.Needs.MemoryGB = 6 // fits alongside the competitor on either card
				s.PlacementCost = &contract.PlacementCost{Version: 1}
				for i, device := range xpuHost.devices {
					m := first
					if i == 1 {
						m = second
					}
					for peers := 0; peers <= 1; peers++ {
						// 256,000 prompt tokens at 500/s solo or 250/s shared.
						us := int64(512_000_000 * (1 + peers))
						row := contract.PlacementTime{Machine: m.id, Inventory: "fp-" + m.id, Device: device.ID,
							Fingerprint: device.Fingerprint, HostPeers: peers, DevicePeers: peers, LowUS: us, HighUS: us}
						if first == second {
							row.HostPeers = 1
						}
						s.PlacementCost.Rows = append(s.PlacementCost.Rows, row)
					}
				}
				busy := f.submit(xpuJob("first", "experiment", "xpu:0"))
				f.until("first card busy", first.runsAny(busy.ID))
				f.step()
				request := contract.ReplicaPreviewRequest{Sets: []contract.Spec{s}, Queued: path == "/api/jobs/replicas/queue"}
				status, body := f.call("POST", "/api/resolve?replica_preview=1", request)
				var preview contract.ReplicaPreview
				if status != 200 || json.Unmarshal(body, &preview) != nil || len(preview.Sets) != 1 || len(preview.Sets[0]) != 1 {
					t.Fatalf("preview %d %s", status, body)
				}
				q := preview.Sets[0][0]
				if !q.Ready || q.Machine != second.id || len(q.Devices) != 1 || q.Devices[0] != "xpu:1" ||
					q.Service == nil || q.Service.LowUS != 512_000_000 {
					t.Fatalf("wrong forecast: %s", body)
				}
				if err := first.exit(busy.ID, 0, nil); err != nil {
					t.Fatal(err)
				}
				busy = f.submit(xpuJob("second", "experiment", "xpu:1"))
				f.until("second card busy", second.runsAny(busy.ID))
				f.step()
				status, body = f.call("POST", path, s)
				var parent contract.Job
				if status != 200 || json.Unmarshal(body, &parent) != nil || parent.FanOut == nil {
					t.Fatalf("submit %d %s", status, body)
				}
				child := parent.FanOut.Children[0]
				f.until("repriced grant", first.runsAny(child))
				if cards := first.attempt(child).launch.Devices; len(cards) != 1 || cards[0] != "xpu:0" || !second.runs(busy.ID) {
					t.Fatalf("expected the newly idle card, got %v", cards)
				}
			})
		}
	}
}

func TestReplicaAdmissionUsesLearnedPeak(t *testing.T) {
	t.Parallel()
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	seed := replicaSpec("seed")
	seed.FanOut = nil
	first := f.submit(seed)
	f.until("first run starts", m.runsAny(first.ID))
	a := m.attempt(first.ID)
	if err := f.c.Complete(f.ctx, contract.AttemptResult{
		Ref: a.ref, Machine: m.id, Session: m.session, StartedAt: a.began,
		Released: true, Success: true, Outcome: contract.OutcomeAccepted, Outputs: contract.FileManifest{},
		Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 4 * gib, Clean: true}, "card": {Bytes: 8 * gib, Clean: true}},
	}); err != nil {
		t.Fatal(err)
	}
	a.phase = contract.PhaseExited
	s := replicaSpec("pool")
	s.Needs.MemoryGB = 32 // Larger than either card, but superseded by the measurement.
	status, body := f.call("POST", "/api/jobs/replicas", s)
	var parent contract.Job
	if status != 200 || json.Unmarshal(body, &parent) != nil || parent.FanOut == nil || len(parent.FanOut.Children) != 2 {
		t.Fatalf("submit %d %s", status, body)
	}
	for _, id := range parent.FanOut.Children {
		f.until("measured replica starts", m.runsAny(id))
		l := m.attempt(id).launch
		if len(l.Devices) != 1 || l.Expected[l.Devices[0]] != 8*gib {
			t.Fatalf("replica devices %v, charges %v", l.Devices, l.Expected)
		}
	}
}

func TestReplicaRefusalDiscardsStop(t *testing.T) {
	t.Parallel()
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	batch := xpuJob("holder", "experiment", "")
	batch.Preemptible = true
	holder := f.submit(batch)
	f.until("experiment holds one card", m.runsAny(holder.ID))
	f.step()
	s := replicaSpec("pool")
	status, body := f.call("POST", "/api/jobs/replicas", s)
	var refusal contract.APIError
	if status != 409 || json.Unmarshal(body, &refusal) != nil || refusal.Code != "model_not_loaded" ||
		strings.Contains(string(body), `"available":`) || strings.Contains(string(body), "replicas") {
		t.Fatalf("capacity response %d %s", status, body)
	}
	f.step()
	if m.stopped(holder.ID) != nil || f.state(holder.ID) != contract.StateRunning {
		t.Fatal("refused replicas displaced the experiment")
	}
	// The same fan-out with normal queued admission needs to stop the holder.
	f.submit(s)
	f.until("normal placement preempts the experiment", func() bool { return m.stopped(holder.ID) != nil })
}

func TestReplicaAdmissionReclaimsResumableWork(t *testing.T) {
	t.Parallel()
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	a := f.submit(resumable(xpuJob("train-a", "experiment", "")))
	b := f.submit(resumable(xpuJob("train-b", "experiment", "")))
	f.until("both cards busy", func() bool { return m.runs(a.ID) && m.runs(b.ID) })
	f.step()
	const path = "/api/jobs/replicas"
	s := replicaSpec("reclaim")
	s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: "third"})
	status, body := f.call("POST", path, s)
	var refusal contract.APIError
	if status != 409 || json.Unmarshal(body, &refusal) != nil || refusal.Code != "model_not_loaded" ||
		strings.Contains(string(body), `"available":`) || strings.Contains(string(body), "replicas") {
		t.Fatalf("capacity response %d %s", status, body)
	}
	f.step()
	if m.stopped(a.ID) != nil || m.stopped(b.ID) != nil {
		t.Fatal("a refused set ordered saves")
	}
	s.FanOut.Pieces = s.FanOut.Pieces[:2]
	status, body = f.call("POST", path, s)
	var parent contract.Job
	if status != 200 || json.Unmarshal(body, &parent) != nil || parent.FanOut == nil || len(parent.FanOut.Children) != 2 {
		t.Fatalf("admission %d %s", status, body)
	}
	if code, reply := f.call("POST", path, replicaSpec("competing")); code != 409 {
		t.Fatalf("double-booked releasing cards: %d %s", code, reply)
	}
	f.until("save orders", func() bool { return m.stopped(a.ID) != nil && m.stopped(b.ID) != nil })
	for _, id := range parent.FanOut.Children {
		if f.state(id) != contract.StateQueued || m.runs(id) {
			t.Fatal("granted before the previous owner released")
		}
	}
	for _, id := range []string{a.ID, b.ID} {
		if d := m.stopped(id); !d.Save || d.Cause != contract.StopPreempt || d.Grace <= 0 {
			t.Fatalf("expected interactive save: %+v", d)
		}
		if ack, err := m.save(id, 1, "state"); err != nil || !ack.Accepted {
			t.Fatalf("save %+v: %v", ack, err)
		}
		if err := m.exit(id, 143, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range parent.FanOut.Children {
		f.until("replica takes released card", m.runsAny(id))
	}
	for _, id := range parent.FanOut.Children {
		if err := m.exit(id, 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{a.ID, b.ID} {
		f.until("experiment resumes", m.runsAny(id))
		if l := m.attempt(id).launch; l.Resume == nil || l.Resume.Generation != 1 {
			t.Fatalf("lost checkpoint: %+v", l.Resume)
		}
	}
}

func TestReplicaAdmissionConcurrent(t *testing.T) {
	t.Parallel()
	f := newFleet(t, xpuHost)
	outcomes := make(chan error, 2)
	for _, key := range []string{"a", "b"} {
		go func() {
			_, err := f.node.Queue.Submit(f.ctx, contract.SubmitRequest{Spec: replicaSpec(key), Replicas: true})
			outcomes <- err
		}()
	}
	var granted int
	for range 2 {
		err := <-outcomes
		if err == nil {
			granted++
			continue
		}
		var refusal *contract.APIError
		if !errors.As(err, &refusal) || refusal.Code != "model_not_loaded" {
			t.Errorf("unexpected admission refusal: %v", err)
		}
	}
	if granted != 1 {
		t.Fatalf("%d grants for two competing pools", granted)
	}
}

func TestReplicaAdmissionBetweenReleaseAndSample(t *testing.T) {
	t.Parallel()
	single := xpuHost
	single.devices = single.devices[:1]
	f := newFleet(t, single)
	first := f.machine("xpu-a")
	single.devices = xpuHost.devices[1:]
	second := f.join(single, "xpu-b")

	saving := f.submit(resumable(xpuJob("saving", "experiment", "xpu:0")))
	other := f.submit(xpuJob("nonresumable", "experiment", "xpu:1"))
	f.until("both running", func() bool { return first.runs(saving.ID) && second.runs(other.ID) })
	f.step()
	s := replicaSpec("single")
	s.FanOut.Pieces = s.FanOut.Pieces[:1]
	status, body := f.call("POST", "/api/jobs/replicas", s)
	if status != 200 {
		t.Fatalf("admission %d %s", status, body)
	}
	f.until("save ordered", func() bool { return first.stopped(saving.ID) != nil })
	if !first.stopped(saving.ID).Save || second.stopped(other.ID) != nil {
		t.Fatal("unexpected admission stop")
	}
	if ack, err := first.save(saving.ID, 1, "state"); err != nil || !ack.Accepted {
		t.Fatalf("save %+v: %v", ack, err)
	}
	if err := first.exit(saving.ID, 143, nil); err != nil {
		t.Fatal(err)
	}
	f.tick()
	second.checkin()
	if extra := second.stopped(other.ID); extra != nil {
		t.Fatalf("replica stopped nonresumable experiment between release and next sample: %+v", extra)
	}
}

// Each independently measured engine needs its own accepted attempt. A
// memory failure on the shared device must remain visible after handback.
func TestReplicaEvalSharesCardAndKeepsSeparateOutcomes(t *testing.T) {
	t.Parallel()
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	spec := xpuJob("measure", "eval", "xpu:0")
	spec.Needs.MemoryGB, spec.Preemptible = 6, true
	first := f.submit(keyed(spec, "first-engine"))
	second := f.submit(keyed(spec, "second-engine"))
	f.until("independent engines admitted", func() bool { return m.runs(first.ID) && m.runs(second.ID) })
	a, b := m.attempt(first.ID), m.attempt(second.ID)
	if a.ref == b.ref || a.launch.Devices[0] != b.launch.Devices[0] {
		t.Fatal("expected two independent launches on one card")
	}
	if err := m.exit(first.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Complete(f.ctx, contract.AttemptResult{
		Ref: b.ref, Machine: m.id, Session: m.session, StartedAt: b.began, Released: true,
		Outcome: contract.OutcomeJobFault,
		Cause:   &contract.Cause{Operation: "memory", Class: "job", Code: "memory_killed"},
		Peaks:   map[string]contract.PoolPeak{"ram": {Bytes: 10 * gib, Expected: 8 * gib, Killed: true}},
	}); err != nil {
		t.Fatal(err)
	}
	ok, killed := f.job(first.ID), f.job(second.ID)
	if ok.State != contract.StateSucceeded || !ok.ReleaseConfirmed || killed.State != contract.StateFailed ||
		!killed.ReleaseConfirmed || killed.ExecutionCause == nil || killed.ExecutionCause.Code != "memory_killed" {
		t.Fatalf("eval outcomes: %s, %s (%+v)", ok.State, killed.State, killed.ExecutionCause)
	}
}

// Preempted work may never finish, so a job that outgrew its declaration
// was charged too little on every attempt.
func TestStoppedRunsRaiseDeclaredMemory(t *testing.T) {
	t.Parallel()
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	batch := xpuJob("batch", "experiment", "xpu:1")
	batch.Preemptible = true
	id := f.submit(batch).ID
	for _, used := range []uint64{12 * gib, gib} {
		f.until("batch running", m.runsAny(id))
		m.attempt(id).foot = used
		f.step()
		incoming := f.submit(xpuJob("incoming", "production", "xpu:1")).ID
		f.until("batch gives way", func() bool { return m.stopped(id) != nil })
		if err := m.exit(id, 143, nil); err != nil {
			t.Fatal(err)
		}
		f.until("production running", m.runsAny(incoming))
		if err := m.exit(incoming, 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	f.until("batch running again", m.runsAny(id))
	if got := m.attempt(id).launch.Expected["ram"]; got != 12*gib {
		t.Fatalf("interrupted batch charged %d GiB, want its largest measured 12", got/gib)
	}

	// An engine that became ready, served nothing and was released has not
	// shown what it needs with its turns running.
	s := replicaSpec("first")
	s.FanOut.Pieces = s.FanOut.Pieces[:1]
	s.ReplicaDrainSeconds = 1800
	first := queueReplica(t, f, s).FanOut.Children[0]
	f.until("engine starts", m.runsAny(first))
	declared := m.attempt(first).launch.Expected["ram"]
	m.attempt(first).foot = declared / 2
	f.step()
	if _, err := f.c.Cancel(f.ctx, first); err != nil {
		t.Fatal(err)
	}
	f.until("engine released", func() bool { return m.stopped(first) != nil })
	if err := m.exit(first, 143, nil); err != nil {
		t.Fatal(err)
	}
	s.SubmissionKey = "second"
	second := queueReplica(t, f, s).FanOut.Children[0]
	f.until("engine starts again", m.runsAny(second))
	if got := m.attempt(second).launch.Expected["ram"]; got != declared {
		t.Fatalf("engine that served nothing lowered its charge from %d to %d MiB", declared>>20, got>>20)
	}
}
