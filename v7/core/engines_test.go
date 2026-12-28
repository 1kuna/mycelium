package core

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/store"
)

// A start whose reply was lost never ran, because the worker's complete
// ledger omits it. When it can no longer be sent again, the job must be
// placed afresh.
func TestLostStartIsPlacedAgain(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"worker off", "upgrade"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			e := newEnv(t)
			upgraded := false
			e.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
				vs, err := cpuVariants(s, x)
				if upgraded { // the granted variant's place now holds another
					gpu := vs[0]
					gpu.Target.Platform, gpu.Cards = "cuda", 1
					vs = []contract.Variant{gpu, vs[0]}
				}
				return vs, err
			}
			r := newRig(t, e)
			w := r.station("worker")
			w.report(t)
			j := r.queue(t, spec("x"))
			r.plan(t)
			lost := w.start(t)
			if change == "upgrade" {
				upgraded = true
				r.restart(t)
			} else {
				_, err := r.SetHostOff(ctx, contract.HostOff{Machine: w.Machine, Off: true, Reason: "test"})
				must(t, err)
			}
			w.idle(t)
			if change == "worker off" {
				_, err := r.SetHostOff(ctx, contract.HostOff{Machine: w.Machine})
				must(t, err)
			}
			w.idle(t)
			r.plan(t)
			if again := w.start(t); again.Job != j.ID || again.Attempt != lost.Attempt+1 {
				t.Fatalf("after losing %v, started %v", lost, again)
			}
			if got := r.read(t, j.ID); got.Losses != 0 || got.InfrastructureRetries != 0 {
				t.Fatalf("charged losses=%d retries=%d", got.Losses, got.InfrastructureRetries)
			}
		})
	}
}

func TestTransientLaunchRetries(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"sole route", "eligible peer", "lost after refusal", "policy changes before retry"} {
		t.Run(scenario, func(t *testing.T) {
			testTransientLaunch(t, liveRig(t), scenario)
		})
	}
}

func testTransientLaunch(t *testing.T, r *rig, scenario string) {
	ctx := t.Context()
	w, peer := r.station("worker"), r.station("peer")
	w.report(t)
	s := spec("train")
	if scenario == "policy changes before retry" {
		s.Class = "deadline"
		s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
		s.SharedInputs = map[string]contract.SharedInput{"data": {SHA256: ref(1).SHA256, SizeBytes: ref(1).SizeBytes}}
		r.blobs.add(ref(1))
	}
	job := r.queue(t, s)
	r.plan(t)
	first := w.start(t)
	if scenario != "sole route" {
		peer.report(t)
	}
	if scenario == "policy changes before retry" {
		_, err := r.SetPolicy(ctx, []byte(classMachinePolicy), 0)
		must(t, err)
	}
	cause := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseLaunchBusy, Reason: "the worker could not acquire a file or process resource during launch: too many open files"}
	exited := contract.AttemptReport{Ref: first, Phase: contract.PhaseExited}
	w.report(t, exited)
	w.finish(t, contract.AttemptResult{Ref: first, Outcome: contract.OutcomeHostFault, Cause: cause})
	must(t, r.Tick(ctx))
	// No replacement before the exact release.
	if pending := w.idle(t, exited); scenario == "policy changes before retry" && pending.Prefetch != "" {
		t.Fatalf("excluded custodian received prefetch %q", pending.Prefetch)
	}
	if scenario != "sole route" {
		peer.idle(t)
	}
	if scenario == "lost after refusal" {
		// The failed launch never ran. After formal machine loss a peer
		// can retry, but the original ledger still owes cleanup.
		r.clock.Advance(machineLossGrace)
		peer.report(t)
		must(t, r.Tick(ctx))
		if retry := peer.start(t); retry.Job != job.ID || retry.Attempt != 2 {
			t.Fatalf("peer retry after loss: %+v", retry)
		}
		view, err := r.View(ctx)
		must(t, err)
		i := slices.IndexFunc(view.Machines, func(m contract.MachineView) bool { return m.ID == w.Machine })
		if i == -1 || !slices.ContainsFunc(view.Machines[i].Running, func(a contract.RunningAttempt) bool { return a.Ref == first }) {
			t.Fatalf("lost worker's original reservation %v is missing", first)
		}
		return
	}
	released := contract.AttemptReport{Ref: first, Phase: contract.PhaseReleased}
	ack := w.report(t, released)
	replayed := w.send(t)
	if !slices.Equal(ack.ReleaseAcks, []contract.AttemptRef{first}) || !slices.Equal(replayed.ReleaseAcks, ack.ReleaseAcks) ||
		find(replayed, contract.ActStart) != nil {
		t.Fatalf("lost release reply changed custody: original %+v, replay %+v", ack, replayed)
	}
	// The release frees the retry even when the periodic plan is still a
	// full interval away.
	must(t, r.Tick(ctx))
	candidate := w
	if scenario == "eligible peer" || scenario == "policy changes before retry" {
		candidate = peer
		w.idle(t)
	}
	second := candidate.start(t)
	if second.Job != job.ID || second.Attempt != first.Attempt+1 {
		t.Fatalf("unexpected retry on %s: %+v", candidate.Machine, second)
	}
	candidate.finish(t, contract.AttemptResult{Ref: second, Success: true, Released: true})
	// The next heartbeat can overtake the HTTP response to Complete.
	ack = candidate.report(t, contract.AttemptReport{Ref: second, Phase: contract.PhaseExited})
	if d := find(ack, contract.ActRelease); d == nil || d.Ref != second || !d.ResultAccepted || len(ack.Stale) != 0 {
		t.Fatalf("lost result acknowledgement for the retry: %+v", ack)
	}
	if got := r.read(t, job.ID); got.State != contract.StateSucceeded || got.Starts != 1 || got.InfrastructureRetries != 0 {
		t.Fatalf("unexpected completion: %+v", got)
	}
	history, err := r.CapacityHistory(t0, r.clock.Now())
	must(t, err)
	count := 0
	for _, row := range history {
		if row.Machine == w.Machine && row.Job == job.ID && row.Cause == contract.CauseLaunchBusy && row.Refusal == cause.Reason {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected one worker launch diagnosis, got %d", count)
	}
}

// Machine loss is judged from when the listener opened, not from the last
// contact before the restart.
func TestRestartGrace(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"adoption", "silent worker"} {
		t.Run(scenario, func(t *testing.T) {
			testRestartGrace(t, liveRig(t), scenario == "adoption")
		})
	}
}

func testRestartGrace(t *testing.T, r *rig, adopt bool) {
	ctx := t.Context()
	w := r.station("original")
	w.report(t)
	job := r.queue(t, spec("train"))
	r.plan(t)
	first := w.start(t)
	proof := running(first)
	proof.LiveTree = true
	w.report(t, proof)

	r.restart(t)
	r.clock.Advance(machineLossGrace) // no check-ins while the listener opens
	r.Queue.(interface{ StartServing() }).StartServing()
	r.clock.Advance(machineLossGrace - time.Second)
	peer := r.station("peer")
	peer.report(t)
	must(t, r.Tick(ctx))
	peer.idle(t)

	if !adopt {
		r.clock.Advance(time.Second)
		peer.report(t)
		must(t, r.Tick(ctx))
		if second := peer.start(t); second.Job != job.ID || second.Attempt != 2 {
			t.Fatalf("expected replacement at the end of grace, got %+v", second)
		}
		return
	}
	heir := r.station("original")
	heir.Session, heir.PreviousSession = "new-session", w.Session
	heir.report(t, proof)
	for _, reply := range []contract.CheckinReply{heir.send(t), heir.send(t)} {
		if len(reply.Stale) != 0 || find(reply, contract.ActStart) != nil || find(reply, contract.ActStop) != nil {
			t.Fatalf("adoption check-in changed custody: %+v", reply)
		}
	}
	if got := r.read(t, job.ID); got.State != contract.StateRunning || got.Attempt != first.Attempt || got.Starts != 1 || got.Losses != 0 || got.Session != heir.Session {
		t.Fatalf("adoption did not preserve the original start: %+v", got)
	}
}

// Device observations must survive restart. The same work can then use the
// second card instead of packing the first.
func TestLearnsDeviceOverlap(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	w := r.station("worker")
	w.Inventory.Kind.Platforms = []string{"cpu", "cuda"}
	w.Inventory.Kind.MemoryLayout = "discrete"
	for _, id := range []string{"cuda:0", "cuda:1"} {
		w.Inventory.Devices = append(w.Inventory.Devices, contract.Device{ID: id, Platform: "cuda", Fingerprint: "same-model", MemoryBytes: 16 << 30})
		w.Sample.Pools = append(w.Sample.Pools, contract.Pool{Name: id, CapacityBytes: 16 << 30, FreeBytes: 16 << 30})
	}
	inventory := w.Inventory
	w.report(t)
	s := spec("projection")
	s.Needs.Platform.Required = []string{"cuda"}
	s.Needs.CPUCores, s.Needs.MemoryGB, s.Needs.HostMemoryGB = 1, 4, 1
	var last string
	for i := range 8 {
		r.queue(t, s)
		r.plan(t)
		ref := w.start(t)
		overlap, duration := time.Duration(0), 8*time.Second
		if i%2 == 1 {
			overlap, duration = 30*time.Second, 32*time.Second
		}
		exit := 0
		last = ref.Job
		w.finish(t, contract.AttemptResult{Ref: ref, Released: true,
			Success: true, ExitCode: &exit, Run: duration, DeviceOverlap: &overlap,
			Setup: 1500 * time.Millisecond, Staging: time.Second, StagedBytes: 42,
			Disk: &contract.DiskUse{ReadBytes: 7, WriteBytes: 9}, Beside: &contract.Load{Cores: 3}, CPU: &contract.CPUUse{Seconds: 5, WaitedSeconds: 2},
		})
	}
	r.restart(t)
	job := r.read(t, last)
	if job.WorkerStartedAt == nil || !job.WorkerStartedAt.Equal(r.clock.Now()) {
		t.Fatalf("result-only start after restart: %v", job.WorkerStartedAt)
	}
	want := contract.WorkerSetup{StagingSeconds: 1, PreparationSeconds: 0.5, StagedBytes: 42}
	if got := job.WorkerSetup; got == nil || *got != want {
		t.Fatalf("worker setup after restart: %+v, want %+v", got, want)
	}
	if o := r.lastObs(); o.DeviceOverlap == nil || *o.DeviceOverlap != 30*time.Second {
		t.Fatalf("measured overlap after restart: %v", o.DeviceOverlap)
	}
	if job.Disk.Bytes() != 16 || job.Beside == nil || job.Beside.Cores != 3 || job.CPU == nil || *job.CPU != (contract.CPUUse{Seconds: 5, WaitedSeconds: 2}) {
		t.Fatalf("lost contention evidence after restart: %+v, %+v, %+v", job.Disk, job.Beside, job.CPU)
	}
	w.Inventory = inventory
	w.report(t)
	r.queue(t, s)
	r.queue(t, s)
	r.plan(t)
	view, err := r.View(t.Context())
	must(t, err)
	starts := view.Plan.Starts
	if len(starts) != 2 || len(starts[0].Devices) != 1 || len(starts[1].Devices) != 1 || starts[0].Devices[0] == starts[1].Devices[0] {
		t.Fatalf("lost device evidence after restart: %+v", starts)
	}
}

// Price the producer's accepted cache receipt before either worker sends
// another inventory. A cold tie would select the alphabetically first peer.
func TestProducerLocality(t *testing.T) {
	t.Parallel()
	for _, gather := range []bool{false, true} {
		t.Run(fmt.Sprintf("gather=%t", gather), func(t *testing.T) {
			r := liveRig(t)
			r.station("alternate").report(t)
			w := r.station("worker")
			w.report(t)
			produce := spec("produce")
			produce.AllowedMachines = []string{w.Machine}
			produce.Outputs = map[string]string{"out": "out"}
			source := "out"
			if gather {
				produce.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "part"}}}
				source = "part/out"
			}
			parent := r.queue(t, produce)
			consume := spec("consume")
			consume.After = &contract.PieceDependency{Job: parent.ID, Outputs: map[string]string{"in": source}}
			child := r.queue(t, consume)
			r.plan(t)
			producer := w.start(t)
			if want := parent.ID; gather && producer.Job != parent.FanOut.Children[0] || !gather && producer.Job != want {
				t.Fatalf("started %v, want the producer", producer)
			}
			output := ref(123)
			r.blobs.add(output)
			code := 0
			w.finish(t, contract.AttemptResult{Ref: producer, Released: true, Success: true, ExitCode: &code,
				Outputs: contract.FileManifest{"out": output}, OutputsCached: true})
			r.plan(t)
			if got := r.read(t, child.ID); got.Machine != w.Machine {
				t.Fatalf("placed the child on %q before inventory, want its producer", got.Machine)
			}
		})
	}
}

// A worker that contains processes in a cgroup is charged a job's own RAM
// limit. Elsewhere nothing holds the job to it, so it is charged a guess: the
// memory that comes with its cores. Losing the containment takes the promise
// back before anything starts.
func TestColdRAMAdmissionWithKernelLimit(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	for _, tc := range []struct {
		name           string
		capped, revoke bool
		starts         int
		charge, limit  uint64
	}{
		{name: "contained", capped: true, starts: 2, charge: 6 * gib, limit: 6 * gib},
		{name: "containment withdrawn", capped: true, revoke: true, starts: 2, charge: 6 * gib, limit: 6 * gib},
		{name: "uncontained", starts: 3, charge: 4 * gib, limit: 6 * gib},
		{name: "uncapped", capped: true, starts: 3, charge: 4 * gib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := liveRig(t)
			w := r.station("worker")
			w.SetupPermits = 4 // leave a third setup available so RAM is the bottleneck
			w.Inventory.Kind.MemoryLayout = "discrete"
			if tc.capped {
				w.Inventory.Containment = "cgroup-v2"
			}
			// The owner reserve leaves 16 GiB and the sample has eight CPUs.
			w.Sample.Pools[0].ReserveBytes = 8 * gib
			w.Sample.Pools[0].FreeBytes = 24 * gib
			inventory := *w.Inventory
			w.report(t)
			for _, name := range []string{"first", "second", "third"} {
				s := spec(name)
				s.Class, s.Isolation, s.Needs.CPUCores = "production", "sandboxed", 2
				if tc.limit > 0 {
					limit := float64(tc.limit) / gib
					s.MemoryLimitGB = &limit
				}
				r.queue(t, s)
			}
			r.plan(t)
			view, err := r.View(t.Context())
			must(t, err)
			p := view.Plan
			if len(p.Starts) != tc.starts {
				t.Fatalf("got %d starts, want %d: %+v; reasons: %+v", len(p.Starts), tc.starts, p.Starts, p.Reasons)
			}
			source := contract.MemoryGuess
			if tc.charge == 6*gib {
				source = contract.MemoryHardLimit
			}
			for _, s := range p.Starts {
				if s.Expected["ram"] != tc.charge || s.MemorySources["ram"] != source {
					t.Fatalf("RAM charge %d from %q, want %d from %q", s.Expected["ram"], s.MemorySources["ram"], tc.charge, source)
				}
			}
			if tc.starts == 2 && !slices.ContainsFunc(slices.Collect(maps.Values(p.Reasons)), func(r contract.Reason) bool {
				return r.Code == contract.ReasonWaitingForRoom && strings.Contains(r.Detail, "running attempts leave 4.0 GiB")
			}) {
				t.Fatalf("third job did not wait for the remaining 4 GiB: %+v", p.Reasons)
			}
			if tc.revoke {
				inventory.Containment = "none"
				w.Inventory = &inventory
				w.idle(t)
				for _, s := range p.Starts {
					page, err := r.Ledger(t.Context(), s.Job, 0, -1, 10)
					must(t, err)
					if !slices.ContainsFunc(page.Entries, func(e contract.LedgerEntry) bool { return strings.Contains(e.Reason, "RAM limit") }) {
						t.Fatalf("missing withdrawal reason: %+v", page.Entries)
					}
				}
				return
			}
			reply := w.report(t)
			starts := 0
			for _, d := range reply.Directives {
				if d.Action != contract.ActStart {
					continue
				}
				starts++
				if l := d.Launch; l.MemoryLimit != tc.limit || l.Expected["ram"] != tc.charge {
					t.Fatalf("launch cap %d, RAM charge %d", l.MemoryLimit, l.Expected["ram"])
				}
			}
			if starts != tc.starts {
				t.Fatalf("got %d starts, want %d", starts, tc.starts)
			}
		})
	}
}

// A worker reporting that its setup finished frees a permit, and the next
// job gets it without waiting for the periodic plan.
func TestFreedPermitStartsNextJob(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	w := r.station("worker")
	w.SetupPermits = 1
	w.report(t)
	for _, name := range []string{"first", "second"} {
		s := spec(name)
		s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
		r.queue(t, s)
	}
	r.plan(t)
	first := w.start(t)
	staging := contract.AttemptReport{Ref: first, Phase: contract.PhaseStaging}
	w.report(t, staging)
	r.react(t)
	w.idle(t, staging)
	w.report(t, running(first))
	r.react(t)
	if second := w.start(t, running(first)); second.Job == first.Job {
		t.Fatalf("started %v again", second)
	}
}

// An approved release reaches a worker in its check-in, or no worker ever
// upgrades (12-14: every worker stayed on the old build).
func TestCheckinNamesRelease(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	target := contract.ReleaseTarget{Version: "v7.0.1", URL: "https://releases.example/myce", SHA256: ref(2).SHA256}
	release, err := json.Marshal(contract.FleetRelease{Targets: map[string]contract.ReleaseTarget{"linux/amd64": target}})
	must(t, err)
	w := r.station("worker")
	w.report(t)
	must(t, r.SetSetting(t.Context(), contract.SettingRelease, release))
	for range 2 {
		if got := w.report(t).Release; got == nil || *got != target {
			t.Fatalf("release %+v, want %+v", got, target)
		}
		r.restart(t)
	}
}

// Request validation and commit must both price a build at the size a
// worker measured, not at the larger cold estimate.
func TestPipelineMeasuredStaging(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	stage := isolatedStagingSpec(t)
	variants, err := environment.Variants(stage, nil)
	must(t, err)
	measured := map[string]uint64{variants[0].Environment.ImageKey: 3 << 30}
	w := r.station("worker")
	w.Inventory.ResidentStages = true
	w.Inventory.WheelImages, w.Inventory.IsolatedEnvironmentBuilds = true, "ready"
	w.Sample.DiskAt = t0
	w.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true,
		TotalBytes: 48 << 30, FreeBytes: 48 << 30, RoomBytes: 8 << 30, LentBytes: 8 << 30}}
	w.SetupPermits = 1
	w.BuildStaging = measured
	w.report(t)
	r.queue(t, contract.Spec{Name: "measured", Project: "p", SubmissionKey: "measured",
		Pipeline: &contract.PipelineSpec{
			Stages: []contract.PipelineStage{{Name: "stage", Job: stage, Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}}},
			Tasks:  []contract.PipelineTask{{Key: "item"}},
		}})
}

// Reusing a registered name and version for other files is the caller's
// mistake, reported as a conflict.
func TestExtensionVersionConflict(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	_, err := r.AddExtension(t.Context(), demandBundle(1))
	must(t, err)
	changed := demandBundle(1)
	changed.Files["requirements.txt"] = []byte("# other\n")
	if _, err := r.AddExtension(t.Context(), changed); code(err) != "extension_version_conflict" {
		t.Fatalf("changed files under the same version: %v", err)
	}
}

// A piece that failed on infrastructure and kept a save can be resumed while
// its siblings run. Its failure no longer counts against the parent.
func TestResumeReopensAPiece(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	w := r.station("worker")
	w.report(t)
	s := spec("work")
	s.Resumable = true
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	parent := r.queue(t, s)
	lost := parent.FanOut.Children[0]
	r.q.mu.Lock()
	must(t, r.q.tx(func(tx *txn) error {
		j := tx.job(lost)
		j.Checkpoint = &store.Checkpoint{Generation: 1, Target: contract.ExecutionTarget{OS: inventory.Kind.OS, Arch: inventory.Kind.Arch, Platform: "cpu"}, Files: contract.FileManifest{"save": ref(1)}}
		r.q.finish(tx, j, contract.StateFailed, "infrastructure_retries_exhausted", "")
		return nil
	}))
	r.q.mu.Unlock()
	if got := r.read(t, parent.ID); got.State.Terminal() {
		t.Fatalf("the parent settled with a piece left: %s", got.State)
	}
	_, err := r.Resume(t.Context(), lost, contract.ResumeJobRequest{IfRevision: r.read(t, lost).PauseRevision})
	must(t, err)
	if again, err := r.Resume(t.Context(), lost, contract.ResumeJobRequest{}); err == nil {
		t.Fatalf("a repeat under the old revision was accepted: %+v", again.State)
	}
	for range 2 {
		r.plan(t)
		w.finish(t, contract.AttemptResult{Ref: w.start(t), Success: true})
		w.idle(t)
	}
	if got := r.read(t, parent.ID); got.State != contract.StateSucceeded {
		t.Fatalf("the parent is %s: %s", got.State, got.Reason)
	}
}

// A grant that counted on a ready environment is taken back when the worker
// no longer has it, and the job is charged nothing.
func TestGrantWithoutItsEnvironment(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1,
			Environment: &contract.EnvironmentRecipe{Key: "ordinary", ImageKey: "isolated"}}}, nil
	}
	r := newRig(t, e)
	w := r.station("worker")
	w.Inventory.WheelImages, w.Inventory.IsolatedEnvironmentBuilds = true, "ready"
	w.Ready = []string{"isolated"}
	w.report(t)
	j := r.queue(t, spec("x"))
	r.plan(t)
	if got := r.read(t, j.ID); got.Attempt != 1 {
		t.Fatalf("nothing was granted: %+v", got.State)
	}
	w.Ready = nil
	w.idle(t)
	if got := r.read(t, j.ID); got.State != contract.StateQueued || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("state %s, losses %d, retries %d", got.State, got.Losses, got.InfrastructureRetries)
	}
	w.Ready = []string{"isolated"}
	w.idle(t)
	r.plan(t)
	if ref := w.start(t); ref.Attempt != 2 {
		t.Fatalf("started %+v", ref)
	}
}

func TestSubmitRejectsUnrepresentableMemoryLimit(t *testing.T) {
	t.Parallel()
	for _, limit := range []float64{0.5 / (1 << 30), 1 << 34} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			e := newEnv(t)
			s := spec("true")
			s.MemoryLimitGB = &limit
			job, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s})
			if code(err) != contract.CodeRequestInvalid || !strings.Contains(err.Error(), "memory_limit_gb") {
				t.Fatalf("memory_limit_gb %g: submitted job %q with error %v", limit, job.ID, err)
			}
		})
	}
}
