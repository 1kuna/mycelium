package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/learn"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

type unpersistablePlan struct{ contract.Planner }

func TestStoreProductionActiveFollowsOfferedLocalAttempts(t *testing.T) {
	e := newEnv(t)
	q := e.q
	q.cfg.StoreHost = "local"
	at := e.clock.Now()
	for _, tc := range []struct {
		name    string
		attempt store.Attempt
		want    bool
	}{
		{"remote production", store.Attempt{Machine: "remote", Class: "production", Phase: contract.PhaseRunning}, false},
		{"local non-production", store.Attempt{Machine: "local", Class: "batch", Phase: contract.PhaseRunning}, false},
		{"unoffered production", store.Attempt{Machine: "local", Class: "production", Unsent: true}, false},
		{"preparing production", store.Attempt{Machine: "local", Class: "production", Phase: contract.PhasePreparing}, true},
		{"running production", store.Attempt{Machine: "local", Class: "production", Phase: contract.PhaseRunning}, true},
		{"exited production", store.Attempt{Machine: "local", Class: "production", Phase: contract.PhaseExited}, false},
		{"ended production", store.Attempt{Machine: "local", Class: "production", EndedAt: &at}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q.mu.Lock()
			q.attempts["attempt"] = &tc.attempt
			q.mu.Unlock()
			if got := q.StoreProductionActive(); got != tc.want {
				t.Fatalf("StoreProductionActive() = %v, want %v", got, tc.want)
			}
		})
	}
}

func (unpersistablePlan) Plan(s contract.Snapshot) contract.Plan {
	return contract.Plan{
		At: s.Now,
		Openings: map[string]*contract.Opening{
			s.Jobs[0].ID: {Cores: math.NaN()},
		},
	}
}

func TestBackgroundPlanReportsFailedCommit(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("true"))
	q := e.q
	q.wg.Wait()
	var logged bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logged)
	defer log.SetOutput(previous)

	q.mu.Lock()
	q.cfg.Planner = unpersistablePlan{q.cfg.Planner}
	q.kickLocked()
	q.mu.Unlock()
	q.wg.Wait()
	if !bytes.Contains(logged.Bytes(), []byte("queue: background planning failed:")) ||
		!bytes.Contains(logged.Bytes(), []byte("unsupported value: NaN")) {
		t.Fatalf("failed planning commit was not reported: %q", logged.String())
	}
}

func TestPortableReferencePlacement(t *testing.T) {
	t.Parallel()
	checkReferencePlacement(t, pour.New())
}

func checkReferencePlacement(t *testing.T, planner contract.Planner) {
	e := newEnv(t)
	e.cfg.Planner, e.cfg.Learn = planner, learn.Build
	e.reopen()
	s := spec("measure", "input")
	s.Files = contract.FileManifest{"input": ref(1), ".myce-source.tar": ref(2)}
	s.Outputs = map[string]string{"result": "results"}
	s.Reference = contract.FileManifest{"result": ref(3)}
	e.blobs.add(ref(1), ref(2), ref(3), ref(4))
	// A waiter can resolve again as soon as completion commits, before
	// the background planning pass has incorporated the trial.
	complete := func(machine, session string, attempt contract.AttemptRef, result contract.FileRef) {
		t.Helper()
		e.q.planMu.Lock()
		defer e.q.planMu.Unlock()
		must(t, e.complete(machine, session, attempt, true, "", contract.FileManifest{"result": result}))
		view, err := e.q.View(e.ctx)
		must(t, err)
		variants, err := cpuVariants(s, nil)
		must(t, err)
		for _, host := range view.Machines {
			if host.ID == machine {
				est := view.Estimator.Estimate(contract.EstimateInput{Work: s.ComparisonWork()}, variants[0], host)
				got := est.Comparisons.For(nil)
				if got.Fingerprint == "" || got.Matched != (result == s.Reference["result"]) {
					t.Fatalf("stale comparison after completion on %s: %+v", machine, got)
				}
				return
			}
		}
		t.Fatalf("missing machine %s", machine)
	}
	// An exit of zero with the wrong bytes must not publish an accepted
	// output, retry the command or qualify the machine.
	j := e.submit(s)
	a := e.start("a", "one")
	complete("a", "one", a, ref(4))
	if got := e.job(j.ID); got.State != contract.StateFailed ||
		got.DiagnosticCode != "reference_mismatch" || len(got.OutputRefs) != 0 || got.Starts != 1 {
		t.Fatalf("mismatch: %+v", got)
	}
	e.reopen()
	e.checkin("a", "one")
	e.checkin("b", "two")
	j = e.submit(s)
	a = e.start("b", "two")
	complete("b", "two", a, ref(3))
	if got := e.job(j.ID); got.State != contract.StateSucceeded || got.OutputRefs["result"] != ref(3) {
		t.Fatalf("matched: %+v", got)
	}
	e.reopen()
	e.checkin("a", "one")
	e.checkin("b", "two")
	e.checkin("c", "three")
	s.VerifiedOnly = true
	j = e.submit(s)
	e.tick()
	if got := find(e.checkin("b", "two"), contract.ActStart); got == nil || got.Ref.Job != j.ID {
		t.Fatalf("missing verified grant: %+v", e.job(j.ID))
	}
	must(t, e.complete("b", "two", contract.AttemptRef{Job: j.ID, Attempt: 1}, true, "", s.Reference))
	for _, change := range []string{"input", ".myce-source.tar", "environment", "command", "reference", "driver"} {
		next := s
		switch change {
		case "input", ".myce-source.tar":
			next.Files = contract.FileManifest{"input": ref(1), ".myce-source.tar": ref(2)}
			next.Files[change] = ref(4)
		case "command":
			next.Run.Command = []string{"other"}
		case "environment":
			next.Environment.Python = "3.14"
		case "reference":
			next.Reference = contract.FileManifest{"result": ref(4)}
		case "driver":
			inv := inventory
			inv.Fingerprint = "updated"
			e.checkinInventory(e.clock.Now(), "b", "two", inv)
		}
		job := e.submit(next)
		e.tick()
		if got := e.job(job.ID); got.Attempt != 0 || got.State == contract.StateRunning {
			t.Fatalf("%s change reused verification: %+v", change, got)
		}
	}
	// Restoring the original driver makes the last waiting job eligible.
	a = e.start("b", "two")
	// A failure committed while a pass learns must invalidate its match
	// before the next verified job can start, even without a restart.
	q := e.q
	var completeErr error
	func() {
		q.planMu.Lock()
		defer q.planMu.Unlock()
		j = e.submit(s)
		q.mu.Lock()
		defer q.mu.Unlock()
		q.estimator = nil
		failOnce := sync.OnceFunc(func() {
			completeErr = q.Complete(e.ctx, contract.AttemptResult{Ref: a, Machine: "b", Session: "two", Released: true,
				Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Class: "job", Operation: "outputs", Code: "output_contract"}})
		})
		q.cfg.Learn = func(prior *learn.State, obs []contract.Observation, now time.Time) contract.Estimator {
			failOnce()
			return learn.Build(prior, obs, now)
		}
	}()
	e.tick()
	must(t, completeErr)
	if got := e.job(j.ID); got.Attempt != 0 {
		t.Fatalf("granted on a comparison revoked during planning: %+v", got)
	}
	if got := e.job(a.Job); got.State != contract.StateFailed {
		t.Fatalf("missing output: %+v", got)
	}
	e.reopen()
	e.checkin("b", "two")
	j = e.submit(s)
	e.tick()
	if got := e.job(j.ID); got.Attempt != 0 {
		t.Fatalf("missing output did not withdraw evidence: %+v", got)
	}
}

func TestPortableTrialRetryAfterRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner, e.cfg.Learn = pour.New(), learn.Build
	e.reopen()
	s := spec("compile")
	s.Outputs = map[string]string{"result": "results"}
	s.Reference = contract.FileManifest{"result": ref(1)}
	s.SubmissionKey = "one-trial"
	s.Trial = &contract.TrialIdentity{Scope: ref(3).SHA256, Revision: ref(2).SHA256}
	if s.ValidateJob() == nil {
		t.Fatal("accepted an unpinned trial")
	}
	v, err := cpuVariants(s, nil)
	must(t, err)
	s.AllowedMachines, s.Targets = []string{"a"}, []contract.ExecutionTarget{v[0].Target}
	s.RequirementReasons = map[string]string{"host": "architecture: compare native command"}
	e.blobs.add(ref(1))
	j := e.submit(s)
	a := e.start("a", "one")
	e.reopen()
	e.checkin("a", "one", running(a))
	must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: a, Machine: "a", Session: "one", Released: true,
		Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Class: "command_exit"}}))
	e.reopen()
	e.checkin("a", "one")
	view, err := e.q.View(e.ctx)
	must(t, err)
	m := view.Machines[0]
	got := view.Estimator.Estimate(contract.EstimateInput{Work: s.ComparisonWork()}, v[0], m)
	failed := got.Superseded.For(nil)
	if len(got.Comparisons) != 0 || failed.Failed == nil || failed.Failed.Job != j.ID ||
		failed.TrialRevision(m.Inventory.ComparisonFingerprint(v[0])) != s.Trial.Revision {
		t.Fatalf("failed trial changed identity or produced a verdict: %+v", got)
	}
	if again := e.submit(s); again.ID != j.ID || again.Public().Spec.Trial != nil || again.Starts != 1 {
		t.Fatalf("unexpected recovery: %+v", again)
	}
}

func TestPortableTrialChangedInFlight(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner, e.cfg.Learn = pour.New(), learn.Build
	e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
		vs, err := cpuVariants(s, ext)
		vs[0].FirstRunHost = 1 << 30
		return vs, err
	}
	e.reopen()
	s := spec("compile")
	s.Needs.Tools = []string{"cc"}
	s.Outputs = map[string]string{"result": "results"}
	s.Reference = contract.FileManifest{"result": ref(1)}
	e.blobs.add(ref(1))
	job := e.submit(s)
	inv := inventory
	inv.Tools = s.Needs.Tools
	inv.ToolVersions = map[string]string{"cc": "original"}
	report := func(r ...contract.AttemptReport) contract.CheckinReply {
		return e.checkinInventory(e.clock.Now(), "a", "one", inv, r...)
	}
	report()
	e.tick()
	start := find(report(), contract.ActStart)
	if start == nil {
		t.Fatal("missing trial")
	}
	report(running(start.Ref))
	peer := e.submit(s)
	e.tick()
	second := find(report(running(start.Ref)), contract.ActStart)
	if second == nil || second.Ref.Job != peer.ID {
		t.Fatalf("missing overlapping trial: %+v", e.job(peer.ID))
	}
	inv.ToolVersions = map[string]string{"cc": "replacement"}
	report(running(start.Ref), running(second.Ref))
	must(t, e.complete("a", "one", start.Ref, true, "", s.Reference))
	if e.job(job.ID).State != contract.StateSucceeded {
		t.Fatal("a matching output must still complete its job")
	}
	e.reopen()
	// The other trial spanned the same change, but its completion
	// sees the original compiler after a restart and rollback.
	inv.ToolVersions = map[string]string{"cc": "original"}
	report(running(second.Ref))
	must(t, e.complete("a", "one", second.Ref, true, "", s.Reference))
	if e.job(peer.ID).State != contract.StateSucceeded {
		t.Fatal("rollback must not discard a matching output")
	}
	for _, version := range []string{"replacement", "original"} {
		inv.ToolVersions = map[string]string{"cc": version}
		report()
		e.tick()
		view, err := e.q.View(e.ctx)
		must(t, err)
		variants, err := cpuVariants(s, nil)
		must(t, err)
		estimate := view.Estimator.Estimate(contract.EstimateInput{Work: s.ComparisonWork()}, variants[0], view.Machines[0])
		if len(estimate.Comparisons) != 0 || estimate.Superseded.For(nil).Trial != peer.ID {
			t.Fatalf("%s: result authorized an implementation or stranded the trial: %+v", version, estimate)
		}
	}
}

func TestCommandAgeAtFirstReport(t *testing.T) {
	t.Parallel()
	for _, elapsed := range []time.Duration{0, 4 * time.Second, -time.Second, time.Hour} {
		t.Run(elapsed.String(), func(t *testing.T) {
			e := newEnv(t)
			j := e.submit(spec("compute"))
			e.checkin("m1", "s1")
			e.tick()
			d := find(e.checkin("m1", "s1"), contract.ActStart)
			if d == nil {
				t.Fatal("no grant")
			}
			e.clock.Advance(6 * time.Second)
			receipt := e.clock.Now()
			began := receipt.Add(time.Hour) // worker clock is ahead
			r := running(d.Ref)
			r.StartedAt, r.RunBeforeReport = &began, elapsed
			e.checkin("m1", "s1", r)
			e.clock.Advance(time.Second)
			r.RunBeforeReport = 5 * time.Second
			e.checkin("m1", "s1", r)
			e.reopen()
			got := e.job(j.ID)
			if got.Starts != 1 || got.StartedAt == nil || !got.StartedAt.Equal(receipt) ||
				got.WorkerStartedAt == nil || !got.WorkerStartedAt.Equal(began) {
				t.Fatalf("start count %d receipt %v worker %v", got.Starts, got.StartedAt, got.WorkerStartedAt)
			}
			want := time.Duration(0)
			if elapsed == 4*time.Second {
				want = elapsed
			}
			active := e.snapshot().Machines[0].Running[0]
			if !active.StartedAt.Equal(receipt) || active.RunBeforeReport != want {
				t.Fatalf("active start %s age %s, want %s age %s", active.StartedAt, active.RunBeforeReport, receipt, want)
			}
		})
	}
}

func TestPreparedLaunchSurvivesRestart(t *testing.T) {
	t.Parallel()
	t.Run("plain", func(t *testing.T) { checkPreparedRestart(t, false) })
	t.Run("retained install", func(t *testing.T) { checkPreparedRestart(t, true) })
}

func TestPreparedProductionStartEndsStartWait(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
		vs, err := cpuVariants(s, x)
		vs[0].Environment = &contract.EnvironmentRecipe{Key: "uncached", Backend: "uv"}
		return vs, err
	}
	e.reopen()
	s := spec("compute")
	s.Class, s.StartWindow = "production", "30s"
	j := e.submit(s)
	e.checkin("m1", "s1")
	e.tick()
	d := find(e.checkin("m1", "s1"), contract.ActStart)
	if d == nil || d.Launch.StartBy != nil {
		t.Fatalf("expected a grant that can prepare past the original cutoff: %+v", d)
	}
	e.clock.Advance(time.Second)
	e.checkin("m1", "s1", contract.AttemptReport{Ref: d.Ref, Phase: contract.PhasePreparing})
	e.tick()
	preparing := e.stored(j.ID)
	if preparing.StartWait == nil {
		t.Fatal("the start window did not pause during preparation")
	}
	e.clock.Advance(40 * time.Second)
	began := e.clock.Now()
	want := preparing.StartBy.Add(began.Sub(*preparing.StartWait))
	report := running(d.Ref)
	report.StartedAt = &began
	e.checkin("m1", "s1", report)
	if got := e.stored(j.ID); got.Starts != 1 {
		t.Fatalf("prepared command start was not recorded: %d starts, %s", got.Starts, got.State)
	}

	e.reopen()
	e.clock.Advance(time.Minute)
	e.checkin("m1", "s1", report)
	reply, err := e.q.Wait(e.ctx, contract.WaitRequest{IDs: []string{j.ID}})
	must(t, err)
	if got := reply.Jobs[0].Spec.StartBy; got == nil || !got.Equal(want) {
		t.Errorf("start deadline after queue restart = %v, want fixed deadline %v", got, want)
	}
	if got := e.stored(j.ID); got.StartWait != nil {
		t.Error("confirmed start left a pause in storage")
	}

	must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: d.Ref, Machine: "m1", Session: "s1",
		Released: true, Outcome: contract.OutcomeHostFault}))
	e.checkin("m1", "s1")
	e.tick()
	retry := find(e.checkin("m1", "s1"), contract.ActStart)
	if retry == nil || retry.Ref.Job != j.ID || retry.Ref.Attempt <= d.Ref.Attempt || retry.Launch.StartBy != nil {
		t.Fatalf("expected a retry without a first-start deadline: %+v", retry)
	}
	retryBegan := e.clock.Now()
	retryReport := running(retry.Ref)
	retryReport.StartedAt = &retryBegan
	e.checkin("m1", "s1", retryReport)
	if got := e.stored(j.ID); got.Starts != 2 || got.State != contract.StateRunning {
		t.Fatalf("retry did not start after the first-start deadline: %d starts, %s", got.Starts, got.State)
	}
}

func checkPreparedRestart(t *testing.T, retained bool) {
	e := newEnv(t)
	if retained {
		e.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
			vs, err := cpuVariants(s, x)
			vs[0].Environment = &contract.EnvironmentRecipe{Key: "cached"}
			return vs, err
		}
	}
	e.cfg.Planner, e.cfg.Learn = pour.New(), learn.Build
	e.reopen()
	ready := func() contract.CheckinReply {
		t.Helper()
		reply, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inventory,
			Ready: []string{"cached"}, Sample: contract.Sample{At: t0, FreeCPUs: 8,
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: inventory.RAMBytes, FreeBytes: 30 << 30}}}})
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	e.submit(spec("compute"))
	ready()
	e.tick()
	start := find(ready(), contract.ActStart)
	if start == nil {
		t.Fatal("expected prepared grant")
	}
	ref := start.Ref
	e.checkin("m1", "s1", running(ref))
	e.reopen()
	exit := 0
	if err := e.q.Complete(e.ctx, contract.AttemptResult{
		Ref: ref, Machine: "m1", Session: "s1", Released: true, Success: true, ExitCode: &exit,
		Run: time.Minute, Setup: 35 * time.Second, Staging: 5 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	want := contract.WorkerSetup{StagingSeconds: 5, PreparationSeconds: 30}
	if got := e.job(ref.Job).WorkerSetup; got == nil || *got != want {
		t.Fatalf("worker setup after restart: %+v, want %+v", got, want)
	}
	if o := e.lastObs(); !o.Prepared || o.ReadyEnvironment != retained || o.Run != time.Minute || o.Setup-o.Staging != 30*time.Second {
		t.Fatalf("lost prepared launch cost: %+v", o)
	}
	// The worker has the same prepared route. Preserve its measured launch
	// cost through another reopen, before it reports starting the command.
	e.submit(spec("compute"))
	ready()
	e.tick()
	e.reopen()
	s := e.snapshot()
	if len(s.Machines) != 1 || len(s.Machines[0].Running) != 1 {
		t.Fatalf("missing launch after restart: %+v", s.Machines)
	}
	a := s.Machines[0].Running[0]
	if !a.Launching || !a.ForecastStart.Equal(a.StartedAt.Add(30*time.Second)) {
		t.Fatalf("lost grant-time forecast: %+v", a)
	}
}

func TestPlacementUsesToolHintsWithoutExcludingRoutes(t *testing.T) {
	v := contract.Variant{Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1,
		ToolHints: []string{"bundled-tool"}}
	j := contract.JobView{ID: "job", Project: "p", Work: "job", Ready: true, State: contract.StateQueued,
		Class: "experiment", Queued: t0, Variants: []contract.Variant{v}}
	a := contract.MachineView{ID: "a", Inventory: inventory, Sample: workerReport().Sample, Fresh: true, Lending: true, Role: "node"}
	a.Inventory.ToolsAsked = []string{"bundled-tool"}
	b := a
	b.ID = "b"
	s := contract.Snapshot{Now: t0, Jobs: []contract.JobView{j}, Machines: []contract.MachineView{a, b}}
	var history []contract.Observation
	check := func(want string) {
		t.Helper()
		fillEstimates(&s, learn.Build(nil, history, t0))
		p := pour.New().Plan(s)
		if len(p.Starts) != 1 || p.Starts[0].Machine != want {
			t.Fatalf("want start on %s, got %+v, reasons %+v", want, p.Starts, p.Reasons)
		}
	}
	check("a") // Neither has it. The command can bring its own.
	s.Machines[1].Inventory.Tools = []string{"bundled-tool"}
	check("b") // Prefer the verified worker even though a sorts first.
	s.Machines[1].Off = "off"
	check("a") // A known matching worker going away must not cause a hold.
	s.Machines[1].Off = ""
	for i, run := range []time.Duration{10 * time.Second, 25 * time.Second} {
		history = append(history, contract.Observation{Work: j.Work, Machine: s.Machines[i].ID, Platform: inventory.Kind,
			Variant: contract.VariantKeyOn(v, inventory.Kind), Outcome: contract.OutcomeAccepted, At: t0, Run: run})
	}
	check("a") // The slower match must not displace measured speed.
}

func TestToolHintsKeepFallbackLaunchUnchanged(t *testing.T) {
	for _, installed := range []bool{false, true} {
		r := liveRig(t)
		worker := r.station("worker")
		const tool = "bundled-tool"
		worker.Inventory.ToolsAsked = []string{tool}
		if installed {
			worker.Inventory.Tools = []string{tool}
		}
		worker.send(t)
		s := spec("./install-and-run.sh")
		s.ToolHints = []string{tool}
		r.queue(t, s)
		r.plan(t)
		reply := worker.report(t)
		d := find(reply, contract.ActStart)
		if d == nil || d.Launch == nil {
			t.Fatalf("no launch with installed=%v", installed)
		}
		if slices.Contains(d.Launch.Variant.ToolHints, tool) != installed || len(d.Launch.Variant.Tools) != 0 {
			t.Fatalf("installed=%v, got launch variant %+v", installed, d.Launch.Variant)
		}
	}
}

func TestInferredXcodeWaitsForAnAllowedMac(t *testing.T) {
	r := liveRig(t)
	mac, linux := r.station("mac"), r.station("linux")
	mac.Inventory.Kind.OS = "darwin"
	mac.Inventory.DarwinJobSlots = 1
	mac.Inventory.Tools = []string{"xcodebuild"}
	mac.Sample.DarwinJobsTaken = 1
	mac.send(t)
	linux.Inventory.ToolsAsked = []string{"xcodebuild"}
	linux.send(t)

	build := spec("./build.sh")
	build.ToolHints = []string{"xcodebuild", "optional-tool"}
	j := r.queue(t, build)
	r.plan(t)
	linux.idle(t)
	mac.idle(t)
	if got := r.read(t, j.ID); got.State != contract.StateQueued || got.Hold == nil ||
		!strings.Contains(got.Hold.Detail, "xcodebuild") || !strings.Contains(got.Hold.Next, "--no-tool-hints") {
		t.Fatalf("expected a queued job with a tool explanation, got %+v", got)
	}
	// An explicit restriction that excludes the Mac leaves the normal route open.
	build.AllowedMachines = []string{"linux"}
	fallback := r.queue(t, build)
	r.plan(t)
	if got := linux.start(t); got.Job != fallback.ID {
		t.Fatalf("expected the job without an allowed Mac, got %+v", got)
	}
	mac.Sample.DarwinJobsTaken = 0
	mac.report(t)
	r.plan(t)
	if got := mac.start(t); got.Job != j.ID {
		t.Fatalf("expected the Xcode job on the Mac, got %+v", got)
	}
}

func TestPlacementPricesMissingInputs(t *testing.T) {
	t.Parallel()
	big, small, other := ref(1), ref(2), ref(3)
	big.SizeBytes, small.SizeBytes, other.SizeBytes = 10_000<<20, 10<<20, 10<<20
	source := &store.Job{}
	source.Spec.Files = contract.FileManifest{"model": big, "copy": big, "a": small, "b": other}
	v := contract.Variant{Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1, FirstRunHost: 1 << 30}
	j := contract.JobView{ID: "job", Project: "p", Work: "model", Ready: true, State: contract.StateQueued,
		Class: "experiment", Queued: t0, Variants: []contract.Variant{v}, Inputs: inputKeys(source), PriceInputs: true}
	setDisk(&j, source)
	a := contract.MachineView{ID: "a", Inventory: inventory, Sample: workerReport().Sample, Fresh: true, Lending: true, Role: "node"}
	b := a
	b.ID = "b"
	a.Cached = []string{contract.FileKey(small), contract.FileKey(other)}
	b.Cached = []string{contract.FileKey(big)}
	s := contract.Snapshot{Now: t0, Jobs: []contract.JobView{j}, Machines: []contract.MachineView{a, b}}
	var history []contract.Observation
	for _, m := range s.Machines {
		history = append(history, contract.Observation{Work: j.Work, Machine: m.ID, Platform: inventory.Kind,
			Variant: contract.VariantKeyOn(v, inventory.Kind), Outcome: contract.OutcomeAccepted, At: t0,
			Run: time.Second, Staging: time.Second, StagedBytes: 100 << 20, Setup: time.Second})
	}
	for _, observations := range [][]contract.Observation{nil, history} {
		fillEstimates(&s, learn.Build(nil, observations, t0))
		if len(observations) == 0 && s.Jobs[0].Estimates[contract.RouteKey{Machine: "a"}].Setup != contract.Unknown {
			t.Fatal("a download without a measured rate cannot bound backfill")
		}
		p := pour.New().Plan(s)
		if len(p.Starts) != 1 || p.Starts[0].Machine != "b" {
			t.Fatalf("expected larger cached input to win: starts %+v, reasons %+v", p.Starts, p.Reasons)
		}
	}
	est := s.Jobs[0].Estimates
	if est[contract.RouteKey{Machine: "a"}].Setup != 100*time.Second || est[contract.RouteKey{Machine: "b"}].Setup != 200*time.Millisecond {
		t.Fatalf("expected one transfer per missing digest: %+v", est)
	}
	// Two jobs need the same large object. One receives it from an
	// accepted parent output, the other names it directly.
	child := j
	child.ID = "child"
	childRow := &store.Job{}
	childRow.Spec.Files = contract.FileManifest{"a": small, "b": other}
	childRow.Dependency = &contract.DependencyState{Job: "producer", State: "ready", Files: contract.FileManifest{"model": big}}
	child.Inputs = inputKeys(childRow)
	setDisk(&child, childRow)
	pair := contract.Snapshot{Now: t0, Jobs: []contract.JobView{j, child}, Machines: s.Machines}
	fillEstimates(&pair, learn.Build(nil, history, t0))
	for _, wait := range []time.Duration{30 * time.Second, 2 * time.Minute} {
		run := contract.RunningAttempt{Ref: contract.AttemptRef{Job: "busy", Attempt: 1}, Machine: b.ID,
			Cores: 8, Expected: map[string]uint64{"ram": 1 << 30}, StartedAt: t0.Add(-time.Minute)}
		busy := contract.JobView{ID: "busy", Class: j.Class, Project: j.Project, State: contract.StateRunning,
			Running: &run, Variants: []contract.Variant{v}, Estimates: map[contract.RouteKey]contract.Estimate{
				{Machine: b.ID}: {Duration: time.Minute + wait, Success: 1, Cores: 8, PeakHost: 1 << 30, Samples: 5},
			}}
		b.Running = []contract.RunningAttempt{run}
		b.Sample.FreeCPUs = 0
		b.Sample.Attempts = []contract.AttemptReading{{Ref: run.Ref, Footprint: run.Expected, HighWater: run.Expected, Clean: true}}
		p := pour.New().Plan(contract.Snapshot{Now: t0, Jobs: append([]contract.JobView{busy}, pair.Jobs...), Machines: []contract.MachineView{a, b}})
		want := a.ID
		if wait < 100*time.Second {
			for _, job := range pair.Jobs {
				r := p.Reasons[job.ID]
				if r.Machine != b.ID || r.Wait.DeferredMachine != a.ID {
					t.Fatalf("expected a wait on the faster route: %+v, starts %+v", r, p.Starts)
				}
				if p.Openings[job.ID] != nil {
					if r.Code != contract.ReasonFasterElsewhere || r.By == nil || r.By.Before(t0.Add(wait)) || r.By.After(t0.Add(wait+time.Second)) {
						t.Fatalf("expected a bounded wait for the reservation holder: %+v", r)
					}
				} else if r.Code != contract.ReasonWaitingForRoom || r.By != nil || !strings.Contains(r.Detail, "has the next reserved opening") {
					t.Fatalf("expected the current blocker without a forecast: %+v", r)
				}
			}
			pair.Now = t0.Add(wait)
			p = pour.New().Plan(pair)
			want = b.ID
		}
		if len(p.Starts) != 2 || p.Starts[0].Machine != want || p.Starts[1].Machine != want {
			t.Fatalf("holder delay %v: both jobs should start on %s, got %+v, reasons %+v", wait, want, p.Starts, p.Reasons)
		}
	}
	// The holder's recurring sidecar load can outweigh the transfer saving.
	launches := slices.Clone(history)
	for i := range launches {
		launches[i].Prepared = true
		launches[i].Fingerprint = inventory.Fingerprint
		launches[i].Setup += time.Second
	}
	launches[1].Setup += 2 * time.Minute
	fillEstimates(&s, learn.Build(nil, launches, t0))
	if p := pour.New().Plan(s); len(p.Starts) != 1 || p.Starts[0].Machine != a.ID {
		t.Fatalf("expected faster launch despite missing input: %+v", p.Starts)
	}
	// On isolated builders, only the image key is warm. A stale
	// non-isolated environment must not hide a missing build.
	image := v
	image.Environment = &contract.EnvironmentRecipe{Key: "plain", ImageKey: "image"}
	warm := contract.Snapshot{Jobs: []contract.JobView{j}, Machines: []contract.MachineView{a}}
	warm.Jobs[0].Variants = []contract.Variant{image}
	warm.Machines[0].Inventory.IsolatedEnvironmentBuilds = "ready"
	launches[0].ReadyEnvironment = true
	for _, key := range []string{"image", "plain"} {
		warm.Machines[0].Ready = []string{key}
		fillEstimates(&warm, learn.Build(nil, launches[:1], t0))
		got := warm.Jobs[0].Estimates[contract.RouteKey{Machine: "a"}].Setup
		if key == "image" && got != 101*time.Second || key == "plain" && got != contract.Unknown {
			t.Errorf("ready %s: setup %v", key, got)
		}
	}
	s.Jobs[0].Inputs = append(j.Inputs, "unsized-model")
	fillEstimates(&s, learn.Build(nil, history, t0))
	if got := s.Jobs[0].Estimates[contract.RouteKey{Machine: "a"}].Setup; got != 100*time.Second {
		t.Fatalf("unsized model erased known transfer: %v", got)
	}
	s.Jobs[0].Ephemeral = true
	fillEstimates(&s, learn.Build(nil, history, t0))
	for k, e := range s.Jobs[0].Estimates {
		if e.Setup != 100200*time.Millisecond {
			t.Fatalf("private staging on %v must fetch all distinct inputs: %v", k, e.Setup)
		}
	}
}

func TestPlacementPricesSnapshotTransfers(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const mb = 1 << 20
	file := ref(1)
	file.SizeBytes = 2 * mb
	source := &store.Job{ID: "cold"}
	source.Spec.Files = contract.FileManifest{"command": file}
	source.Spec.ModelSnapshots = map[string]contract.ModelSnapshot{"a": {Repo: "a"}, "b": {Repo: "b"}}
	keys := contract.InputKeys(nil, nil, source.Spec.ModelSnapshots)
	v := contract.Variant{Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1, FirstRunHost: 1 << 30}
	m := contract.MachineView{ID: "worker", Inventory: inventory, Fresh: true, Lending: true, Role: "node", Sample: workerReport().Sample}
	rate := contract.Observation{Work: "other", Machine: m.ID, Platform: inventory.Kind,
		Variant: contract.VariantKeyOn(v, inventory.Kind), Outcome: contract.OutcomeAccepted, At: t0,
		Setup: time.Second, Staging: time.Second, StagedBytes: mb}
	estimate := func(cached []string, bytes uint64, want time.Duration, history ...contract.Observation) {
		t.Helper()
		j := e.q.jobView(source, nil)
		j.Class, j.Project, j.Ready, j.State, j.Variants = "experiment", "p", true, contract.StateQueued, []contract.Variant{v}
		m.Cached = cached
		s := contract.Snapshot{Now: t0, Jobs: []contract.JobView{j}, Machines: []contract.MachineView{m}}
		fillEstimates(&s, learn.Build(nil, append([]contract.Observation{rate}, history...), t0))
		got := s.Jobs[0].Estimates[contract.RouteKey{Machine: m.ID}]
		if got.Setup != want || got.MissingBytes != bytes {
			t.Errorf("setup %v for %d bytes, want %v for %d", got.Setup, got.MissingBytes, want, bytes)
		}
		quote := pour.PreviewReplicas(s, 1)[0]
		if !quote.Ready || quote.MissingBytes != bytes || (quote.SetupUS == nil) != (want == contract.Unknown) ||
			quote.SetupUS != nil && *quote.SetupUS != want.Microseconds() {
			t.Errorf("serving preview disagrees with available transfer evidence: %+v", quote)
		}
		if p := pour.New().Plan(s); len(p.Starts) != 1 {
			t.Errorf("available room must stay usable even without a forecast: %+v", p.Reasons)
		} else if at := p.Starts[0].ForecastStart; want == contract.Unknown && !at.IsZero() || want != contract.Unknown && !at.Equal(t0.Add(want)) {
			t.Errorf("grant advertised command start %v for setup %v", at, want)
		}
	}
	// A measured transfer rate cannot turn the small command into a price
	// for its two unknown snapshots. Cache hits are evidence only for shared work.
	estimate(nil, 2*mb, contract.Unknown)
	estimate(keys, 2*mb, 2*time.Second)
	prior := rate
	prior.Work = e.q.work(source)
	prior.StagedBytes, prior.Staging, prior.Setup = 0, 0, 0
	estimate(nil, 2*mb, contract.Unknown, prior) // a warm run says nothing about a cold transfer
	prior.StagedBytes = mb
	estimate([]string{contract.FileKey(file)}, 0, contract.Unknown, prior)
	source.Spec.WorkerData = contract.WorkerDataEphemeral
	estimate(keys, 2*mb, contract.Unknown)
	prior.Work = e.q.work(source)
	prior.StagedBytes, prior.Setup, prior.Staging = 22*mb, 22*time.Second, 22*time.Second
	estimate(keys, 2*mb, 22*time.Second, prior)
	// Two copies of the command and one aggregate model declaration.
	source.Spec.Disk = &contract.DiskNeeds{InputBytes: 24 * mb}
	estimate(keys, 22*mb, 22*time.Second)
	source.Spec.WorkerData = ""
	estimate(nil, 22*mb, 22*time.Second)
	estimate(keys, 2*mb, 2*time.Second)
	estimate(keys[:1], 2*mb, contract.Unknown)
	source.Spec.Files, source.Spec.Disk = nil, nil
	estimate(nil, 0, contract.Unknown)
	estimate(keys, 0, 0)
}

func TestArchiveTransferKeepsPrewarmHistoryStable(t *testing.T) {
	t.Parallel()
	source := &store.Job{}
	source.Spec.SharedInputs = map[string]contract.SharedInput{"data": {
		Archive: "tar.gz", SHA256: ref(1).SHA256, SizeBytes: 100, UnpackedBytes: 900,
	}}
	j := contract.JobView{Inputs: inputKeys(source), PriceInputs: true}
	setDisk(&j, source)
	if got := j.EstimateInput(nil).MissingBytes; got != 100 {
		t.Fatalf("archive transfer includes expansion: %d", got)
	}
	// The prewarm stage embeds SetupDisk in the committed plan. Pricing
	// metadata is local to the snapshot and must not change its wire bytes.
	old := struct {
		UnkeyedCache, Copies uint64
		Cache                map[string]uint64
	}{Cache: map[string]uint64{j.Inputs[0]: 1000}}
	want, _ := json.Marshal(old)
	got, err := json.Marshal(j.SetupDisk)
	if err != nil || string(got) != string(want) {
		t.Fatalf("changed prewarm disk encoding: %s, want %s (%v)", got, want, err)
	}
}

func TestPriorityStopCannotCommitForProduction(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	prod := spec("prod")
	prod.Class, prod.Resumable, prod.CheckpointPolicy = "production", true, "local_files"
	job := e.submit(prod)
	ref := e.start("m1", "s1")
	prod.Project, prod.JobPriority = "other", "urgent"
	urgent := e.submit(prod)
	e.planner.stop(contract.Stop{Ref: ref, Cause: contract.StopRank, Save: true, For: urgent.ID})
	e.tick()
	if d := find(e.checkin("m1", "s1", running(ref)), contract.ActStop); d != nil {
		t.Fatalf("sent a rank stop for production: %+v", d)
	}
	if got := e.job(job.ID); got.State != contract.StateRunning {
		t.Fatalf("production state %s, want running", got.State)
	}
}

// midPass lands a change the first time a pass plans with ready true, as a
// concurrent request would: at once when the queue lock is free (as it was
// while passes planned off the lock), else as soon as the pass lets go.
// It records whether the pass's decision was already committed then.
type midPass struct {
	e       *env
	mu      sync.Mutex
	ready   func(contract.Snapshot) bool
	change  func() error
	decided func() bool // the start or stop the pass would make is committed
	fired   bool
	landed  chan struct{}
	err     error
	before  bool // decided when the change landed
}

// arm sets the change the next ready pass lands.
func (m *midPass) arm(ready func(contract.Snapshot) bool, decided func() bool, change func() error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ready, m.decided, m.change = ready, decided, change
}

func (m *midPass) during(s contract.Snapshot) {
	m.mu.Lock()
	fire := !m.fired && m.change != nil && m.ready(s)
	m.fired = m.fired || fire
	change, decided := m.change, m.decided
	m.mu.Unlock()
	if !fire {
		return
	}
	land := func() {
		err := change()
		before := decided()
		m.mu.Lock()
		m.err, m.before = err, before
		m.mu.Unlock()
		close(m.landed)
	}
	if m.e.q.mu.TryLock() {
		m.e.q.mu.Unlock()
		land()
		return
	}
	go land()
}

// A pass commits only decisions made on the state it commits
// on. Each case changes an input while a pass plans: a production submit, a
// tool a waiting production job needs, a project limit opening, a policy
// priority edit, a device taken off and a beneficiary cancelled. No
// start or stop the pass would make commits after that change landed.
func TestPlanCommitsOnlyOnTheStateItRead(t *testing.T) {
	t.Parallel()
	// The start cases arm before submitting their lower-ranked job, the one
	// job of project "x", so no pass places it unarmed.
	queuedIdle := func(s contract.Snapshot) bool {
		for _, j := range s.Jobs {
			if j.Project == "x" && j.State == contract.StateQueued && j.Running == nil {
				return true
			}
		}
		return false
	}
	// startedOn: the pass's start of project x's job on machine is
	// committed. A later pass may start it elsewhere on the changed state.
	startedOn := func(e *env, machine string) func() bool {
		return func() bool {
			e.q.mu.Lock()
			defer e.q.mu.Unlock()
			for _, a := range e.q.attempts {
				if j := e.q.jobs[a.Ref.Job]; j != nil && j.Spec.Project == "x" && a.Machine == machine {
					return true
				}
			}
			return false
		}
	}
	x := spec("exp")
	x.Project = "x"
	stopping := func(e *env, id *string) func() bool {
		return func() bool { return e.job(*id).State == contract.StateStopping }
	}
	pending := func(e *env) func(contract.Snapshot) bool {
		return func(contract.Snapshot) bool {
			e.planner.mu.Lock()
			defer e.planner.mu.Unlock()
			return len(e.planner.stops) > 0
		}
	}
	inv := func(tools ...string) contract.Checkin {
		i := inventory
		i.Tools = tools
		return contract.Checkin{Machine: "m2", Session: "s2", Inventory: &i, Sample: contract.Sample{Pools: []contract.Pool{{Name: "ram", CapacityBytes: i.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}}
	}
	cases := []struct {
		name  string
		setup func(e *env, rp *rankPlanner, m *midPass)
	}{
		{"production submitted", func(e *env, _ *rankPlanner, m *midPass) {
			e.checkin("m1", "s1")
			p := spec("serve")
			p.Class = "production"
			m.arm(queuedIdle, startedOn(e, "m1"), func() error { _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: p}); return err })
			e.submit(x)
		}},
		{"tool published", func(e *env, _ *rankPlanner, m *midPass) {
			if _, err := e.q.Checkin(e.ctx, inv()); err != nil {
				t.Fatal(err)
			}
			p := spec("serve")
			p.Class, p.Needs.Tools = "production", []string{"sox"}
			e.submit(p)
			m.arm(queuedIdle, startedOn(e, "m2"), func() error { _, err := e.q.Checkin(e.ctx, inv("sox")); return err })
			e.submit(x)
		}},
		{"fan-out slot opens", func(e *env, rp *rankPlanner, m *midPass) {
			rp.fanOut = "prod"
			e.checkin("m1", "s1")
			e.checkin("m2", "s2")
			a := spec("a")
			a.Project, a.AllowedMachines = "prod", []string{"m1"}
			e.submit(a)
			r := e.start("m1", "s1")
			p := spec("p")
			p.Project, p.Class, p.AllowedMachines = "prod", "production", []string{"m2"}
			e.submit(p)
			m.arm(queuedIdle, startedOn(e, "m2"), func() error { return e.complete("m1", "s1", r, true, "", nil) })
			e.submit(x)
		}},
		{"owner changes priority", func(e *env, _ *rankPlanner, m *midPass) {
			v := spec("v")
			v.Project = "v"
			v.Preemptible = true
			v.JobPriority = "low"
			id := e.submit(v).ID
			r := e.start("m1", "s1")
			b := spec("b")
			b.Project, b.AllowedMachines = "a", []string{"m1"}
			ben := e.submit(b)
			e.tick()
			m.arm(pending(e), stopping(e, &id), func() error {
				_, err := e.q.Reprioritize(e.ctx, id, contract.PriorityRequest{Project: "v", Priority: "urgent"})
				return err
			})
			e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopRank, Save: true, For: ben.ID})
		}},
		{"device taken off", func(e *env, rp *rankPlanner, m *midPass) {
			rp.device = "gpu0"
			e.checkin("m1", "s1")
			m.arm(queuedIdle, startedOn(e, "m1"), func() error {
				_, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Device: "gpu0", Off: true})
				return err
			})
			e.submit(x)
		}},
		{"beneficiary cancelled", func(e *env, _ *rankPlanner, m *midPass) {
			exp := spec("train")
			exp.Resumable, exp.CheckpointPolicy = true, "local_files"
			id := e.submit(exp).ID
			r := e.start("m1", "s1")
			p := spec("serve")
			p.Class = "production"
			prod := e.submit(p).ID
			e.tick()
			m.arm(pending(e), stopping(e, &id), func() error { _, err := e.q.Cancel(e.ctx, prod); return err })
			e.planner.stop(contract.Stop{Ref: r, Cause: contract.StopPreempt, Save: true, Grace: time.Minute, For: prod})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			m := &midPass{e: e, landed: make(chan struct{})}
			rp := &rankPlanner{inner: e.planner, during: m.during}
			e.cfg.Planner = rp
			e.reopen()
			c.setup(e, rp, m)
			e.tick()
			e.tick()
			m.mu.Lock()
			fired := m.fired
			m.mu.Unlock()
			if !fired {
				t.Fatal("no pass planned with the change armed")
			}
			<-m.landed
			if m.err != nil {
				t.Fatal(m.err)
			}
			if m.decided() && !m.before {
				t.Fatal("the pass committed a decision made before the change it committed after")
			}
		})
	}
}

func TestPreparedOpeningRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
		vs, err := cpuVariants(s, ext)
		vs[0].FirstRunHost = 12 << 30
		if s.Name == "head" {
			vs[0].FirstRunHost = 24 << 30
		}
		return vs, err
	}
	reopen := func() {
		e.reopen()
		e.q.mu.Lock()
		e.q.planning = true
		e.q.mu.Unlock()
	}
	reopen()
	e.submit(spec("a"))
	e.submit(spec("b"))
	e.checkin("m", "s")
	must(t, e.q.planPass())
	offered := e.checkin("m", "s")
	var refs []contract.AttemptRef
	for _, d := range offered.Directives {
		if d.Action == contract.ActStart {
			refs = append(refs, d.Ref)
		}
	}
	if len(refs) != 2 {
		t.Fatalf("initial grants: %v", refs)
	}
	e.checkin("m", "s", running(refs[0]), running(refs[1]))
	head := spec("head")
	head.Name = "head"
	id := e.submit(head).ID
	e.clock.Advance(time.Second)
	e.submit(spec("refill"))
	must(t, e.q.planPass())
	original := e.q.jobs[id].Opening
	if original == nil {
		t.Fatalf("missing opening: %+v", original)
	}
	must(t, e.complete("m", "s", refs[0], true, "", nil))
	reopen()
	e.checkin("m", "s", running(refs[1]))
	must(t, e.q.planPass())
	if !reflect.DeepEqual(e.q.jobs[id].Opening, original) || len(e.q.plan.Starts) != 0 {
		t.Fatalf("refilled after restart: %+v, opening %+v", e.q.plan.Starts, e.q.jobs[id].Opening)
	}
	must(t, e.complete("m", "s", refs[1], true, "", nil))
	e.checkin("m", "s")
	must(t, e.q.planPass())
	d := find(e.checkin("m", "s"), contract.ActStart)
	if d == nil || d.Ref.Job != id || e.q.jobs[id].Opening == nil {
		t.Fatal("lost opening before confirmation")
	}
	e.checkin("m", "s", running(d.Ref))
	if e.q.jobs[id].Opening != nil {
		t.Fatal("opening survived confirmed start")
	}
}

// Builds that hold the disk an urgent job lacks stop one at a time, only as many
// as it needs, and don't come back for it before the job starts.
func TestBuildsGiveUpDiskToAnUrgentJob(t *testing.T) {
	const gib = 1 << 30
	{
		for _, tc := range []struct {
			class   string
			scratch uint64
			written uint64 // by each build, of the 30 GiB it reserved
			stops   int
		}{{"production", 30 * gib, 0, 1}, {"production", 60 * gib, 0, 2}, {"production", 95 * gib, 0, 0}, {"experiment", 30 * gib, 0, 0},
			// Stopping a build frees what it wrote too.
			{"production", 30 * gib, 25 * gib, 1}} {
			t.Run(fmt.Sprint(tc.class, " ", tc.scratch/gib, " ", tc.written/gib), func(t *testing.T) {
				e := newEnv(t)
				e.cfg.Planner = pour.New()
				e.cfg.Variants = func(s contract.Spec, _ *contract.Extension) ([]contract.Variant, error) {
					v := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: 1}
					if key := s.Run.Command[0]; key == "job" {
						v.MinScratch, v.FirstRunHost = tc.scratch, gib
					} else {
						v.Target.Platform, v.Cards, v.MinDeviceBytes = "cuda", 1, gib
						v.Environment = &contract.EnvironmentRecipe{Key: key, Backend: "uv", StagingEstimate: 30 * gib}
					}
					return []contract.Variant{v}, nil
				}
				e.reopen()
				inv := inventory
				inv.Kind.Platforms = []string{"cpu", "cuda"}
				inv.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 * gib}}
				building := map[string]contract.EnvironmentPreparation{}
				round := func() contract.CheckinReply {
					e.clock.Advance(time.Second)
					disk := contract.DiskVolume{ID: "root", StateRoot: true, CacheRoot: true, TotalBytes: 200 * gib, FreeBytes: 130 * gib, RoomBytes: 90 * gib, LentBytes: 160 * gib}
					for key := range building {
						disk.Writes = append(disk.Writes, contract.PendingWrite{ID: uint64(len(disk.Writes) + 1), Content: "env/" + key, Peak: 30 * gib, Remaining: 30*gib - tc.written})
						disk.FreeBytes, disk.RoomBytes = disk.FreeBytes-tc.written, disk.RoomBytes-tc.written
					}
					r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "worker", Session: "session", Inventory: &inv, Prewarm: true, PrewarmReceipts: true,
						ParallelBuilds: true, SetupPermits: 6, Environments: maps.Clone(building), LedgerComplete: true,
						Sample: contract.Sample{At: e.clock.Now(), DiskAt: e.clock.Now(), FreeCPUs: 8, Disk: []contract.DiskVolume{disk},
							Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 * gib}, {Name: "cuda:0", CapacityBytes: 8 * gib, FreeBytes: 8 * gib}}}})
					must(t, err)
					return r
				}
				round()
				for _, key := range []string{"a", "b", "c"} {
					e.submit(spec(key))
				}
				for range 4 {
					e.tick()
					if r := round(); r.Recipe != nil {
						building[r.PrepareKey] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, PrepareID: r.PrepareID}
					}
				}
				if len(building) != 3 {
					t.Fatalf("builds under way: %v", building)
				}
				s := spec("job")
				s.Class = tc.class
				j := e.submit(s)
				stops := 0
				for range 6 {
					e.tick()
					r := round()
					if r.Recipe != nil && e.job(j.ID).Attempt == 0 {
						t.Fatalf("a build of %s took the disk back", r.PrepareKey)
					}
					if r.PrepareInstead != "" {
						stops++
						delete(building, r.PrepareInstead)
						// The plan that stopped it is still in force.
						if r = round(); r.Recipe != nil {
							t.Fatalf("a build of %s took the disk back", r.PrepareKey)
						}
					}
				}
				if started := e.job(j.ID).Attempt != 0; stops != tc.stops || started != (tc.stops > 0) {
					t.Fatalf("%d builds stopped, started %t: %+v", stops, started, e.job(j.ID).Reason)
				}
			})
		}
	}
}

// After going back a release, a job has only its saved deadline and the start of
// its pause. Together they must keep its whole window during a build.
func TestBuildWaitIsSavedForAnOlderRelease(t *testing.T) {
	const gib = 1 << 30
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.cfg.Variants = func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
		return []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, CPUCores: 1, Cards: 1, MinDeviceBytes: gib,
			Environment: &contract.EnvironmentRecipe{Key: "slow", Backend: "uv"}}}, nil
	}
	e.reopen()
	inv := inventory
	inv.Kind.Platforms = []string{"cpu", "cuda"}
	inv.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 * gib}}
	building := map[string]contract.EnvironmentPreparation{}
	round := func() contract.CheckinReply {
		r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "worker", Session: "session", Inventory: &inv, Prewarm: true, PrewarmReceipts: true,
			ParallelBuilds: true, SetupPermits: 2, Environments: maps.Clone(building), LedgerComplete: true,
			Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 * gib}, {Name: "cuda:0", CapacityBytes: 8 * gib, FreeBytes: 8 * gib}}}})
		must(t, err)
		return r
	}
	round()
	s := spec("job")
	s.Class, s.StartWindow = "production", "10m"
	j := e.submit(s)
	e.tick()
	r := round()
	if r.PrepareKey != "slow" {
		t.Fatalf("no build offered: %+v", e.job(j.ID).Reason)
	}
	for began := e.clock.Now(); e.clock.Now().Sub(began) < 19*time.Minute; {
		e.clock.Advance(2 * time.Second)
		elapsed := e.clock.Now().Sub(began)
		building["slow"] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, PrepareID: r.PrepareID, BuildElapsed: &elapsed}
		round()
		e.tick()
	}
	saved := e.stored(j.ID)
	if saved.StartWait == nil {
		t.Fatal("the pause was not saved")
	}
	if left := saved.StartBy.Sub(*saved.StartWait); saved.State != contract.StateQueued || left < 8*time.Minute || left > 10*time.Minute {
		t.Fatalf("after 19 minutes of building the %s job has %s of its 10m window saved", saved.State, left)
	}
}

func TestLostEnvironmentBuilder(t *testing.T) {
	for _, tc := range []struct {
		name    string
		clear   bool
		returns string
	}{
		{"retry", false, ""},
		{"clear room", true, ""},
		{"returns building", false, contract.EnvironmentBuilding},
		{"returns ready", false, contract.EnvironmentReady},
		{"returns empty", false, "empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
				vs, err := sizedVariants(s, ext)
				v := &vs[0]
				if s.Class == "production" {
					v.Target.Platform, v.Cards, v.FirstRunDevice = "cuda", 1, 1<<30
					v.Environment = &contract.EnvironmentRecipe{Key: "env", Backend: "npm", LockFile: "package-lock.json", StagingEstimate: 1 << 30}
				} else {
					v.FirstRunHost = 16 << 30
				}
				return vs, err
			}
			r := newRig(t, e)
			machine := func(name string) *station {
				w := gpuStation(r, name, "linux", "amd64", "cuda")
				w.Prewarm, w.PrewarmReceipts = true, true
				return w
			}
			builder := machine("builder")
			builder.report(t)
			must(t, r.SetReceiver(t.Context(), "p", "fixture", contract.Receiver{URL: "https://example.org/completion"}))
			prod := spec("build")
			prod.Class = "production"
			job, err := r.Submit(t.Context(), contract.SubmitRequest{Spec: prod, NotifyTarget: "fixture"})
			must(t, err)
			r.plan(t)
			reply := builder.report(t)
			if reply.PrepareKey != "env" {
				t.Fatalf("first build missing: %+v", r.q.plan.Reasons)
			}
			builder.Environments = map[string]contract.EnvironmentPreparation{"env": {State: contract.EnvironmentBuilding, PrepareID: reply.PrepareID, HeldRAM: 1 << 30}}
			builder.report(t)
			spare := machine("spare")
			spare.Environments = map[string]contract.EnvironmentPreparation{"env": {State: contract.EnvironmentFailed, ShortRAM: 6 << 30, RetryRAM: &contract.BuildRAMWait{Room: 6 << 30, At: r.clock.Now().Add(-time.Minute)}}}
			var attempts []contract.AttemptReport
			if tc.clear {
				low := spec("background")
				low.JobPriority, low.Preemptible, low.AllowedMachines = "low", true, []string{"spare"}
				r.queue(t, low)
				spare.report(t)
				r.plan(t)
				attempts = []contract.AttemptReport{running(spare.start(t))}
				used := map[string]uint64{"ram": 16 << 30}
				spare.Sample.Attempts = []contract.AttemptReading{{Ref: attempts[0].Ref, Footprint: used, HighWater: used, Clean: true}}
				spare.Sample.Pools[0].FreeBytes = 2 << 30
			}
			// Past the check-in allowance, but still within the loss grace.
			r.clock.Advance(r.q.machines["builder"].allowance())
			spare.report(t, attempts...)
			r.plan(t)
			if r.q.machines["builder"].lost || r.q.plan.Build("spare", "env") != nil || len(r.q.plan.Stops) != 0 {
				t.Fatal("replaced a briefly silent builder")
			}
			r.clock.Advance(machineLossGrace)
			spare.report(t, attempts...)
			hinted := watchHints(t, r.q, spare.Checkin)
			r.plan(t)
			hinted(1)
			if !r.q.machines["builder"].lost {
				t.Fatal("builder not lost")
			}
			if tc.clear {
				if d := find(spare.report(t, attempts...), contract.ActStop); d == nil || d.Ref != attempts[0].Ref {
					t.Fatalf("no stop for build: %+v", r.q.plan.Stops)
				}
				return
			}
			if r.q.plan.Build("spare", "env") == nil {
				t.Fatalf("no retry after loss: %+v", r.q.plan.Reasons[job.ID])
			}
			if tc.returns != "" {
				returnBuilder(t, builder, "env", tc.returns)
			}
			// The spare can check in before the planner sees the builder's return.
			want := tc.returns == "" || tc.returns == "empty"
			if got := spare.report(t).PrepareKey; (got == "env") != want {
				t.Fatalf("offered %q, want retry %v", got, want)
			}
			if tc.returns == contract.EnvironmentBuilding {
				r.plan(t)
				if r.q.plan.Build("spare", "env") != nil {
					t.Fatal("duplicate work after replanning")
				}
			}
		})
	}
}

func returnBuilder(t *testing.T, builder *station, key, state string) {
	t.Helper()
	if state != contract.EnvironmentBuilding {
		builder.Environments = nil
	}
	if state == contract.EnvironmentReady {
		builder.Ready = []string{key}
	}
	builder.report(t)
}
