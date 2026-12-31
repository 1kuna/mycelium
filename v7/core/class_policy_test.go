package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/store"
)

const classMachinePolicy = `version: 1
projects:
  p:
    allowed_machines: [worker, peer]
    classes:
      production: {allowed_machines: [peer, outside]}
      deadline: {allowed_machines: [peer]}
`

func TestProjectClassPolicyValidation(t *testing.T) {
	t.Parallel()
	for _, rule := range []string{
		"prodcution: {allowed_machines: [peer]}",
		"production: {allowed_machines: []}",
		"production: {allowed_machines: null}",
		"production: {}",
		"production: {allowed_machines: [' ']}",
		"production: {allow: [peer]}",
	} {
		t.Run(rule, func(t *testing.T) {
			if _, err := parsePolicy([]byte("version: 1\nprojects:\n  p:\n    classes:\n      " + rule)); code(err) != contract.CodeRequestInvalid {
				t.Fatalf("accepted invalid class policy: %v", err)
			}
		})
	}
	for _, rule := range []string{"{classes: [prodcution]}", "{classes: []}", "{}", "{allow: [production]}"} {
		if _, err := parsePolicy([]byte("version: 1\nprojects: {}\nmachines:\n  worker: " + rule)); code(err) != contract.CodeRequestInvalid {
			t.Errorf("accepted machine rule %s: %v", rule, err)
		}
	}
	p, err := parsePolicy([]byte(classMachinePolicy))
	must(t, err)
	for _, tc := range []struct {
		spec contract.Spec
		want []string
	}{
		{contract.Spec{Project: "p"}, []string{"worker", "peer"}},
		{contract.Spec{Project: "p", Class: "production"}, []string{"peer"}},
		{contract.Spec{Project: "p", Priority: "deadline"}, []string{"peer"}},
		{contract.Spec{Project: "p", Class: "production", AllowedMachines: []string{"worker", "outside"}}, []string{}},
		{contract.Spec{Project: "other", Class: "production"}, nil},
	} {
		got := p.AllowedMachines(tc.spec)
		if (got == nil) != (tc.want == nil) || !slices.Equal(got, tc.want) {
			t.Errorf("%+v: got %#v, want %#v", tc.spec, got, tc.want)
		}
	}
}

func TestProjectClassPolicy(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	ctx := t.Context()
	w, peer := r.station("worker"), r.station("peer")
	w.SetupPermits, peer.SetupPermits = 1, 1
	w.report(t)
	s := spec("train")
	s.Class, s.SubmissionKey = "production", "fanout"
	s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
	s.FanOut = &contract.FanOut{MaxConcurrency: 2, Pieces: []contract.FanOutPiece{{Key: "one"}, {Key: "two"}}}
	s.Files = contract.FileManifest{"data": ref(1)}
	r.blobs.add(ref(1))
	parent := r.queue(t, s)
	r.plan(t)
	active := w.start(t)
	w.report(t, running(active))
	r.plan(t)
	var granted contract.Job
	for _, id := range parent.FanOut.Children {
		if id != active.Job {
			granted = r.read(t, id)
		}
	}
	if granted.Attempt != 1 {
		t.Fatalf("expected the sibling's first grant: %+v", granted)
	}
	peer.report(t)

	policy, err := r.SetPolicy(ctx, []byte(classMachinePolicy), 0)
	must(t, err)
	if policy.Revision != 1 {
		t.Fatalf("revision %d", policy.Revision)
	}
	if _, err := r.SetPolicy(ctx, []byte(DefaultPolicy), 0); code(err) != contract.CodePolicyRevision {
		t.Fatalf("stale policy write: %v", err)
	}
	bound := s
	bound.FanOut, bound.SubmissionKey = nil, ""
	bound.AllowedMachines = []string{"worker", "outside"}
	if _, err := r.Submit(ctx, contract.SubmitRequest{Spec: bound}); code(err) != contract.CodeNoQualifiedTarget {
		t.Fatalf("disjoint placement should be refused: %v", err)
	}
	if reply := w.idle(t, running(active)); len(reply.Stale) != 0 || find(reply, contract.ActStop) != nil {
		t.Fatalf("policy moved running work: %+v", reply)
	}
	r.restart(t)
	w.report(t, running(active))
	peer.report(t)
	current, _, err := r.Policy(ctx)
	must(t, err)
	if current.Revision != 1 || !slices.Equal(current.AllowedMachines(s), []string{"peer"}) {
		t.Fatalf("policy lost after restart: %+v", current)
	}
	if replay := r.queue(t, s); replay.ID != parent.ID || len(replay.Spec.AllowedMachines) != 0 {
		t.Fatalf("policy rewrote a bound submission: %+v", replay)
	}
	experiment := spec("compare")
	experiment.Needs.CPUCores, experiment.Needs.MemoryGB = 1, 1
	experiment.AllowedMachines = []string{"worker"}
	experimentID := r.queue(t, experiment).ID
	r.plan(t)
	w.idle(t, running(active))
	if j := r.read(t, experimentID); j.Hold == nil || !strings.Contains(j.Hold.Detail, "production") {
		t.Fatalf("want a production wait, got %+v", j.Hold)
	}
	next := peer.start(t)
	if next.Job != granted.ID || next.Attempt <= granted.Attempt {
		t.Fatalf("replacement reused a withdrawn grant: old attempt %d new %v", granted.Attempt, next)
	}
	w.finish(t, contract.AttemptResult{Ref: active, Success: true, Released: true})
	r.clock.Advance(time.Minute)
	w.report(t)
	peer.report(t, running(next))
	r.plan(t)
	if got := w.start(t); got.Job != experimentID {
		t.Fatalf("worker started %v, want the experiment", got)
	}
	if child := r.read(t, active.Job); child.State != contract.StateSucceeded || child.Starts != 1 {
		t.Fatalf("active child lost its custody: %+v", child)
	}
}

// A machine that takes only some classes refuses the rest from any project,
// also one no policy names.
func TestMachineClasses(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	ctx := t.Context()
	w := r.station("worker")
	w.report(t)
	s := spec("suite")
	s.Project, s.Class = "nobody-listed-this", "test"
	s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
	pinned := s
	pinned.AllowedMachines = []string{"worker"}
	stuck := r.queue(t, pinned).ID // first, so that the other may not share its answer
	r.clock.Advance(time.Second)
	open := r.queue(t, s).ID
	p, err := r.SetPolicy(ctx, []byte("version: 1\nmachines: {worker: {classes: [production]}}"), 0)
	must(t, err)
	if p.Warning != "" {
		t.Errorf("a machine that joined is called unknown: %s", p.Warning)
	}
	const why = "the policy lets worker take only production jobs, and this one is test"
	named := func() {
		t.Helper()
		r.plan(t)
		w.idle(t)
		view, err := r.View(ctx)
		must(t, err)
		for _, id := range []string{stuck, open} {
			if got := view.Plan.Reasons[id]; got.Code != contract.ReasonCantRunAnywhere || !strings.Contains(got.Detail, why) {
				t.Errorf("the reason does not name the rule: %+v", got)
			}
		}
		if got := previewSpec(t, view, s); len(got.Resolved) != 0 || len(got.Targets) != 1 || got.Targets[0].Reason != why {
			t.Errorf("resolve does not name the rule: %+v", got)
		}
	}
	named()
	if _, err := r.Submit(ctx, contract.SubmitRequest{Spec: pinned}); code(err) != contract.CodeNoQualifiedTarget || !strings.Contains(err.Error(), why) {
		t.Errorf("a pin to a closed machine: %v", err)
	}
	r.restart(t)
	named()
	peer := r.station("peer")
	peer.report(t)
	r.plan(t)
	if got := peer.start(t); got.Job != open {
		t.Errorf("the open machine started %v", got)
	}
	s.Class = "production"
	production := r.queue(t, s).ID
	r.plan(t)
	w.report(t) // whichever machine is better, the closed one may take it
	if view, err := r.View(ctx); err != nil || len(previewSpec(t, view, s).Resolved) != 2 {
		t.Errorf("production job %s can't use both machines: %v", production, err)
	}

	r.clock.Advance(24 * time.Hour) // both machines are offline
	p, err = r.SetPolicy(ctx, []byte("version: 1\nmachines: {worker: {classes: [production]}, wroker: {classes: [production]}}"), 1)
	must(t, err)
	if !strings.Contains(p.Warning, "no machine named wroker has joined") || !strings.Contains(p.Warning, "Joined: peer, worker") {
		t.Errorf("a misspelled machine: %q", p.Warning)
	}
}

// Files and an environment being prepared ahead of a job stop at once when
// a policy or a parity ruling takes the machine away, and start again when
// it comes back.
func TestStagingWithdrawal(t *testing.T) {
	t.Parallel()
	for by, policy := range map[string]string{"timed hold": "hold", "policy": classMachinePolicy, "machine classes": "version: 1\nmachines: {worker: {classes: [experiment]}}", "parity": ""} {
		t.Run(by, func(t *testing.T) {
			testStagingWithdrawal(t, liveRig(t), policy)
		})
	}
}

func testStagingWithdrawal(t *testing.T, r *rig, policy string) {
	parity := policy == ""
	ctx := t.Context()
	w := r.station("worker")
	w.Prewarm, w.PrewarmReceipts, w.SetupPermits = true, true, 1
	w.Inventory.Kind.Platforms = []string{"cpu", "cuda"}
	w.Inventory.Kind.MemoryLayout = "discrete"
	w.Inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 << 30}}
	w.Sample.Pools = append(w.Sample.Pools, contract.Pool{Name: "cuda:0", CapacityBytes: 24 << 30, FreeBytes: 24 << 30})
	w.Sample.Disk = []contract.DiskVolume{
		{ID: "state", StateRoot: true, TotalBytes: 100 << 30, FreeBytes: 80 << 30, RoomBytes: 40 << 30, LentBytes: 60 << 30},
		{ID: "cache", CacheRoot: true, TotalBytes: 100 << 30, FreeBytes: 80 << 30, RoomBytes: 40 << 30, LentBytes: 60 << 30},
	}
	check := func() contract.CheckinReply {
		t.Helper()
		w.Sample.DiskAt = r.clock.Now()
		return w.report(t)
	}
	replan := func() contract.Plan {
		t.Helper()
		r.clock.Advance(time.Second)
		must(t, r.Tick(ctx))
		view, err := r.View(ctx)
		must(t, err)
		return view.Plan
	}
	inventory := w.Inventory
	check()
	bundle := demandBundle(1)
	bundle.Files["extension.yaml"] = bytes.ReplaceAll(bundle.Files["extension.yaml"], []byte("platform: cpu"), []byte("platform: cuda"))
	approval := contract.ParityApproval{Project: "p", Work: "extension:shared", Kind: "cuda", Evidence: "comparison"}
	if parity {
		addAlternateArchitecture(bundle)
		must(t, r.SetParity(ctx, approval, false))
	}
	_, err := r.AddExtension(ctx, bundle)
	must(t, err)
	s := spec()
	s.Class, s.Extension = "production", "shared@1"
	s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
	s.Files = contract.FileManifest{"source": ref(1)}
	r.blobs.add(ref(1))
	job := r.queue(t, s)
	if p := replan(); buildOn(p, w.Machine) == nil || p.Prefetch[w.Machine] != job.ID {
		t.Fatalf("missing preparation and prefetch in the original plan: %+v", p)
	}

	staged := func(reply contract.CheckinReply) {
		t.Helper()
		if reply.Recipe == nil || reply.Prefetch != job.ID {
			t.Fatalf("eligible worker did not receive planned staging: %+v", reply)
		}
	}
	offer := check()
	staged(offer)
	request := contract.PrefetchRequest{Machine: w.Machine, Session: w.Session, Ledger: w.Ledger, Job: job.ID}
	server := httptest.NewServer(api.Handler(r.Queue, r.blobs, api.Options{Token: "test"}))
	defer server.Close()
	c, err := client.New(client.Config{Queue: server.URL, Token: "test"})
	must(t, err)
	public, err := c.Job(ctx, job.ID, "")
	must(t, err)
	if len(public.Spec.Files) != 0 {
		t.Fatal("input manifest exposed in public job")
	}
	inputs, err := c.FetchPrefetch(ctx, request)
	must(t, err)
	if len(inputs.Inputs) != 1 || inputs.Inputs["source"] != ref(1) {
		t.Fatalf("worker inputs: %+v", inputs)
	}
	withdrawn := func() {
		t.Helper()
		got, err := r.FetchPrefetch(ctx, request)
		if !errors.Is(err, contract.ErrStale) || len(got.Inputs) != 0 {
			t.Fatalf("withdrawn prefetch: %+v %v", got, err)
		}
		// First from the plan that chose it, then from the next one.
		for range 2 {
			if got := check(); got.Recipe != nil || got.PrepareKey != "" || got.Prefetch != "" {
				t.Fatalf("staging on a withdrawn route: %+v", got)
			}
			if p := replan(); buildOn(p, w.Machine) != nil || p.Prefetch[w.Machine] != "" {
				t.Fatalf("new plan stages on a withdrawn route: %+v", p)
			}
		}
	}
	if policy == "hold" {
		req := timedHold(r)
		req.Yes, req.Hold.BlockProduction = true, true
		state, err := r.SetHostOff(ctx, req)
		must(t, err)
		planner := r.q.cfg.Planner
		r.q.cfg.Planner = &brittle{Planner: planner, plans: true}
		replan()
		r.q.cfg.Planner = planner
		withdrawn()
		_, err = r.SetHostOff(ctx, contract.HostOff{Machine: w.Machine, Action: "lift", Lift: state.Holds[0].ID})
		must(t, err)
		replan()
		staged(check())
		return
	}
	if !parity {
		_, err = r.SetPolicy(ctx, []byte(policy), 0)
		must(t, err)
		withdrawn()
		_, err = r.SetPolicy(ctx, []byte(DefaultPolicy), 1)
		must(t, err)
		replan()
		staged(check())
		return
	}
	must(t, r.SetParity(ctx, approval, true))
	withdrawn()
	r.restart(t)
	w.Inventory = inventory
	check()
	must(t, r.SetParity(ctx, approval, false))
	s.Class = "experiment"
	peer := r.queue(t, s)
	if target := replan().PrewarmTargets[job.ID]; !target.MatchesKind(approval.Kind) {
		t.Fatalf("missing approved build lane: %+v", target)
	}
	offer = check()
	staged(offer)
	// A failed build can arrive before withdrawal and settle afterward.
	if offer.PrepareID == "" || offer.PrepareKey == "" {
		t.Fatal("missing build receipt")
	}
	w.Environments = map[string]contract.EnvironmentPreparation{
		offer.PrepareKey: {PrepareID: offer.PrepareID, State: contract.EnvironmentFailed,
			Cause: &contract.Cause{Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticHashMismatch}},
	}
	check()
	must(t, r.SetParity(ctx, approval, true))
	replan()
	if waiting := r.read(t, job.ID); waiting.Losses != 0 || waiting.State != contract.StateQueued {
		t.Fatalf("withdrawn route spent a retry: state=%s losses=%d", waiting.State, waiting.Losses)
	}
	if other := r.read(t, peer.ID); other.Losses != 1 {
		t.Fatalf("shared failure should charge eligible peer exactly once: losses=%d", other.Losses)
	}
}

func addAlternateArchitecture(bundle contract.Extension) {
	doc := bundle.Files["extension.yaml"]
	variant := doc[bytes.Index(doc, []byte("  - target:")):]
	bundle.Files["extension.yaml"] = append(doc, bytes.ReplaceAll(variant, []byte("amd64"), []byte("arm64"))...)
}

func checkParityPreview(t *testing.T, view contract.View, class string, approved bool) {
	t.Helper()
	s := spec()
	s.Class, s.Extension = class, "shared@1"
	s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
	r := previewSpec(t, view, s)
	if approved {
		if len(r.Resolved) == 0 || r.Hold != nil {
			t.Errorf("missing %s target: %+v", class, r)
		}
	} else if len(r.Resolved) != 0 || r.Hold == nil || r.Hold.Kind != contract.ReasonParityRequired ||
		!strings.Contains(r.Hold.Next, "myce parity add") || !strings.Contains(r.Hold.Reason, "linux/amd64/cpu") {
		t.Errorf("missing production approval: resolved %v, hold %+v", r.Resolved, r.Hold)
	}
}

func TestStandaloneProductionParitySnapshot(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.q.cfg.Register = environment.Register
	e.checkin("worker", "session")
	bundle := demandBundle(1)
	addAlternateArchitecture(bundle)
	_, err := e.q.AddExtension(e.ctx, bundle)
	must(t, err)
	approval := contract.ParityApproval{Project: "p", Work: "extension:shared", Kind: "linux/*/cpu", Evidence: "hidden-comparison-id"}
	must(t, e.q.SetParity(e.ctx, approval, false))
	approved, err := e.q.View(e.ctx)
	must(t, err)
	must(t, e.q.SetParity(e.ctx, approval, true))
	approval.Project = "private-unrelated-project"
	must(t, e.q.SetParity(e.ctx, approval, false))
	removed, err := e.q.View(e.ctx)
	must(t, err)
	checkParityPreview(t, approved, "production", true)
	checkParityPreview(t, removed, "production", false)
	checkParityPreview(t, removed, "experiment", true)
	for _, tc := range []struct {
		view contract.View
		want string
	}{{approved, "recorded"}, {removed, "missing"}} {
		body := []byte(`{"spec":{"project":"p","extension":"shared@1","class":"production"},"coverage":true}`)
		out, err := environment.Portability(e.ctx, body, tc.view)
		must(t, err)
		report := out.(environment.PortabilityReport)
		if !report.ParityChecked || len(report.Targets) == 0 || len(report.Targets[0].Hosts) != 1 {
			t.Fatalf("missing coverage: %+v", report)
		}
		h := report.Targets[0].Hosts[0]
		if h.Parity != tc.want || strings.Contains(h.Admission, "missing production approval") != (tc.want == "missing") {
			t.Errorf("want %s, got %+v", tc.want, h)
		}
		raw, err := json.Marshal(report)
		must(t, err)
		if bytes.Contains(raw, []byte(approval.Evidence)) || bytes.Contains(raw, []byte(approval.Project)) {
			t.Fatal("portability disclosed approval records")
		}
	}
}

// Production starts only where its output was approved. A grant whose approval
// is withdrawn before the worker hears of it never starts, also after a
// restart, while other work still may.
func TestProductionParityWithdrawnBeforeStart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := liveRig(t)
	w := r.station("worker")
	w.report(t)
	bundle := demandBundle(1)
	addAlternateArchitecture(bundle)
	_, err := r.AddExtension(ctx, bundle)
	must(t, err)
	submit := func(class string) string {
		t.Helper()
		s := spec()
		s.Class, s.Extension = class, "shared@1"
		s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
		return r.queue(t, s).ID
	}
	id := submit("production")
	replan := func() contract.Plan {
		t.Helper()
		r.plan(t)
		view, err := r.View(ctx)
		must(t, err)
		checkParityPreview(t, view, "production", view.Plan.Reasons[id].Code != contract.ReasonParityRequired)
		return view.Plan
	}
	approval := contract.ParityApproval{Project: "p", Work: "extension:shared", Kind: "arm", Evidence: "comparison"}
	must(t, r.SetParity(ctx, approval, false))
	if p := replan(); p.Reasons[id].Code != contract.ReasonParityRequired || len(p.Starts) != 0 {
		t.Fatalf("wrong architecture admitted: %+v", p)
	}
	approval.Kind = "linux,x86,cpu"
	must(t, r.SetParity(ctx, approval, false))
	if p := replan(); len(p.Starts) != 1 || p.Starts[0].Job != id {
		t.Fatalf("approval failed to wake queued work: %+v", p)
	}
	must(t, r.SetParity(ctx, approval, true))
	w.idle(t)
	r.restart(t)
	w.idle(t)
	experiment := submit("experiment")
	if p := replan(); len(p.Starts) != 1 || p.Starts[0].Job != experiment || p.Reasons[id].Code != contract.ReasonParityRequired {
		t.Fatalf("restart or non-production eligibility: %+v", p)
	}
}

func TestStandalonePrefetchInputs(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.blobs.add(ref(1), ref(2), ref(3))
	producer := spec("produce")
	producer.Outputs = map[string]string{"out": "out"}
	parent := e.submit(producer)
	active := e.start("m1", "s1")
	must(t, e.complete("m1", "s1", active, true, "", contract.FileManifest{"out": ref(3)}))
	consumer := spec("consume")
	consumer.After = &contract.PieceDependency{Job: parent.ID, Outputs: map[string]string{"bound": "out"}}
	consumer.Files = contract.FileManifest{contract.SourceBundle: ref(1), "data": ref(2)}
	consumer.SharedInputs = map[string]contract.SharedInput{"archive": {NAS: "fixture", Manifest: contract.FileManifest{"record": ref(1)}}}
	consumer.ModelSnapshots = map[string]contract.ModelSnapshot{"model": {Repo: "fixture/tiny", Revision: strings.Repeat("a", 40), Files: []string{"model.bin"}}}
	// This test supplies the prefetch decision. A background pass would
	// grant the consumer to the idle producer or replace the supplied hint.
	e.q.planMu.Lock()
	defer e.q.planMu.Unlock()
	job := e.submit(consumer)
	report := workerReport()
	report.Sample.At = e.clock.Now()
	report.Sample.InputFetch = &contract.InputFetch{}
	_, err := e.q.Checkin(t.Context(), report)
	must(t, err)
	e.q.mu.Lock()
	e.q.plan.Prefetch = map[string]string{report.Machine: job.ID}
	e.q.plan.PublicModelsOnly = map[string]bool{report.Machine: true}
	e.q.mu.Unlock()
	r := contract.PrefetchRequest{Machine: report.Machine, Session: report.Session, Ledger: report.Ledger, Job: job.ID}
	inputs, err := e.q.FetchPrefetch(t.Context(), r)
	must(t, err)
	if inputs.AllowGatedModels || inputs.Source == nil || *inputs.Source != ref(1) || len(inputs.Inputs) != 2 || inputs.Inputs["data"] != ref(2) || inputs.Inputs["bound"] != ref(3) ||
		inputs.SharedInputs["archive"].Manifest["record"] != ref(1) || inputs.Models["model"].Repo != "fixture/tiny" {
		t.Fatalf("wrong launch inputs: %+v", inputs)
	}
	writing, release, unlocked := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		e.q.mu.Lock()
		e.q.mu.outside(func() { close(writing); <-release })
		e.q.mu.Unlock()
		close(unlocked)
	}()
	<-writing
	read := make(chan error, 1)
	go func() {
		_, err := e.q.FetchPrefetch(t.Context(), r)
		read <- err
	}()
	select {
	case err := <-read:
		close(release)
		<-unlocked
		must(t, err)
	case <-time.After(5 * time.Second):
		close(release)
		<-unlocked
		t.Fatal("the prefetch waited for an unrelated decision")
	}
	e.q.mu.Lock()
	delete(e.q.plan.PublicModelsOnly, report.Machine)
	e.q.mu.Unlock()
	if got, err := e.q.FetchPrefetch(t.Context(), r); err != nil || !got.AllowGatedModels {
		t.Fatalf("existing transfer lost its explicit permission: %+v %v", got, err)
	}
	e.q.mu.Lock()
	e.q.plan.PublicModelsOnly[report.Machine] = true
	e.q.mu.Unlock()
	for _, change := range []func(*contract.PrefetchRequest){
		func(r *contract.PrefetchRequest) { r.Job = parent.ID },
		func(r *contract.PrefetchRequest) { r.Session = "old" },
		func(r *contract.PrefetchRequest) { r.Ledger = "old" },
		func(r *contract.PrefetchRequest) { r.Machine = "peer" },
	} {
		stale := r
		change(&stale)
		if got, err := e.q.FetchPrefetch(t.Context(), stale); !errors.Is(err, contract.ErrStale) || got.Source != nil || len(got.Inputs) != 0 {
			t.Fatalf("unexpected prefetch %+v: %+v %v", stale, got, err)
		}
	}

	for _, failed := range []string{job.ID, "other", "other"} {
		report.Sample.InputFetch = &contract.InputFetch{Failed: failed}
		reply, err := e.q.Checkin(t.Context(), report)
		must(t, err)
		if reply.Prefetch != "" {
			t.Fatal("reissued refused hint", reply.Prefetch)
		}
	}
	report.Sample.InputFetch = nil
	_, err = e.q.Checkin(t.Context(), report)
	must(t, err)
	if _, err = e.q.FetchPrefetch(t.Context(), r); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("older worker could fetch restricted inputs: %v", err)
	}
	report.Inventory.StorageRole = contract.NoRetainedData
	_, err = e.q.Checkin(t.Context(), report)
	must(t, err)
	if _, err = e.q.FetchPrefetch(t.Context(), r); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("nonretaining worker fetched inputs: %v", err)
	}
}

func TestPrefetchChecksCommittedFences(t *testing.T) {
	for _, name := range []string{"cancel", "worker replacement", "policy change", "standby save replacement"} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.q.planMu.Lock()
			defer e.q.planMu.Unlock()
			job := e.submit(spec("true"))
			report := workerReport()
			_, err := e.q.Checkin(t.Context(), report)
			must(t, err)
			r := contract.PrefetchRequest{Machine: report.Machine, Session: report.Session, Ledger: report.Ledger, Job: job.ID}
			e.q.mu.Lock()
			if name == "standby save replacement" {
				j := e.q.jobs[job.ID]
				j.Checkpoint = &store.Checkpoint{Program: true, Generation: 1, Files: contract.FileManifest{contract.ProgramPart(1, 0): ref(1)}}
				e.q.standbySaves = map[string]*store.Checkpoint{job.ID: j.Checkpoint}
				r.Job += "@1"
			}
			e.q.plan.Prefetch = map[string]string{report.Machine: r.Job}
			e.q.mu.Unlock()
			_, err = e.q.FetchPrefetch(t.Context(), r)
			must(t, err)
			base := e.q.eventCursor()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			stream, err := e.q.Events(ctx, base)
			must(t, err)
			resume := make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			e.q.db.Subscribe(func(store.Commit) { <-resume })
			done := make(chan error, 1)
			go func() {
				var err error
				switch name {
				case "cancel":
					_, err = e.q.Cancel(t.Context(), job.ID)
				case "worker replacement":
					report.Session, report.PreviousSession = "replacement", report.Session
					_, err = e.q.Checkin(t.Context(), report)
				case "policy change":
					_, err = e.q.SetPolicy(t.Context(), []byte("version: 1\nprojects: {p: {allowed_machines: [peer]}}\n"), 0)
				case "standby save replacement":
					e.q.mu.Lock()
					err = e.q.tx(func(w *txn) error {
						w.job(job.ID).Checkpoint = &store.Checkpoint{Program: true, Generation: 2, Files: contract.FileManifest{contract.ProgramPart(2, 0): ref(2)}}
						return nil
					})
					e.q.mu.Unlock()
				}
				done <- err
			}()
			select {
			case event := <-stream.Events:
				if event.Seq <= base {
					t.Fatalf("wrong durable change: %+v", event)
				}
			case err := <-done:
				t.Fatalf("the mutation returned before its durable event: %v", err)
			case <-ctx.Done():
				t.Fatal("the durable change was not visible in the event stream")
			}
			read := make(chan error, 1)
			go func() {
				_, err := e.q.FetchPrefetch(ctx, r)
				read <- err
			}()
			select {
			case err := <-read:
				if !errors.Is(err, contract.ErrStale) {
					t.Errorf("old hint after the durable event but before publication: %v", err)
				}
			case <-ctx.Done():
				t.Error("prefetch waited for memory publication")
			}
			release()
			must(t, <-done)
			if _, err := e.q.FetchPrefetch(t.Context(), r); !errors.Is(err, contract.ErrStale) {
				t.Fatalf("old hint after %s: %v", name, err)
			}
		})
	}
}

type interleavedPolicyQueue struct {
	*Queue
}

const replacementPolicy = "version: 1\nprojects: {second: {weight: 2}}\n"

func (q interleavedPolicyQueue) SetPolicy(ctx context.Context, yaml []byte, expected uint64) (contract.Policy, error) {
	p, err := q.Queue.SetPolicy(ctx, yaml, expected)
	if err == nil {
		// Commit a second writer before the first handler sends its response.
		_, err = q.Queue.SetPolicy(ctx, []byte(replacementPolicy), p.Revision)
	}
	return p, err
}

func TestPolicyWriteReplyKeepsItsCommittedDocument(t *testing.T) {
	e := newEnv(t)
	handler := api.Handler(interleavedPolicyQueue{e.q}, e.blobs, api.Options{Token: "fixture"})
	for i, yaml := range []string{classMachinePolicy, ""} {
		expected := uint64(i * 2)
		body, err := json.Marshal(contract.PolicyUpdate{ExpectedRevision: &expected, YAML: yaml})
		must(t, err)
		req := httptest.NewRequest("PUT", "/api/policy", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer fixture")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatalf("policy update status %d: %s", w.Code, w.Body.String())
		}
		var got contract.PolicyDocument
		must(t, json.Unmarshal(w.Body.Bytes(), &got))
		if yaml == "" {
			yaml = DefaultPolicy
		}
		if got.Revision != expected+1 || got.YAML != yaml {
			t.Errorf("first writer got revision %d with YAML %q, want revision %d with %q", got.Revision, got.YAML, expected+1, yaml)
		}
		current, doc, err := e.q.Policy(t.Context())
		must(t, err)
		if current.Revision != expected+2 || string(doc) != replacementPolicy {
			t.Fatalf("second writer did not commit: revision %d with YAML %q", current.Revision, doc)
		}
	}
}

// A worker can collect an older unsent grant and a new production grant
// in the same check-in. The older one must not get the first slot.
func TestProductionBeforeFirstOffer(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	w := r.station("worker")
	w.SetupPermits = 4
	w.report(t)
	submit := func(class string) string {
		s := spec(class)
		s.Class, s.Needs.CPUCores, s.Needs.MemoryGB = class, 1, 1
		id := r.queue(t, s).ID
		r.plan(t)
		return id
	}
	job := submit("experiment")
	if j := r.read(t, job); j.Attempt != 1 {
		t.Fatalf("missing initial grant: %d", j.Attempt)
	}
	prod := submit("production")
	ref := w.start(t)
	if ref.Job != prod {
		t.Fatalf("stale offer %+v", ref)
	}
	w.finish(t, contract.AttemptResult{Ref: ref, Success: true, Released: true})
	r.restart(t)
	r.clock.Advance(58 * time.Second)
	w.report(t)
	r.plan(t)
	if r.read(t, job).Attempt != 1 {
		t.Fatal("restart lost production priority")
	}
	r.plan(t)
	if ref := w.start(t); ref.Job != job || ref.Attempt != 2 {
		t.Fatalf("withdrawn work lost: %+v", ref)
	}
}

func TestProductionHelper(t *testing.T) {
	r := liveRig(t)
	w := r.station("worker")
	w.SetupPermits = 4
	w.report(t)
	s := spec("prod")
	s.Class, s.Needs.CPUCores, s.Needs.MemoryGB = "production", 1, 1
	r.queue(t, s)
	r.plan(t)
	a := w.start(t)
	w.report(t, running(a))
	helper := spec("helper")
	helper.Needs.CPUCores, helper.Needs.MemoryGB = 1, 1
	helper.Outputs = map[string]string{"out.json": "results"}
	id := r.queue(t, helper).ID
	r.queue(t, forProductionAfter(id, ""))
	r.plan(t)
	if ref := w.start(t, running(a)); ref.Job != id {
		t.Fatal(ref)
	}
}

func TestProductionClearingRoomBeforeOffer(t *testing.T) {
	r := liveRig(t)
	w := r.station("worker")
	w.SetupPermits = 4
	w.report(t)
	submit := func(name, class string, ram int) string {
		s := spec(name)
		s.Class, s.Needs.CPUCores, s.Needs.MemoryGB = class, 1, float64(ram)
		s.Preemptible = name == "holder"
		id := r.queue(t, s).ID
		r.plan(t)
		return id
	}
	submit("holder", "experiment", 20)
	a := w.start(t)
	w.Sample.Pools[0].FreeBytes = 10 << 30
	used := map[string]uint64{"ram": 20 << 30}
	w.Sample.Attempts = []contract.AttemptReading{{Ref: a, Footprint: used, HighWater: used, Clean: true}}
	w.report(t, running(a))
	id := submit("other", "experiment", 1)
	if r.read(t, id).Attempt != 1 {
		t.Fatal("no pending grant")
	}
	prod := submit("prod", "production", 18)
	if r.q.jobs[prod].Opening == nil {
		t.Fatalf("no opening: %+v", r.q.plan.Reasons)
	}
	reply := w.idle(t, running(a))
	if find(reply, contract.ActStop) == nil {
		t.Fatalf("no stop: %+v", reply.Directives)
	}
}

func TestProductionBuildDelivery(t *testing.T) {
	for _, buildProd := range []bool{true, false} {
		e := newEnv(t)
		e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
			vs, err := sizedVariants(s, ext)
			if s.Name == "build" {
				vs[0].Target.Platform, vs[0].Cards, vs[0].FirstRunDevice = "cuda", 1, 1<<30
				vs[0].Environment = &contract.EnvironmentRecipe{Key: "env", Backend: "npm", LockFile: "package-lock.json", StagingEstimate: 1 << 30}
			}
			return vs, err
		}
		r := newRig(t, e)
		w := gpuStation(r, "worker", "linux", "amd64", "cuda")
		w.Prewarm, w.PrewarmReceipts, w.SetupPermits = true, true, 4
		w.report(t)
		submit := func(name, class string) string {
			s := spec(name)
			s.Name, s.Class = name, class
			id := r.queue(t, s).ID
			r.plan(t)
			return id
		}
		if buildProd {
			id := submit("cpu", "experiment")
			if r.read(t, id).Attempt != 1 {
				t.Fatal("no stale grant")
			}
			submit("build", "production")
			if reply := w.idle(t); reply.PrepareKey != "env" {
				t.Fatalf("missing production build: %+v", r.q.plan.Reasons)
			}
		} else {
			submit("build", "experiment")
			old := r.q.plan.Build("worker", "env")
			if old == nil {
				t.Fatalf("missing ordinary build: %+v", r.q.plan.Reasons)
			}
			submit("cpu", "production")
			// Replay the earlier build at handover, on a worker without a volume ledger.
			r.q.plan.Builds["worker"] = []*contract.Build{old}
			if reply := w.report(t); reply.PrepareKey != "" || find(reply, contract.ActStart) == nil {
				t.Fatalf("stale build %q, directives %+v", reply.PrepareKey, reply.Directives)
			}
		}
	}
}

func TestProductionWaitSurvivesWithdrawal(t *testing.T) {
	r := liveRig(t)
	w := r.station("worker")
	w.SetupPermits = 4
	w.report(t)
	submit := func(class string) string {
		s := spec(class)
		s.Class, s.Needs.CPUCores, s.Needs.MemoryGB = class, 1, 1
		return r.queue(t, s).ID
	}
	submit("production")
	r.plan(t)
	prod := running(w.start(t))
	w.report(t, prod)
	id := submit("experiment")
	since := r.read(t, id).WaitingSince
	r.clock.Advance(time.Hour)
	w.report(t, prod)
	r.plan(t)
	if r.read(t, id).Attempt != 1 {
		t.Fatal("no grant after an hour")
	}
	free := w.Sample.Pools[0].FreeBytes
	w.Sample.Pools[0].FreeBytes = 0
	w.idle(t, prod)
	w.Sample.Pools[0].FreeBytes = free
	w.report(t, prod)
	r.plan(t)
	if got := r.read(t, id); !got.WaitingSince.Equal(since) || got.Attempt != 2 {
		t.Fatalf("withdrawal restarted wait: since %v, attempt %d, reason %v", got.WaitingSince, got.Attempt, got.Reason)
	}
	if ref := w.start(t, prod); ref.Job != id {
		t.Fatal(ref)
	}
}
