package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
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

func TestReturnedMemberProjectClassPolicy(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	open, generation := returnedMemberFixture(t, e.cfg)
	m, closeMember := open()
	worker, peer := workerRound(1), workerRound(1)
	peer.Machine, peer.Session, peer.Ledger = "peer", "peer-session", "peer-ledger"
	check := func(c *contract.Checkin) contract.CheckinReply {
		t.Helper()
		c.ControlBytes, c.TerminalGeneration = contract.ControlBytes, generation.Generation
		c.SetupPermits = 1
		c.Sample.At, c.Sample.Sequence = e.clock.Now(), c.Round
		reply, err := m.Checkin(ctx, *c)
		must(t, err)
		c.Round++
		c.Inventory = nil
		return reply
	}
	replan := func() {
		t.Helper()
		e.clock.Advance(time.Second)
		must(t, m.Tick(ctx))
	}
	offer := func(c *contract.Checkin, ids []string) contract.LaunchVersion {
		t.Helper()
		reply := check(c)
		if len(reply.Offers) != 1 || !slices.Contains(ids, reply.Offers[0].Ref.Job) {
			t.Fatalf("expected one offer from %v on %s, got %+v", ids, c.Machine, reply.Offers)
		}
		return reply.Offers[0]
	}
	start := func(c *contract.Checkin, version contract.LaunchVersion) contract.AttemptRef {
		t.Helper()
		c.Staged = []contract.LaunchVersion{version}
		d := find(check(c), contract.ActStart)
		c.Staged = nil
		if d == nil || d.Permit == nil || d.Ref != version.Ref {
			t.Fatalf("start permit does not match advertised launch %v: %+v", version.Ref, d)
		}
		return d.Ref
	}
	submit := func(s contract.Spec) contract.Job {
		t.Helper()
		j, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
		must(t, err)
		return j
	}
	check(&worker)
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	s := spec("train")
	s.Class, s.SubmissionKey = "production", "fanout"
	s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
	s.FanOut = &contract.FanOut{MaxConcurrency: 2, Pieces: []contract.FanOutPiece{{Key: "one"}, {Key: "two"}}}
	s.Files = contract.FileManifest{"data": ref(1)}
	e.blobs.add(ref(1))
	parent := submit(s)
	replan()
	active := start(&worker, offer(&worker, parent.FanOut.Children))
	worker.Attempts = []contract.AttemptReport{running(active)}
	check(&worker)
	replan()
	old := offer(&worker, parent.FanOut.Children)
	if old.Ref == active {
		t.Fatal("expected sibling's first offer")
	}
	fetch := contract.LaunchRequest{Machine: worker.Machine, Session: worker.Session, Ledger: worker.Ledger, Version: old}
	must(t, m.FetchLaunch(ctx, fetch, io.Discard))
	check(&peer)

	policy, err := m.SetPolicy(ctx, []byte(classMachinePolicy), 0)
	must(t, err)
	if policy.Revision != 1 {
		t.Fatalf("revision %d", policy.Revision)
	}
	if _, err := m.SetPolicy(ctx, []byte(DefaultPolicy), 0); code(err) != contract.CodePolicyRevision {
		t.Fatalf("stale policy write: %v", err)
	}
	if err := m.FetchLaunch(ctx, fetch, io.Discard); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("forbidden worker could fetch the old advertisement: %v", err)
	}
	bound := s
	bound.FanOut, bound.SubmissionKey = nil, ""
	bound.AllowedMachines = []string{"worker", "outside"}
	if _, err := m.Submit(ctx, contract.SubmitRequest{Spec: bound}); code(err) != contract.CodeNoQualifiedTarget {
		t.Fatalf("disjoint placement should be refused: %v", err)
	}
	worker.Staged = []contract.LaunchVersion{old}
	if reply := check(&worker); find(reply, contract.ActStart) != nil || len(reply.Offers) != 0 || len(reply.Stale) != 0 {
		t.Fatalf("policy moved running work or delivered stale grant: %+v", reply)
	}
	worker.Staged = nil
	closeMember()
	m, closeMember = open()
	defer closeMember()
	check(&worker)
	check(&peer)
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	current, _, err := m.Policy(ctx)
	must(t, err)
	if current.Revision != 1 || !slices.Equal(current.AllowedMachines(s), []string{"peer"}) {
		t.Fatalf("policy lost after restart: %+v", current)
	}
	if replay := submit(s); replay.ID != parent.ID || len(replay.Spec.AllowedMachines) != 0 {
		t.Fatalf("policy rewrote a bound submission: %+v", replay)
	}
	experiment := spec("compare")
	experiment.Needs.CPUCores, experiment.Needs.MemoryGB = 1, 1
	experiment.AllowedMachines = []string{"worker"}
	experimentID := submit(experiment).ID
	replan()
	start(&worker, offer(&worker, []string{experimentID}))
	next := start(&peer, offer(&peer, []string{old.Ref.Job}))
	if next.Attempt <= old.Ref.Attempt {
		t.Fatalf("replacement reused a withdrawn grant: old %v new %v", old.Ref, next)
	}
	finished := e.clock.Now()
	must(t, m.Complete(ctx, contract.AttemptResult{Ref: active, Machine: worker.Machine, Session: worker.Session,
		Success: true, Outcome: contract.OutcomeAccepted, Released: true, StartedAt: &finished}))
	child, err := m.Job(ctx, active.Job)
	must(t, err)
	if child.State != contract.StateSucceeded || child.Starts != 1 {
		t.Fatalf("active child lost its custody: %+v", child)
	}
}

func TestReturnedMemberProjectClassStaging(t *testing.T) {
	t.Run("policy", func(t *testing.T) { checkStagingWithdrawal(t, false) })
	t.Run("parity", func(t *testing.T) { checkStagingWithdrawal(t, true) })
}

func checkStagingWithdrawal(t *testing.T, parity bool) {
	ctx := t.Context()
	e := newEnv(t)
	open, generation := returnedMemberFixture(t, e.cfg)
	m, closeMember := open()
	report := workerRound(1)
	report.Prewarm, report.PrewarmReceipts = true, true
	report.ControlBytes, report.TerminalGeneration = contract.ControlBytes, generation.Generation
	report.SetupPermits = 1
	report.Inventory.Kind.Platforms = []string{"cpu", "cuda"}
	report.Inventory.Kind.MemoryLayout = "discrete"
	report.Inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 << 30}}
	report.Sample.Pools = append(report.Sample.Pools, contract.Pool{Name: "cuda:0", CapacityBytes: 24 << 30, FreeBytes: 24 << 30})
	report.Sample.Disk = []contract.DiskVolume{
		{ID: "state", StateRoot: true, TotalBytes: 100 << 30, FreeBytes: 80 << 30, RoomBytes: 40 << 30, LentBytes: 60 << 30},
		{ID: "cache", CacheRoot: true, TotalBytes: 100 << 30, FreeBytes: 80 << 30, RoomBytes: 40 << 30, LentBytes: 60 << 30},
	}
	check := func() contract.CheckinReply {
		t.Helper()
		report.Sample.At, report.Sample.DiskAt, report.Sample.Sequence = e.clock.Now(), e.clock.Now(), report.Round
		reply, err := m.Checkin(ctx, report)
		must(t, err)
		report.Round++
		report.Inventory = nil
		return reply
	}
	check()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	bundle := demandBundle(1)
	// Force recipe delivery through the deferred details endpoint.
	bundle.Files["requirements.txt"] = bytes.Repeat([]byte("# synthetic dependency metadata\n"), contract.ControlBytes/24)
	bundle.Files["extension.yaml"] = bytes.ReplaceAll(bundle.Files["extension.yaml"], []byte("platform: cpu"), []byte("platform: cuda"))
	approval := contract.ParityApproval{Project: "p", Work: "extension:shared", Kind: "cuda", Evidence: "comparison"}
	if parity {
		addAlternateArchitecture(bundle)
	}
	must(t, m.SetParity(ctx, approval, false))
	_, err := m.AddExtension(ctx, bundle)
	must(t, err)
	s := spec()
	s.Class, s.Extension = "production", "shared@1"
	s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
	s.Files = contract.FileManifest{"source": ref(1)}
	e.blobs.add(ref(1))
	job, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
	must(t, err)
	e.clock.Advance(time.Second)
	must(t, m.Tick(ctx))
	view, err := m.View(ctx)
	must(t, err)
	if view.Plan.Prewarm[report.Machine] == nil || view.Plan.Prefetch[report.Machine] != job.ID {
		t.Fatalf("missing preparation and prefetch in the original plan: %+v", view.Plan)
	}

	offer := check()
	if offer.Details == nil || offer.Prefetch != job.ID {
		t.Fatalf("eligible worker did not receive planned staging: %+v", offer)
	}

	must(t, m.FetchDetails(ctx, *offer.Details, io.Discard))
	request := contract.PrefetchRequest{Machine: report.Machine, Session: report.Session, Ledger: report.Ledger, Job: job.ID}
	server := httptest.NewServer(api.Handler(m, e.blobs, api.Options{Token: "test"}))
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
	denied := func() {
		t.Helper()
		got, err := m.FetchPrefetch(ctx, request)
		if !errors.Is(err, contract.ErrStale) || len(got.Inputs) != 0 {
			t.Fatalf("withdrawn prefetch: %+v %v", got, err)
		}
	}
	if parity {
		must(t, m.SetParity(ctx, approval, true))
		denied()
		var stale bytes.Buffer
		if err := m.FetchDetails(ctx, *offer.Details, &stale); !errors.Is(err, contract.ErrStale) || stale.Len() != 0 {
			t.Fatalf("recipe after parity removal: bytes=%d err=%v", stale.Len(), err)
		}
		if old := check(); old.PrepareKey != "" || old.Prefetch != "" || old.Recipe != nil {
			t.Fatalf("stale staging after parity removal: %+v", old)
		}
		e.clock.Advance(time.Second)
		must(t, m.Tick(ctx))
		if blocked := check(); blocked.PrepareKey != "" || blocked.Prefetch != "" || blocked.Recipe != nil {
			t.Fatalf("unapproved staging after replan: %+v", blocked)
		}
		closeMember()
		m, _ = open()
		if err := m.FetchDetails(ctx, *offer.Details, io.Discard); !errors.Is(err, contract.ErrStale) {
			t.Fatalf("stale recipe after restart: %v", err)
		}
		check()
		must(t, m.memberOwner.(*terminalOwner).restoreProjections())
		must(t, m.SetParity(ctx, approval, false))
		s.Class = "experiment"
		peer, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
		must(t, err)
		e.clock.Advance(time.Second)
		must(t, m.Tick(ctx))
		view, err := m.View(ctx)
		must(t, err)
		if target := view.Plan.PrewarmTargets[job.ID]; !target.MatchesKind(approval.Kind) {
			t.Fatalf("missing approved build lane: %+v", target)
		}
		previous := offer.Details
		offer = check()
		if offer.Details == nil || *offer.Details == *previous || offer.Prefetch != job.ID {
			t.Fatalf("missing staging after approval: %+v", offer)
		}
		must(t, m.FetchDetails(ctx, *offer.Details, io.Discard))
		// A failed build can arrive before withdrawal and settle afterward.
		if offer.PrepareID == "" || offer.PrepareKey == "" {
			t.Fatal("missing build receipt")
		}
		report.Environments = map[string]contract.EnvironmentPreparation{
			offer.PrepareKey: {PrepareID: offer.PrepareID, State: contract.EnvironmentFailed,
				Cause: &contract.Cause{Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticHashMismatch}},
		}
		check()
		must(t, m.SetParity(ctx, approval, true))
		e.clock.Advance(time.Second)
		must(t, m.Tick(ctx))
		waiting, err := m.Job(ctx, job.ID)
		must(t, err)
		if waiting.Losses != 0 || waiting.State != contract.StateQueued {
			t.Fatalf("withdrawn route spent a retry: state=%s losses=%d", waiting.State, waiting.Losses)
		}
		other, err := m.Job(ctx, peer.ID)
		must(t, err)
		if other.Losses != 1 {
			t.Fatalf("shared failure should charge eligible peer exactly once: losses=%d", other.Losses)
		}
		return
	}
	_, err = m.SetPolicy(ctx, []byte(classMachinePolicy), 0)
	must(t, err)
	denied()
	// Replicated plans omit the stamp without class restrictions. Their
	// oversized recipes must follow the same gate as inline preparation.
	replicated := &executor{data: m.exec.data}
	if err := replicated.streamDetails(ctx, *offer.Details, io.Discard); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("replicated recipe after exclusion: %v", err)
	}
	var payload bytes.Buffer
	if err := m.FetchDetails(ctx, *offer.Details, &payload); !errors.Is(err, contract.ErrStale) || payload.Len() != 0 {
		t.Fatalf("old preparation after exclusion: bytes=%d err=%v", payload.Len(), err)
	}
	// Read the old worker plan after the policy commits, before replanning.
	reply := check()
	if reply.Recipe != nil || reply.PrepareKey != "" || reply.Prefetch != "" || len(reply.Offers) != 0 {
		t.Fatalf("stale plan would stage work on the excluded worker: %+v", reply)
	}
	e.clock.Advance(time.Second)
	must(t, m.Tick(ctx))
	view, err = m.View(ctx)
	must(t, err)
	if view.Plan.Prewarm[report.Machine] != nil || view.Plan.Prefetch[report.Machine] != "" {
		t.Fatalf("new plan would stage on the excluded worker: %+v", view.Plan)
	}

	_, err = m.SetPolicy(ctx, []byte(DefaultPolicy), 1)
	must(t, err)
	e.clock.Advance(time.Second)
	must(t, m.Tick(ctx))
	restored := check()
	if restored.Details == nil || *restored.Details == *offer.Details {
		t.Fatal("re-enabled worker needs a fresh preparation reference")
	}
	must(t, m.FetchDetails(ctx, *restored.Details, io.Discard))
	must(t, replicated.streamDetails(ctx, *offer.Details, io.Discard))
	if err := m.FetchDetails(ctx, *offer.Details, io.Discard); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("returned queue accepted unstamped recipe after policy change: %v", err)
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
	t.Run("one variant", func(t *testing.T) { testProductionParitySnapshot(t, false) })
	t.Run("two variants", func(t *testing.T) { testProductionParitySnapshot(t, true) })
}

func testProductionParitySnapshot(t *testing.T, variants bool) {
	e := newEnv(t)
	e.q.cfg.Register = environment.Register
	e.checkin("worker", "session")
	bundle := demandBundle(1)
	if variants {
		addAlternateArchitecture(bundle)
	}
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

func TestReturnedProductionParity(t *testing.T) {
	ctx := t.Context()
	e := newEnv(t)
	open, generation := returnedMemberFixture(t, e.cfg)
	m, closeMember := open()
	worker := workerRound(1)
	worker.ControlBytes, worker.TerminalGeneration = contract.ControlBytes, generation.Generation
	check := func() contract.CheckinReply {
		t.Helper()
		worker.Sample.At, worker.Sample.Sequence = e.clock.Now(), worker.Round
		reply, err := m.Checkin(ctx, worker)
		must(t, err)
		worker.Round++
		worker.Inventory = nil
		return reply
	}
	check()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	bundle := demandBundle(1)
	addAlternateArchitecture(bundle)
	_, err := m.AddExtension(ctx, bundle)
	must(t, err)
	submit := func(class string) string {
		t.Helper()
		s := spec()
		s.Class, s.Extension = class, "shared@1"
		s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
		j, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
		must(t, err)
		return j.ID
	}
	id := submit("production")
	replan := func() contract.Plan {
		t.Helper()
		e.clock.Advance(time.Second)
		must(t, m.Tick(ctx))
		view, err := m.View(ctx)
		must(t, err)
		checkParityPreview(t, view, "production", view.Plan.Reasons[id].Code != contract.ReasonParityRequired)
		return view.Plan
	}
	approval := contract.ParityApproval{Project: "p", Work: "extension:shared", Kind: "arm", Evidence: "comparison"}
	must(t, m.SetParity(ctx, approval, false))
	if p := replan(); p.Reasons[id].Code != contract.ReasonParityRequired || len(p.Starts) != 0 {
		t.Fatalf("wrong architecture admitted: %+v", p)
	}
	approval.Kind = "linux,x86,cpu"
	must(t, m.SetParity(ctx, approval, false))
	if p := replan(); len(p.Starts) != 1 || p.Starts[0].Job != id {
		t.Fatalf("approval failed to wake queued work: %+v", p)
	}
	offer := check()
	if len(offer.Offers) != 1 || offer.Offers[0].Ref.Job != id {
		t.Fatalf("missing launch offer: %+v", offer)
	}
	must(t, m.SetParity(ctx, approval, true))
	fetch := contract.LaunchRequest{Machine: worker.Machine, Session: worker.Session, Ledger: worker.Ledger, Version: offer.Offers[0]}
	if err := m.FetchLaunch(ctx, fetch, io.Discard); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("launch fetched after parity withdrawal: %v", err)
	}
	replicated := &executor{data: m.exec.data}
	must(t, replicated.streamLaunch(ctx, fetch.Machine, fetch.Session, fetch.Ledger, fetch.Version, 0, io.Discard))
	worker.Staged = offer.Offers
	if start := find(check(), contract.ActStart); start != nil {
		t.Fatalf("stale start after withdrawal: %+v", start)
	}
	worker.Staged = nil
	closeMember()
	m, _ = open()
	check()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	experiment := submit("experiment")
	if p := replan(); len(p.Starts) != 1 || p.Starts[0].Job != experiment || p.Reasons[id].Code != contract.ReasonParityRequired {
		t.Fatalf("restart or non-production eligibility: %+v", p)
	}
}

func TestStandalonePrefetchInputs(t *testing.T) {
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
	report := workerRound(1)
	report.Sample.At = e.clock.Now()
	_, err := e.q.Checkin(t.Context(), report)
	must(t, err)
	e.q.mu.Lock()
	e.q.plan.Prefetch = map[string]string{report.Machine: job.ID}
	e.q.mu.Unlock()
	r := contract.PrefetchRequest{Machine: report.Machine, Session: report.Session, Ledger: report.Ledger, Job: job.ID}
	inputs, err := e.q.FetchPrefetch(t.Context(), r)
	must(t, err)
	if inputs.Source == nil || *inputs.Source != ref(1) || len(inputs.Inputs) != 2 || inputs.Inputs["data"] != ref(2) || inputs.Inputs["bound"] != ref(3) ||
		inputs.SharedInputs["archive"].Manifest["record"] != ref(1) || inputs.Models["model"].Repo != "fixture/tiny" {
		t.Fatalf("wrong launch inputs: %+v", inputs)
	}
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

	report.Inventory.StorageRole = contract.NoRetainedData
	report.Round++
	_, err = e.q.Checkin(t.Context(), report)
	must(t, err)
	if _, err = e.q.FetchPrefetch(t.Context(), r); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("nonretaining worker fetched inputs: %v", err)
	}
}
