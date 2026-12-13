package core

import (
	"bytes"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/plantrace"
	"mycelium/v7/plan"
)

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

// MY-30/MY-70: a pass commits only decisions made on the state it commits
// on. Each case changes an input while a pass plans: a production submit, a
// tool a waiting production job needs, a project limit opening, a policy
// edit reversing tiers, a device taken off and a beneficiary cancelled. No
// start or stop the pass would make commits after that change landed.
func TestPlanCommitsOnlyOnTheStateItRead(t *testing.T) {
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
		{"project limit opens", func(e *env, rp *rankPlanner, m *midPass) {
			rp.limit = true
			doc := []byte("version: 1\ntiers:\n  - name: prod\n    selectors: [\"prod/*\"]\n  - name: rest\n    selectors: [\"*/*\"]\nprojects:\n  prod: {max_concurrent: 1}\n")
			if _, err := e.q.SetPolicy(e.ctx, doc, 0); err != nil {
				t.Fatal(err)
			}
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
		{"policy reverses tiers", func(e *env, _ *rankPlanner, m *midPass) {
			first := []byte("version: 1\ntiers:\n  - name: a\n    selectors: [\"a/*\"]\n  - name: rest\n    selectors: [\"*/*\"]\n")
			second := []byte("version: 1\ntiers:\n  - name: v\n    selectors: [\"v/*\"]\n  - name: rest\n    selectors: [\"*/*\"]\n")
			pol, err := e.q.SetPolicy(e.ctx, first, 0)
			if err != nil {
				t.Fatal(err)
			}
			v := spec("v")
			v.Project = "v"
			id := e.submit(v).ID
			r := e.start("m1", "s1")
			b := spec("b")
			b.Project, b.AllowedMachines = "a", []string{"m1"}
			ben := e.submit(b)
			e.tick()
			m.arm(pending(e), stopping(e, &id), func() error { _, err := e.q.SetPolicy(e.ctx, second, pol.Revision); return err })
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

func TestRecordedPlannerDecision(t *testing.T) {
	e := demandOracle(t)
	r := plantrace.New()
	e.q.cfg.Trace = r
	e.q.cfg.Planner = plan.New()
	e.submit(spec("work"))
	e.checkin("a", "s")
	must(t, e.q.planPass())
	d := find(e.checkin("a", "s"), contract.ActStart)
	if d == nil {
		t.Fatal("no start")
	}
	e.checkin("a", "s", running(d.Ref))
	// No writer ran until after all four decisions committed.
	r.Close()
	var buf bytes.Buffer
	must(t, r.Write(&buf, plantrace.MaxBytes))
	recording := buf.Bytes()
	baseline, err := plantrace.Verify(bytes.NewReader(recording))
	must(t, err)
	if baseline.Started != 1 {
		t.Fatal("missing confirmed start")
	}
	read := func(seq uint64) plantrace.Event {
		t.Helper()
		ev, err := plantrace.Read(&buf)
		must(t, err)
		if ev.Sequence != seq {
			t.Fatalf("sequence %d, want %d", ev.Sequence, seq)
		}
		return ev
	}
	first := read(1).Contact
	p := read(2).Plan
	offered := read(3).Contact
	report := read(4).Contact
	if _, err := plantrace.Verify(bytes.NewReader(recording[:len(recording)-buf.Len()])); err == nil {
		t.Fatal("accepted a complete start chain without a completion frame")
	}
	bad := func(name string, limit int, events ...plantrace.Event) {
		t.Helper()
		recorder := plantrace.New()
		for _, ev := range events {
			recorder.Record(ev)
		}
		recorder.Close()
		var data bytes.Buffer
		err := recorder.Write(&data, limit)
		if limit == plantrace.MaxBytes {
			must(t, err)
		} else if err == nil {
			t.Fatal("expected cap exhaustion")
		}
		if _, err := plantrace.Verify(&data); err == nil {
			t.Fatalf("accepted %s", name)
		}
	}
	grant := plantrace.Event{Plan: p}
	offer := plantrace.Event{Contact: offered}
	ack := plantrace.Event{Contact: report}
	unrelated := *offered
	unrelated.Starts = []contract.AttemptRef{{Job: d.Ref.Job, Attempt: d.Ref.Attempt + 1}}
	bad("unrelated offer", plantrace.MaxBytes, grant, plantrace.Event{Contact: &unrelated}, ack)
	wrong := *report
	wrong.Machine.ID = "other"
	bad("wrong worker", plantrace.MaxBytes, grant, offer, plantrace.Event{Contact: &wrong})
	extra := *report
	extra.Reports = append(slices.Clone(report.Reports), plantrace.Phase{Ref: unrelated.Starts[0], Started: true})
	bad("unknown extra start", plantrace.MaxBytes, grant, offer, plantrace.Event{Contact: &extra})
	bad("report before delivery", plantrace.MaxBytes, grant, ack, offer)
	bad("missing confirmation", plantrace.MaxBytes, grant, offer)
	bad("trailing drop", plantrace.MaxBytes, grant, offer, ack, ack, ack)
	bad("exhausted cap", 1, grant, offer, ack)
	if !reflect.DeepEqual(first.Machine.Sample, p.Input.Machines[0].Sample) || len(p.Grants) != 1 || p.Grants[0] != d.Ref || !reflect.DeepEqual(offered.Starts, p.Grants) || report.Reports[0].Ref != d.Ref || !report.Reports[0].Started {
		t.Fatal("check-in, grant, offer and start did not join")
	}
	replay := plan.New().Plan(p.Input)
	if !reflect.DeepEqual(replay.Ranked, p.Ranked) || !reflect.DeepEqual(replay.Starts, p.Starts) || len(plan.Check(p.Input, replay)) != 0 {
		t.Fatal("replay diverged from committed placement")
	}
}

func TestPreparedOpeningRestart(t *testing.T) {
	e := newEnv(t)
	e.cfg.protectOpenings = true
	e.cfg.Planner = plan.New()
	e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
		vs, err := cpuVariants(s, ext)
		vs[0].CPUCores = 4
		vs[0].FirstRunHost = 1 << 30
		if s.Name == "head" {
			vs[0].CPUCores = 8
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
	if original == nil || len(original.Releases) != 2 {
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

func TestOpeningBuilderDelivery(t *testing.T) {
	e := newEnv(t)
	e.cfg.protectOpenings = true
	e.cfg.Planner = plan.New()
	e.cfg.Variants = func(s contract.Spec, ext *contract.Extension) ([]contract.Variant, error) {
		vs, err := cpuVariants(s, ext)
		v := &vs[0]
		v.FirstRunHost = 1 << 30
		switch s.Name {
		case "holder":
			v.CPUCores = 4
		case "head":
			v.CPUCores = 6
			v.FirstRunHost = 8 << 30
		case "builder":
			v.Target.Platform = "cuda"
			v.Cards = 1
			v.MinDeviceBytes = 1 << 30
			v.Environment = &contract.EnvironmentRecipe{Key: "image"}
		}
		return vs, err
	}
	e.reopen()
	e.q.mu.Lock()
	e.q.planning = true
	e.q.mu.Unlock()
	c := workerRound(1)
	c.Inventory.Kind.Platforms = []string{"cpu", "cuda"}
	c.Inventory.Kind.MemoryLayout = "discrete"
	c.Inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 8 << 30}}
	c.Sample.Pools = append(c.Sample.Pools, contract.Pool{Name: "cuda:0", CapacityBytes: 8 << 30, FreeBytes: 8 << 30})
	c.Prewarm, c.PrewarmReceipts = true, true
	check := func() contract.CheckinReply {
		t.Helper()
		c.Sample.At = e.clock.Now()
		c.Round++
		reply, err := e.q.Checkin(e.ctx, c)
		must(t, err)
		return reply
	}
	submit := func(name string) string {
		s := spec(name)
		s.Name = name
		e.clock.Advance(time.Second)
		return e.submit(s).ID
	}
	submit("holder")
	check()
	must(t, e.q.planPass())
	d := find(check(), contract.ActStart)
	if d == nil {
		t.Fatal("missing holder")
	}
	c.Attempts = []contract.AttemptReport{running(d.Ref)}
	c.Sample.Pools = slices.Clone(c.Sample.Pools)
	c.Sample.Pools[0].FreeBytes = 9 << 30
	check()
	head := submit("head")
	submit("builder")
	check()
	must(t, e.q.planPass())
	if e.q.jobs[head].Opening == nil || e.q.plan.Prewarm[c.Machine] == nil {
		t.Fatalf("expected build beside head: %+v", e.q.plan)
	}
	c.Sample.Pools = slices.Clone(c.Sample.Pools)
	c.Sample.Pools[0].FreeBytes = 8 << 30
	if reply := check(); reply.Recipe != nil || reply.PrepareID != "" {
		t.Fatal("delivered builder into protected RAM")
	}
	must(t, e.q.planPass())
	if e.q.plan.Prewarm[c.Machine] != nil {
		t.Fatal("fresh planner disagrees with delivery")
	}
	c.Sample.Pools = slices.Clone(c.Sample.Pools)
	c.Sample.Pools[0].FreeBytes = 9 << 30
	check()
	must(t, e.q.planPass())
	if reply := check(); reply.Recipe == nil {
		t.Fatal("surplus did not reopen builder admission")
	}
}
