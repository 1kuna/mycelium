package core

import (
	"fmt"
	"slices"

	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/pour"
)

// The new planner drives a whole queue: it fills the
// machine past what jobs claim, its grants survive the recheck that delivers
// them, production gets its place with no more stopped than that takes, and
// what was stopped runs again.
func TestPourRunsTheQueue(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, pour.New()
	shown := contract.Snapshot{}
	var runs []contract.Observation
	e.cfg.Show = func(s contract.Snapshot, _ contract.Plan, finished []contract.Observation) { shown, runs = s, finished }
	r := newRig(t, e)
	w := r.station("worker")
	w.report(t)
	live := map[string]contract.AttemptRef{}
	var stopping []contract.AttemptRef
	reports := func() (rs []contract.AttemptReport) {
		for _, ref := range live {
			rs = append(rs, running(ref))
		}
		return rs
	}
	// round reports what runs, lets the queue plan and obeys it.
	round := func() {
		t.Helper()
		r.plan(t)
		for _, d := range w.report(t, reports()...).Directives {
			switch d.Action {
			case contract.ActStart:
				live[d.Ref.Job] = d.Ref
			case contract.ActStop:
				if !slices.Contains(stopping, d.Ref) {
					stopping = append(stopping, d.Ref)
				}
			}
		}
	}
	finish := func(id string, outcome contract.Outcome) {
		t.Helper()
		exit := 0
		w.finish(t, contract.AttemptResult{Ref: live[id], Released: true, Success: outcome == contract.OutcomeAccepted, ExitCode: &exit, Outcome: outcome, Run: 60e9})
		delete(live, id)
	}
	var small []string
	for i := range 3 {
		s := spec("small", fmt.Sprint(i))
		s.Needs.CPUCores, s.Needs.HostMemoryGB = 3, 6
		small = append(small, r.queue(t, s).ID)
	}
	for range 3 { // the worker prepares two launches at a time
		round()
	}
	if len(live) != 3 {
		view, err := r.View(t.Context())
		must(t, err)
		t.Fatalf("%d of 3 jobs run on 8 cores: %+v", len(live), view.Plan.Reasons)
	}
	s := spec("urgent")
	s.Class, s.Needs.CPUCores, s.Needs.HostMemoryGB = "production", 2, 16
	prod := r.queue(t, s).ID
	round()
	if len(stopping) != 1 || live[prod].Job != "" {
		t.Fatalf("stopped %v for production, want just one; production is %+v", stopping, r.read(t, prod).Reason)
	}
	out := stopping[0].Job
	finish(out, contract.OutcomePlanned)
	// Unlike a withdrawn grant, a preempted job ran and begins a new wait.
	if since := r.read(t, out).WaitingSince; !since.Equal(r.clock.Now()) {
		t.Fatalf("preempted job still waiting since %v, want %v", since, r.clock.Now())
	}
	round()
	if live[prod].Job == "" {
		t.Fatalf("production waits after its room was cleared: %+v", r.read(t, prod).Reason)
	}
	r.restart(t)
	w.report(t, reports()...)
	finish(prod, contract.OutcomeAccepted)
	r.clock.Advance(time.Minute)
	w.report(t, reports()...)
	round()
	if live[out].Attempt != 2 {
		t.Fatalf("the stopped job did not run again: %+v", r.read(t, out).Reason)
	}
	if got := r.read(t, out); got.PlannedStops != 1 || got.Losses != 0 {
		t.Fatalf("stopped job reports %d planned stops and %d infrastructure losses", got.PlannedStops, got.Losses)
	}

	for _, id := range small {
		finish(id, contract.OutcomeAccepted)
		if got := r.read(t, id); got.State != contract.StateSucceeded {
			t.Fatalf("%s ended as %s", id, got.State)
		}
	}
	// The web page counts these, so an idle queue still shows them
	// with its newest readings, on either engine and after a restart.
	for range 2 {
		w.report(t)
		round()
		n := 0
		for _, o := range runs {
			if o.Job != "" && o.Outcome == contract.OutcomeAccepted && !o.At.IsZero() && o.Machine == "worker" {
				n++
			}
		}
		if n != 4 {
			t.Fatalf("shown %d finished jobs, want 4, at %s: %+v", n, shown.Now, runs)
		}
		if m := shown.Machines[0]; len(m.Running) != 0 || !m.Fresh || shown.Now.Sub(m.Sample.At) > 2*time.Second {
			t.Fatalf("an idle queue shows %+v at %s", m, shown.Now)
		}
		shown, runs = contract.Snapshot{}, nil
		r.restart(t)
	}
}

type brittle struct {
	contract.Planner
	plans, checks bool // which of them crash
}

func (b *brittle) Plan(s contract.Snapshot) contract.Plan {
	if b.plans {
		panic("lost its way")
	}
	return b.Planner.Plan(s)
}

func (b *brittle) Delivery(now time.Time, p contract.Policy, m contract.MachineView, jobs []contract.JobView) contract.Delivery {
	return &brittleDelivery{b.Planner.(contract.Deliverer).Delivery(now, p, m, jobs), b.checks}
}

type brittleDelivery struct {
	contract.Delivery
	crashes bool
}

func (d *brittleDelivery) Check(s contract.Start) (string, bool) {
	if d.crashes {
		panic("lost its place")
	}
	return d.Delivery.Check(s)
}

// A planner that crashes, planning or checking a grant, starts nothing and
// says so. Machines still check in, results still land, and the first pass
// that works goes on from there.
func TestAPlannerCrashCostsOnlyItsPass(t *testing.T) {
	t.Parallel()
	e, b := newEnv(t), &brittle{Planner: pour.New()}
	e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, b
	r := newRig(t, e)
	w := r.station("worker")
	w.report(t)
	first := r.queue(t, spec("first"))
	r.plan(t)
	d := find(w.report(t), contract.ActStart)
	if d == nil {
		t.Fatal("setup")
	}
	w.report(t, running(d.Ref))
	b.plans = true
	second := r.queue(t, spec("second"))
	var since time.Time
	for range 2 {
		r.plan(t)
		view, err := r.View(t.Context())
		must(t, err)
		f := view.Plan.Failed
		if f == nil || f.Text != "lost its way" || !since.IsZero() && !f.Since.Equal(since) {
			t.Fatalf("the crash is not shown, or not since it began: %+v", f)
		}
		since = f.Since
		if again := find(w.report(t, running(d.Ref)), contract.ActStart); again != nil {
			t.Fatalf("started %+v from a plan that failed", again.Ref)
		}
	}
	zero := 0
	w.finish(t, contract.AttemptResult{Ref: d.Ref, Released: true, Success: true, ExitCode: &zero, Outcome: contract.OutcomeAccepted, Run: 60e9})
	if got := r.read(t, first.ID); got.State != contract.StateSucceeded {
		t.Fatalf("the job that ran ended as %s", got.State)
	}
	b.plans, b.checks = false, true
	r.plan(t)
	if d = find(w.report(t), contract.ActStart); d != nil {
		t.Fatalf("delivered %+v without a check", d.Ref)
	}
	b.checks = false
	w.report(t)
	r.plan(t)
	if d = find(w.report(t), contract.ActStart); d == nil || d.Ref.Job != second.ID {
		t.Fatalf("after the crashes the waiting job got %+v: %+v", d, r.read(t, second.ID).Reason)
	}
	if view, err := r.View(t.Context()); err != nil || view.Plan.Failed != nil {
		t.Fatalf("the alert stays: %+v, %v", view.Plan.Failed, err)
	}
}

// A grant made on what the queue has learned about the guesses already
// running is delivered on the same numbers. The recheck once went back to the
// guess, and the same job was granted and refused without end.
func TestPourDeliversWhatItLearned(t *testing.T) {
	t.Parallel()
	r := pourRig(t)
	w := r.station("worker")
	w.Sample.Pools[0].FreeBytes, w.Inventory.RAMBytes = 24<<30, 24<<30
	w.Sample.Pools[0].CapacityBytes, w.Sample.Relieves = 24<<30, true
	w.report(t)
	exit := 0
	r.queue(t, spec("before")) // what it uses is what a job nobody knows is given
	r.plan(t)
	w.finish(t, contract.AttemptResult{Ref: w.start(t), Released: true, Success: true, ExitCode: &exit, Run: 60e9,
		Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 12 << 30, Clean: true}}})
	w.report(t)
	s := spec("piece")
	s.Needs.CPUCores = 4
	s.FanOut = &contract.FanOut{}
	for i := range 2 {
		s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprint(i)})
	}
	r.queue(t, s)
	var live []contract.AttemptRef
	reports := func() (rs []contract.AttemptReport) {
		for _, ref := range live {
			rs = append(rs, running(ref))
		}
		return rs
	}
	for i := 0; i < 8 && len(live) < 2; i++ { // the second starts once the first has stayed level
		r.plan(t)
		for _, d := range w.report(t, reports()...).Directives {
			if d.Action == contract.ActStart {
				live = append(live, d.Ref)
			}
		}
		r.clock.Advance(5 * time.Second)
		w.report(t, reports()...)
	}
	if len(live) != 2 {
		t.Fatalf("%d unsized pieces run on 8 cores, want 2", len(live))
	}
	// Each was given half the machine. One ends having used a gigabyte.
	w.report(t, reports()...)
	w.finish(t, contract.AttemptResult{Ref: live[0], Released: true, Success: true, ExitCode: &exit, Run: 60e9,
		Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 1 << 30, Clean: true}}})
	live = live[1:]
	big := spec("big") // needs the room the other piece no longer holds
	big.Needs.CPUCores, big.Needs.HostMemoryGB = 1, 18
	id := r.queue(t, big).ID
	for range 3 {
		w.report(t, reports()...)
		r.plan(t)
		for _, d := range w.report(t, reports()...).Directives {
			if d.Action == contract.ActStart {
				live = append(live, d.Ref)
			}
		}
	}
	if j := r.read(t, id); j.State != contract.StateRunning || j.Attempt != 1 {
		t.Fatalf("after 3 rounds it is %s on attempt %d: %+v", j.State, j.Attempt, j.Reason)
	}
}

// The plan counts a job of unknown size by what it is measured to use. The
// check that delivers a grant counted what it was granted, so on a machine full
// of such jobs one job was granted and taken back over 300 times in minutes.
func TestDeliveryCountsWhatThePlanCounted(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	w := r.station("worker")
	w.Inventory.RAMBytes, w.Sample.Pools[0].CapacityBytes, w.Sample.Pools[0].FreeBytes = 24<<30, 24<<30, 24<<30
	w.report(t)
	exit := 0
	r.queue(t, spec("before")) // what it uses is what a job nobody knows is given
	r.plan(t)
	w.finish(t, contract.AttemptResult{Ref: w.start(t), Released: true, Success: true, ExitCode: &exit, Run: 60e9,
		Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 12 << 30, Clean: true}}})
	w.report(t)
	guess := spec("guess")
	guess.Needs.CPUCores = 1
	r.queue(t, guess)
	r.plan(t)
	run := running(w.start(t))
	uses := map[string]uint64{"ram": 1 << 30}
	w.Sample.Attempts = []contract.AttemptReading{{Ref: run.Ref, Footprint: uses, HighWater: uses, Clean: true}}
	w.Sample.Pools[0].FreeBytes = 23 << 30
	w.Sample.Relieves = true
	var counts []contract.Sized
	for range 4 { // it stays level
		r.clock.Advance(5 * time.Second)
		counts = w.report(t, run).Counts
	}
	// Its worker counts it alike, so that it doesn't refuse what is granted.
	if len(counts) != 1 || counts[0].Ref != run.Ref || counts[0].Need["ram"] != 1<<30 {
		t.Errorf("the worker is told to count %+v", counts)
	}
	next := spec("next")
	next.Needs.CPUCores, next.Needs.HostMemoryGB = 1, 18
	id := r.queue(t, next).ID
	live := []contract.AttemptReport{run}
	for range 3 {
		r.plan(t)
		r.clock.Advance(time.Second)
		for _, d := range w.report(t, live...).Directives {
			if d.Action == contract.ActStart {
				live = append(live, running(d.Ref))
			}
		}
	}
	if j := r.read(t, id); j.State != contract.StateRunning || j.Attempt != 1 {
		t.Fatalf("after 3 rounds it is %s on attempt %d: %+v", j.State, j.Attempt, j.Reason)
	}
}

// The queue tells the planner how fast each job's memory grows, from two
// readings of a worker that does not say so itself. Memory a job had before is
// no growth, nor is a reading that could not measure it.
func TestGrowthComesFromTwoReadings(t *testing.T) {
	t.Parallel()
	reading := func(job string, foot, peak uint64, said map[string]float64) contract.AttemptReading {
		r := contract.AttemptReading{Ref: contract.AttemptRef{Job: job, Attempt: 1}, HighWater: map[string]uint64{"ram": peak}, Growth: said}
		if foot > 0 {
			r.Footprint = map[string]uint64{"ram": foot}
		}
		return r
	}
	said := map[string]float64{"ram": 7}
	first := contract.Sample{At: t0, Attempts: []contract.AttemptReading{reading("a", 100, 100, nil), reading("b", 100, 100, nil), reading("back", 100, 300, nil), reading("unread", 0, 300, nil)}}
	next := contract.Sample{At: t0.Add(2 * time.Second), Attempts: []contract.AttemptReading{reading("a", 300, 300, nil), reading("b", 300, 300, said),
		reading("back", 300, 300, nil), reading("unread", 300, 300, nil), reading("new", 300, 300, nil)}}
	check := func(got contract.Sample) {
		t.Helper()
		for i, want := range []float64{100, 7, 0, 0} {
			if g, ok := got.Attempts[i].Growth["ram"]; !ok || g != want {
				t.Errorf("%s grows %v, want %v", got.Attempts[i].Ref.Job, got.Attempts[i].Growth, want)
			}
		}
		if got.Attempts[4].Growth != nil {
			t.Errorf("one reading says it grows %v", got.Attempts[4].Growth)
		}
	}
	got := withGrowth(first, next)
	check(got)
	if next.Attempts[0].Growth != nil {
		t.Error("it changed the worker's own reading")
	}
	next.Attempts[1].Growth = nil
	check(withGrowth(got, next)) // the same reading again
}

// Long jobs whose size was a guess each load a little more for a moment, again
// and again, on a machine that has room for all of it. None is put back.
func TestBurstsDoNotPutJobsBack(t *testing.T) {
	t.Parallel()
	const gib = uint64(1) << 30
	sample := func(at time.Time, bursting bool) contract.Sample {
		s := contract.Sample{At: at, FreeCPUs: 4, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 128 * gib, FreeBytes: 21 * gib}}}
		for i := range 17 {
			foot := 54 * gib / 10
			if bursting {
				foot = 69 * gib / 10
			}
			s.Attempts = append(s.Attempts, contract.AttemptReading{Ref: contract.AttemptRef{Job: fmt.Sprint(i), Attempt: 1}, Cores: 1, Clean: true,
				Footprint: map[string]uint64{"ram": foot}, HighWater: map[string]uint64{"ram": 69 * gib / 10}})
		}
		return s
	}
	m := contract.MachineView{ID: "a", Session: "a", Role: "node", Fresh: true, Lending: true, Allowance: 5 * time.Second, SetupPermits: 8,
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "arm64"}, LogicalCPUs: 20, RAMBytes: 128 * gib},
		Sample:    withGrowth(sample(t0, false), sample(t0.Add(2*time.Second), true))}
	snap := contract.Snapshot{Now: t0.Add(2 * time.Second)}
	for i := range 17 {
		v := contract.JobView{ID: fmt.Sprint(i), Project: "p", Class: "experiment", State: contract.StateRunning, Variants: []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux"}, CPUCores: 1}}}
		a := contract.RunningAttempt{Ref: contract.AttemptRef{Job: v.ID, Attempt: 1}, Machine: "a", Class: v.Class, Cores: 1, Threads: 1, Guessed: true,
			Expected: map[string]uint64{"ram": 5 * gib}, StartedAt: t0.Add(-30 * time.Minute)}
		v.Running = &a
		m.Running, snap.Jobs = append(m.Running, a), append(snap.Jobs, v)
	}
	snap.Machines = []contract.MachineView{m}
	if pl := pour.New().Plan(snap); len(pl.Stops) != 0 {
		t.Fatalf("%d of 17 put back with 21 GiB free: %+v", len(pl.Stops), pl.Stops[0])
	}
}

// The queue hears that a step has ended before it accepts the result. The
// step after it still gets the room, ahead of work nobody has begun, also when
// it waits for a job split into pieces.
func TestPourStartsTheNextStepFirst(t *testing.T) {
	t.Parallel()
	r := pourRig(t)
	r.blobs.add(ref(1))
	w := r.station("worker")
	w.report(t)
	first := spec("first")
	first.Needs.CPUCores = 8
	first.Outputs = map[string]string{"out": "out"}
	first.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "only"}}}
	begun := r.queue(t, first)
	r.plan(t)
	run := w.start(t)
	w.report(t, running(run))
	other, next := spec("other"), spec("next")
	other.Needs.CPUCores, next.Needs.CPUCores = 8, 8
	next.After = &contract.PieceDependency{Job: begun.ID, Outputs: map[string]string{"in": "only/out"}}
	r.queue(t, other)
	id := r.queue(t, next).ID
	ended := running(run)
	ended.Phase = contract.PhaseExited
	w.report(t, ended)
	r.plan(t)
	if d := find(w.report(t, ended), contract.ActStart); d != nil {
		t.Fatalf("%s started while the next step's turn was coming", d.Ref.Job)
	}
	exit := 0
	w.finish(t, contract.AttemptResult{Ref: run, Released: true, Success: true, ExitCode: &exit, Run: 60e9, Outputs: contract.FileManifest{"out": ref(1)}})
	w.report(t)
	r.plan(t)
	if d := w.start(t); d.Job != id {
		t.Fatalf("%s started, want the next step", d.Job)
	}
}

// A chat model's preview comes from the planner that would place it. Today's
// planner keeps a machine to itself for work nobody has sized, and would say
// that this one has no room.
func TestPourPreviewsWhatItWouldPlace(t *testing.T) {
	t.Parallel()
	r := pourRig(t)
	w := r.station("worker")
	w.report(t)
	s := spec("small")
	s.Needs.CPUCores = 1
	r.queue(t, s)
	r.plan(t)
	w.report(t, running(w.start(t)))
	chat := spec("engine")
	chat.Class, chat.Preemptible, chat.SubmissionKey = "interactive", true, "chat"
	chat.Needs.CPUCores = 1
	chat.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}}}
	preview, err := r.PreviewReplicas(t.Context(), contract.ReplicaPreviewRequest{Sets: []contract.Spec{chat}})
	must(t, err)
	if q := preview.Sets[0][0]; !q.Ready || q.Machine != "worker" || q.WaitUS == nil || *q.WaitUS != 0 {
		t.Fatalf("preview: %+v", q)
	}
	set, err := r.Submit(t.Context(), contract.SubmitRequest{Spec: chat, Replicas: true})
	must(t, err)
	if j := r.read(t, set.FanOut.Children[0]); j.State != contract.StateRunning {
		t.Fatalf("the previewed engine is %s: %+v", j.State, j.Reason)
	}
}

// Jobs that fail teach no size. That they ended without trouble over memory
// lets as many run beside each other next; one that memory killed does not. The
// queue keeps which work each was and how much it took, so that small jobs of
// one kind say nothing about another.
func TestFailedJobsOfUnknownSizeStillWiden(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, pour.New()
	r := newRig(t, e)
	w := r.station("worker")
	w.SetupPermits = 8
	w.report(t)
	s := spec("piece")
	s.Needs.CPUCores = 1
	s.FanOut = &contract.FanOut{}
	for i := range 12 {
		s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprint(i)})
	}
	r.queue(t, s)
	var live []contract.AttemptRef
	next := func(want int) {
		t.Helper()
		r.plan(t)
		live = nil
		for _, d := range w.report(t).Directives {
			if d.Action == contract.ActStart {
				live = append(live, d.Ref)
			}
		}
		if len(live) != want {
			t.Fatalf("%d start, want %d", len(live), want)
		}
	}
	end := func(code string) {
		t.Helper()
		var reports []contract.AttemptReport
		for _, ref := range live {
			reports = append(reports, running(ref))
		}
		w.report(t, reports...)
		exit := 1
		for _, ref := range live {
			at := r.clock.Now()
			w.finish(t, contract.AttemptResult{Ref: ref, Released: true, Outcome: contract.OutcomeJobFault, StartedAt: &at, ExitCode: &exit, Run: time.Second,
				Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 2 << 30, Clean: true}}, Cause: &contract.Cause{Operation: "run", Class: "job", Code: code}})
		}
		w.report(t)
	}
	next(1)
	end("command_exit")
	next(2)
	end("command_exit")
	next(4)
	end("memory_killed")
	next(1)
	past := r.q.machines["worker"].unsized
	for i, x := range past {
		if killed := i >= 3; x.Work == "" || x.Work != past[0].Work || x.RAM != 2<<30 || x.Well == killed || x.Over != killed || !x.End.After(x.Start.Add(-1)) {
			t.Errorf("job %d of unknown size is kept as %+v", i, x)
		}
	}
	if len(past) != 7 {
		t.Errorf("%d jobs of unknown size are kept, want 7", len(past))
	}
}

// A plan that says what the last one said changes nothing, so it asks for no
// other. Room kept for a waiting job used to look new each time, and the queue
// planned and saved without end.
func TestKeptRoomDoesNotPlanForever(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, pour.New()
	r := newRig(t, e)
	w := r.station("worker")
	w.Sample.Pools[0].Pressure, w.Sample.Pools[0].FreeBytes = true, 3<<30 // nothing may start now
	w.report(t)
	id := r.queue(t, spec("waits")).ID
	q := r.env.q
	must(t, q.planPass())
	q.mu.Lock()
	kept := q.jobs[id].Opening != nil
	q.dirty = false
	q.mu.Unlock()
	if !kept {
		t.Fatal("no room is kept for the waiting job, so this shows nothing")
	}
	must(t, q.planPass())
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.dirty {
		t.Fatal("the same plan again asks for another")
	}
}

func pourRig(t *testing.T) *rig {
	t.Helper()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, pour.New()
	return newRig(t, e)
}

// A worker deletes a stopped job's files once its result is delivered, and
// the next disk reading shows it. Until then the planner stopped another job
// on almost every plan: up to six for production that needed one. And files
// that couldn't be deleted counted as on their way for ever.
func TestOneStopWhileFilesAreDeleted(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		stay, stops int // the files of how many can't be deleted
		began       bool
	}{{0, 1, true}, {1, 2, true}, {3, 2, false}} {
		t.Run(fmt.Sprint(tc.stay), func(t *testing.T) {
			stops, began := stopsForDisk(t, tc.stay)
			if stops != tc.stops || began != tc.began {
				t.Fatalf("%d stops, production began %t, want %d and %t", stops, began, tc.stops, tc.began)
			}
		})
	}
}

func stopsForDisk(t *testing.T, stay int) (stops int, began bool) {
	e := newEnv(t)
	e.cfg.Planner = pour.New()
	e.reopen()
	submit := func(name, class string, disk uint64) string {
		s := spec("x", name)
		s.Class, s.Preemptible, s.Needs.CPUCores, s.Needs.HostMemoryGB = class, class != "production", 1, 1
		s.Disk = &contract.DiskNeeds{ScratchBytes: disk << 30}
		return e.submit(s).ID
	}
	type run struct {
		id     uint64
		stays  bool
		ref    contract.AttemptRef
		disk   uint64
		phase  contract.AttemptPhase
		exited time.Time
	}
	var runs []*run
	var reading contract.Sample
	var next string
	started := uint64(0)
	inv := inventory
	inv.LogicalCPUs, inv.RAMBytes = 32, 128<<30
	step := func() {
		e.clock.Advance(2 * time.Second)
		now := e.clock.Now()
		if now.Sub(reading.DiskAt) >= 10*time.Second {
			room, rows := uint64(130), []contract.PendingWrite(nil)
			for _, r := range runs {
				room -= r.disk
				if r.phase == contract.PhaseRunning {
					rows = append(rows, contract.PendingWrite{ID: r.id, Owner: r.ref, Peak: r.disk << 30})
				}
			}
			reading.DiskAt = now
			reading.Disk = []contract.DiskVolume{{ID: "v", StateRoot: true, CacheRoot: true, FreeBytes: room << 30, TotalBytes: 400 << 30, RoomBytes: room << 30, LentBytes: 130 << 30, Writes: rows, Idle: &contract.IdleDisk{}}}
		}
		reading.At, reading.FreeCPUs = now, 24
		reading.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 128 << 30, FreeBytes: 100 << 30}}
		c := contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inv, SupportsSharedHost: true, SetupPermits: 8, Sample: reading}
		for _, r := range runs {
			if r.phase == contract.PhaseExited && now.Sub(r.exited) == 14*time.Second {
				if err := e.q.Complete(e.ctx, contract.AttemptResult{Ref: r.ref, Machine: "m1", Session: "s1", Outcome: contract.OutcomePlanned}); err != nil {
					t.Fatal(err)
				}
			}
			c.Attempts = append(c.Attempts, contract.AttemptReport{Ref: r.ref, Phase: r.phase, FilesStay: r.stays, Started: true, StartedAt: &t0})
		}
		reply, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		runs = slices.DeleteFunc(runs, func(r *run) bool { return r.phase == contract.PhaseReleased })
		for _, d := range reply.Directives {
			i := slices.IndexFunc(runs, func(r *run) bool { return r.ref == d.Ref })
			switch {
			case d.Action == contract.ActStart && i < 0:
				began = began || d.Ref.Job == next
				started++
				runs = append(runs, &run{id: started, ref: d.Ref, disk: d.Launch.DiskBytes >> 30, phase: contract.PhaseRunning})
			case d.Action == contract.ActStop && runs[i].phase == contract.PhaseRunning:
				runs[i].phase, runs[i].exited = contract.PhaseExited, now
				stops++
			case d.Action == contract.ActRelease && i >= 0:
				if !runs[i].stays && stay > 0 {
					runs[i].stays, stay = true, stay-1
				}
				if !runs[i].stays {
					runs[i].phase = contract.PhaseReleased
				}
			}
		}
		e.tick()
	}
	for i := range 3 {
		submit(fmt.Sprint("low", i), "experiment", 40)
	}
	for range 60 {
		step()
	}
	if len(runs) != 3 {
		t.Fatalf("%d of 3 run", len(runs))
	}
	next = submit("next", "production", 45)
	for range 60 {
		step()
	}
	return stops, began
}

// The background pass normally saves the first set's openings. A second
// admission can arrive before then, with both sets queued at the same time.
// Force every child ID tie-break and competitors that outrank the first set.
func TestReplicaReleaseOrder(t *testing.T) {
	t.Parallel()
	for _, order := range []string{"AABB", "ABAB", "ABBA", "BAAB", "BABA", "BBAA", "urgent", "other-project", "CBA"} {
		for _, plan := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/plan=%t", order, plan), func(t *testing.T) {
				testReplicaRelease(t, order, plan)
			})
		}
	}
}

func testReplicaRelease(t *testing.T, order string, plan bool) {
	r := pourRig(t)
	w := r.station("worker")
	w.Inventory.Kind.Platforms = []string{"cpu", "xpu"}
	w.Inventory.Kind.MemoryLayout = "discrete"
	for _, id := range []string{"xpu:0", "xpu:1"} {
		w.Inventory.Devices = append(w.Inventory.Devices, contract.Device{ID: id, Platform: "xpu", Fingerprint: id, MemoryBytes: 24 << 30})
		w.Sample.Pools = append(w.Sample.Pools, contract.Pool{Name: id, CapacityBytes: 24 << 30, FreeBytes: 24 << 30})
	}
	w.report(t)
	job := spec("train")
	job.Needs.Platform.Required = []string{"xpu"}
	job.Needs.MemoryGB, job.Needs.HostMemoryGB = 16, 8
	job.Class, job.Resumable, job.CheckpointPolicy = "experiment", true, "local_files"
	r.queue(t, job)
	r.queue(t, job)
	r.plan(t)
	var live []contract.AttemptReport
	for _, d := range w.report(t).Directives {
		if d.Action == contract.ActStart {
			live = append(live, running(d.Ref))
		}
	}
	if len(live) != 2 {
		t.Fatalf("%d starts", len(live))
	}
	w.report(t, live...)
	r.plan(t)
	s := spec("serve")
	s.Needs = job.Needs
	s.Class, s.Preemptible = "interactive", true
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "first"}, {Key: "second"}}}
	if order == "CBA" {
		s.FanOut.Pieces = s.FanOut.Pieces[:1]
	}
	submit := func(set byte) error {
		t.Helper()
		s.SubmissionKey = string(set)
		req := contract.SubmitRequest{Spec: s, Replicas: true}
		if order == "urgent" || order == "other-project" {
			_, err := r.Submit(t.Context(), req)
			return err
		}
		// Use the same admission transaction with deterministic child IDs.
		q := r.env.q
		a := foldSubmission(req)
		q.mu.RLock()
		a.epoch = q.beginFileCheck()
		q.mu.RUnlock()
		defer q.endFileCheck(a.epoch)
		err := q.preflightSubmission(t.Context(), a)
		must(t, err)
		must(t, a.preflight)
		ids := []string{newID()}
		for i := range order {
			if order[i] == set {
				ids = append(ids, fmt.Sprintf("%016x", i+1))
			}
		}
		a.jobs = prepareJobsWithIDs(a.spec, a.fp, "", func(i int) string { return ids[i] })
		q.lockForPlan()
		defer q.mu.Unlock()
		_, err = q.admit(a, nil)
		return err
	}
	must(t, submit('A'))
	if plan {
		r.react(t)
	}
	switch order {
	case "urgent":
		s.JobPriority = "urgent"
	case "other-project":
		s.Project = "a"
	case "CBA":
		// The second set may order a different save, even on the same host.
		must(t, submit('B'))
		if err := submit('C'); code(err) != "model_not_loaded" {
			t.Fatalf("third admission: %v", err)
		}
		return
	}
	if err := submit('B'); code(err) != "model_not_loaded" {
		t.Fatalf("competing admission: %v", err)
	}
}

func TestIdleReleaseAnswersDuringCheckin(t *testing.T) {
	r := pourRig(t)
	w := r.station("worker")
	w.Inventory.Kind.Platforms = []string{"cpu", "xpu"}
	w.Inventory.Kind.MemoryLayout = "discrete"
	w.Inventory.Devices = []contract.Device{{ID: "xpu:0", Platform: "xpu", Fingerprint: "card", MemoryBytes: 24 << 30}}
	w.Sample.Pools = append(w.Sample.Pools, contract.Pool{Name: "xpu:0", CapacityBytes: 24 << 30, FreeBytes: 24 << 30})
	w.report(t)
	s := spec("serve")
	s.Needs.Platform.Required = []string{"xpu"}
	s.Needs.MemoryGB, s.Needs.HostMemoryGB = 16, 4
	s.Class, s.Preemptible, s.ExclusiveDevice, s.ReplicaDrainSeconds = "interactive", true, true, 1800
	s.SubmissionKey = "serve"
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}}}
	_, err := r.Submit(t.Context(), contract.SubmitRequest{Spec: s, QueueReplicas: true})
	must(t, err)
	r.plan(t)
	engine := w.start(t)
	w.report(t, running(engine))
	job := spec("batch")
	job.Needs = s.Needs
	head := r.queue(t, job)
	r.plan(t)
	idle := []contract.IdleEngine{{AttemptRef: engine, ReloadMS: 1}}
	q := r.env.q
	if a := q.IdleRelease(t.Context(), idle); a.Head != head.ID {
		t.Fatalf("no initial advice: %+v, job %+v", a, r.read(t, head.ID).Reason)
	}
	peer := r.station("peer")
	checkedIn := false
	a := q.idleRelease(t.Context(), idle, func() bool {
		if !checkedIn {
			peer.report(t)
			checkedIn = true
		}
		return true
	})
	if !checkedIn || a.Head != head.ID || len(a.Engines) != 1 || a.Engines[0] != engine {
		t.Fatalf("check-in %v, advice %+v, want head %s and engine %+v", checkedIn, a, head.ID, engine)
	}
}

func TestQueueDoesNotGrantRoomBothWaitersNeed(t *testing.T) {
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Register = environment.Variants, environment.Register
	r := newRig(t, e)
	w := r.station("worker")
	const gib = 1 << 30
	w.Inventory.RAMBytes = 22 * gib
	ram := &w.Sample.Pools[0]
	ram.CapacityBytes, ram.FreeBytes = 22*gib, 22*gib
	w.report(t)
	submit := func(name string, memory float64, limit, priority string) contract.Job {
		s := spec(name)
		s.Needs.HostMemoryGB, s.WallTime, s.JobPriority = memory, limit, priority
		s.Preemptible = priority == "low"
		return r.queue(t, s)
	}
	busy := submit("busy", 18, "25s", "normal")
	r.plan(t)
	active := w.start(t)
	if active.Job != busy.ID {
		t.Fatal("worker did not get the initial job")
	}
	ram.FreeBytes = 4 * gib
	w.Sample.Attempts = []contract.AttemptReading{{
		Ref: active, Clean: true, Cores: 1, Footprint: map[string]uint64{"ram": 18 * gib},
	}}
	w.report(t, running(active))
	first := submit("first", 16, "2m", "normal")
	r.plan(t)
	second := submit("second", 5, "2m", "normal")
	low := submit("low", 3, "5m", "low")
	r.plan(t)

	inFlight := []contract.AttemptReport{running(active)}
	lowStarted := false
	for _, directive := range w.report(t, inFlight...).Directives {
		if directive.Action == contract.ActStart && directive.Ref.Job == low.ID {
			lowStarted = true
			inFlight = append(inFlight, running(directive.Ref))
			ram.FreeBytes = gib
			w.Sample.Attempts = append(w.Sample.Attempts, contract.AttemptReading{
				Ref: directive.Ref, Clean: true, Cores: 1, Footprint: map[string]uint64{"ram": 3 * gib},
			})
		}
	}
	w.report(t, inFlight...)
	for range 23 {
		r.clock.Advance(time.Second)
		w.report(t, inFlight...)
	}
	w.finish(t, contract.AttemptResult{Ref: active, Released: true, Success: true})
	inFlight = inFlight[1:]
	ram.FreeBytes = 22 * gib
	w.Sample.Attempts = w.Sample.Attempts[1:]
	if lowStarted {
		ram.FreeBytes -= 3 * gib
	}
	w.report(t, inFlight...)
	r.plan(t)
	view, err := r.View(t.Context())
	must(t, err)
	starts := view.Plan.Starts
	stops := view.Plan.Stops
	t.Logf("grant before release: %t, starts after release: %d, stops after release: %d", lowStarted, len(starts), len(stops))
	if lowStarted || len(stops) != 0 || len(starts) != 2 ||
		!slices.ContainsFunc(starts, func(s contract.Start) bool { return s.Job == first.ID }) ||
		!slices.ContainsFunc(starts, func(s contract.Start) bool { return s.Job == second.ID }) {
		t.Fatalf("wanted both waiting jobs to get the released room: starts %+v, stops %+v, reasons %+v", starts, stops, view.Plan.Reasons)
	}
}
