package core

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/pour"
)

// The new planner drives a whole queue, over either engine: it fills the
// machine past what jobs claim, its grants survive the recheck that delivers
// them, production gets its place with no more stopped than that takes, and
// what was stopped runs again.
func TestPourRunsTheQueue(t *testing.T) {
	t.Parallel()
	for _, returned := range []bool{false, true} {
		t.Run(fmt.Sprintf("returned=%t", returned), func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, pour.New()
			watched, shown := 0, contract.Snapshot{}
			var runs []contract.Observation
			e.cfg.Show = func(s contract.Snapshot, _ contract.Plan, finished []contract.Observation) { shown, runs = s, finished }
			// A shadow plans on what it was shown while the queue moves on.
			var shadow sync.WaitGroup
			defer shadow.Wait()
			e.cfg.Watch = func(s contract.Snapshot, p contract.Plan) {
				watched += len(p.Starts)
				shadow.Go(func() { pour.New().Plan(s) })
			}
			r := newRig(t, e, returned)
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
				for _, d := range w.exchange(t, reports()...).Directives {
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
			round()
			if live[prod].Job == "" {
				t.Fatalf("production waits after its room was cleared: %+v", r.read(t, prod).Reason)
			}
			r.restart(t)
			w.report(t, reports()...)
			finish(prod, contract.OutcomeAccepted)
			round()
			if live[out].Attempt != 2 {
				t.Fatalf("the stopped job did not run again: %+v", r.read(t, out).Reason)
			}
			if watched < 5 {
				t.Fatalf("a watcher saw %d starts, want all 5", watched)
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
		})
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
	for _, returned := range []bool{false, true} {
		t.Run(fmt.Sprintf("returned=%t", returned), func(t *testing.T) {
			t.Parallel()
			e, b := newEnv(t), &brittle{Planner: pour.New()}
			e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, b
			r := newRig(t, e, returned)
			w := r.station("worker")
			w.report(t)
			first := r.queue(t, spec("first"))
			r.plan(t)
			d := find(w.exchange(t), contract.ActStart)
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
				if again := find(w.exchange(t, running(d.Ref)), contract.ActStart); again != nil {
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
			if d = find(w.exchange(t), contract.ActStart); d != nil {
				t.Fatalf("delivered %+v without a check", d.Ref)
			}
			b.checks = false
			w.report(t)
			r.plan(t)
			if d = find(w.exchange(t), contract.ActStart); d == nil || d.Ref.Job != second.ID {
				t.Fatalf("after the crashes the waiting job got %+v: %+v", d, r.read(t, second.ID).Reason)
			}
			if view, err := r.View(t.Context()); err != nil || view.Plan.Failed != nil {
				t.Fatalf("the alert stays: %+v, %v", view.Plan.Failed, err)
			}
		})
	}
}

// A grant made on what the queue has learned about the guesses already
// running is delivered on the same numbers. The recheck once went back to the
// guess, and the same job was granted and refused without end.
func TestPourDeliversWhatItLearned(t *testing.T) {
	t.Parallel()
	pourEngine(t, func(t *testing.T, r *rig) {
		w := r.station("worker")
		w.Sample.Pools[0].FreeBytes, w.Inventory.RAMBytes = 24<<30, 24<<30
		w.Sample.Pools[0].CapacityBytes = 24 << 30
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
		for i := range 6 {
			s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprint(i)})
		}
		r.queue(t, s)
		r.plan(t)
		var live []contract.AttemptRef
		for _, d := range w.exchange(t).Directives {
			if d.Action == contract.ActStart {
				live = append(live, d.Ref)
			}
		}
		if len(live) != 2 {
			t.Fatalf("%d unsized pieces run on 8 cores, want 2", len(live))
		}
		// Each was given half the machine. One ends having used a gigabyte.
		reports := func() (rs []contract.AttemptReport) {
			for _, ref := range live {
				rs = append(rs, running(ref))
			}
			return rs
		}
		w.report(t, reports()...)
		w.finish(t, contract.AttemptResult{Ref: live[0], Released: true, Success: true, ExitCode: &exit, Run: 60e9,
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 1 << 30, Clean: true}}})
		live = live[1:]
		big := spec("big") // needs the room the other piece no longer holds
		big.Class, big.Needs.CPUCores, big.Needs.HostMemoryGB = "production", 1, 18
		id := r.queue(t, big).ID
		for range 3 {
			w.report(t, reports()...)
			r.plan(t)
			for _, d := range w.exchange(t, reports()...).Directives {
				if d.Action == contract.ActStart {
					live = append(live, d.Ref)
				}
			}
		}
		if j := r.read(t, id); j.State != contract.StateRunning || j.Attempt != 1 {
			t.Fatalf("after 3 rounds it is %s on attempt %d: %+v", j.State, j.Attempt, j.Reason)
		}
	})
}

// The worker put a job back because memory ran short. It starts again with
// room for what it had reached, not on the guess that was too small.
func TestPourRemembersTheSizeOfAJobPutBack(t *testing.T) {
	t.Parallel()
	pourEngine(t, func(t *testing.T, r *rig) {
		const reached = 11 << 30
		w := r.station("worker")
		w.Sample.Pools[0].FreeBytes, w.Sample.Pools[0].CapacityBytes, w.Inventory.RAMBytes = 16<<30, 16<<30, 16<<30
		w.report(t)
		s := spec("grows")
		s.Needs.CPUCores = 4
		id := r.queue(t, s).ID
		start := func() (contract.AttemptRef, uint64, contract.MemorySource) {
			t.Helper()
			for range 3 {
				r.plan(t)
				for _, d := range w.exchange(t).Directives {
					if d.Action == contract.ActStart {
						l := w.launch(t, &d)
						sources := l.MemorySources
						if d.Permit != nil {
							sources = d.Permit.MemorySources
						}
						return d.Ref, l.Expected["ram"], sources["ram"]
					}
				}
			}
			t.Fatalf("it did not start: %+v", r.read(t, id).Reason)
			return contract.AttemptRef{}, 0, ""
		}
		ref, expected, source := start()
		if source != contract.MemoryGuess || expected >= reached {
			t.Fatalf("first start expects %d from %q", expected, source)
		}
		w.report(t, running(ref))
		w.finish(t, contract.AttemptResult{Ref: ref, Released: true, Outcome: contract.OutcomePlanned, StopKind: contract.StopMemory, Run: 60e9,
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: reached, Expected: expected, OverE: true, Clean: true}}})
		w.report(t)
		if j := r.read(t, id); j.State.Terminal() {
			t.Fatalf("a job put back is %s: %+v", j.State, j.Reason)
		}
		if _, expected, _ := start(); expected < reached {
			t.Fatalf("it reached 11 GiB and starts again expecting %d", expected)
		}
	})
}

// The queue tells the planner how fast each job's memory grows, from two
// readings of a worker that does not say so itself.
func TestGrowthComesFromTwoReadings(t *testing.T) {
	t.Parallel()
	a, b, c := contract.AttemptRef{Job: "a", Attempt: 1}, contract.AttemptRef{Job: "b", Attempt: 1}, contract.AttemptRef{Job: "c", Attempt: 1}
	reading := func(at time.Duration, rs ...contract.AttemptReading) contract.Sample {
		return contract.Sample{At: t0.Add(at), Attempts: rs}
	}
	said := map[string]float64{"ram": 7}
	first := reading(0, contract.AttemptReading{Ref: a, Footprint: map[string]uint64{"ram": 100}}, contract.AttemptReading{Ref: b, Footprint: map[string]uint64{"ram": 100}})
	next := reading(2*time.Second, contract.AttemptReading{Ref: a, Footprint: map[string]uint64{"ram": 300}},
		contract.AttemptReading{Ref: b, Footprint: map[string]uint64{"ram": 300}, Growth: said}, contract.AttemptReading{Ref: c, Footprint: map[string]uint64{"ram": 300}})
	got := withGrowth(first, next)
	if got.Attempts[0].Growth["ram"] != 100 || got.Attempts[1].Growth["ram"] != 7 || got.Attempts[2].Growth != nil || next.Attempts[0].Growth != nil {
		t.Fatalf("%+v", got.Attempts)
	}
	next.Attempts[1].Growth = nil
	if again := withGrowth(got, next); again.Attempts[0].Growth["ram"] != 100 || again.Attempts[1].Growth["ram"] != 7 {
		t.Fatalf("the same reading again: %+v", again.Attempts)
	}
}

// A chat model's preview comes from the planner that would place it. Today's
// planner keeps a machine to itself for work nobody has sized, and would say
// that this one has no room.
func TestPourPreviewsWhatItWouldPlace(t *testing.T) {
	t.Parallel()
	pourEngine(t, func(t *testing.T, r *rig) {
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
	})
}

func pourEngine(t *testing.T, test func(*testing.T, *rig)) {
	for _, returned := range []bool{false, true} {
		t.Run(fmt.Sprintf("returned=%t", returned), func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.cfg.Variants, e.cfg.Register, e.cfg.Planner = environment.Variants, environment.Register, pour.New()
			test(t, newRig(t, e, returned))
		})
	}
}
