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
			e.cfg.Watch = func(s contract.Snapshot, p contract.Plan) { watched += len(p.Starts) }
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
		exit := 0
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
