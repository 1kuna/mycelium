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
