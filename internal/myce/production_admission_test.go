package myce

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestProductionAdmissionRepeatedPreemptionBackoff(t *testing.T) {
	for _, next := range []string{"expiry", "other-host", "outside-window"} {
		t.Run(next, func(t *testing.T) {
			q, clock := fixture(t)
			if err := q.SetLossTimeouts(time.Hour, time.Hour, time.Hour); err != nil {
				t.Fatal(err)
			}
			a := machine("a", "fake", "host-a")
			if err := q.ConfigureHosts(map[string]HostPolicy{"host-a": {ProductionHold: false}}); err != nil {
				t.Fatal(err)
			}
			victim := submit(t, q, spec("experiment"))
			var first *Job
			for i := range 2 {
				run := check(t, q, a, nil).Job
				if run == nil || run.ID != victim.ID {
					t.Fatal("retry before threshold withheld", run)
				}
				if i == 0 {
					first = run
				}
				if err := q.Started(result(run, false)); err != nil {
					t.Fatal(err)
				}
				if next == "outside-window" && i == 1 {
					clock.Advance(2*ProductionStartTimeout + time.Second)
				}
				p := spec("production")
				p.AllowedMachines = []string{a.ID}
				prod := submit(t, q, p)
				if !check(t, q, a, run).Stop {
					t.Fatal("production did not preempt experiment")
				}
				finishInterrupted(t, q, run)
				run = check(t, q, a, nil).Job
				if run == nil || run.ID != prod.ID {
					t.Fatal("production withheld", run)
				}
				finish(t, q, run, true)
			}
			if next == "outside-window" {
				if got := check(t, q, a, nil).Job; got == nil || got.ID != victim.ID {
					t.Fatal("unrelated old preemption counted", got)
				}
				return
			}
			if got := check(t, q, a, nil).Job; got != nil {
				t.Fatal("admitted third churn cycle", got.ID)
			}
			if reason := runtimeJob(t, q, victim.ID).Reason; !strings.Contains(reason, "production preemption back-off") || !strings.Contains(reason, "150s") {
				t.Fatal("missing status reason", reason)
			}
			if err := q.Complete(result(first, true)); !errors.Is(err, ErrStale) {
				t.Fatal("stale attempt accepted", err)
			}
			q = reopenCancellationQueue(t, q, clock)
			if got := check(t, q, a, nil).Job; got != nil {
				t.Fatal("back-off lost on restart", got.ID)
			}
			if next == "other-host" {
				sibling := machine("a-sibling", "fake", "host-a")
				if got := check(t, q, sibling, nil).Job; got != nil {
					t.Fatal("sibling worker bypassed physical-host back-off", got.ID)
				}
				other := machine("b", "fake", "host-b")
				if got := check(t, q, other, nil).Job; got == nil || got.ID != victim.ID {
					t.Fatal("other host withheld", got)
				}
				return
			}
			clock.Advance(ProductionStartTimeout - time.Second)
			if got := check(t, q, a, nil).Job; got != nil {
				t.Fatal("back-off expired early", got.ID)
			}
			clock.Advance(time.Second)
			if got := check(t, q, a, nil).Job; got == nil || got.ID != victim.ID {
				t.Fatal("back-off did not expire", got)
			}
		})
	}
}
