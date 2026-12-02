package scenario

import (
	"testing"
	"time"
)

// exclusive pins whole-host exclusivity, advanced.exclusive: host, from the
// #2664 review fixtures. The job runs with nothing beside it. While it is
// ready and waiting it keeps one eligible machine from lower-ranked starts,
// taking an empty machine first, and every other machine keeps admitting.
// Main refuses the field, so only the planner rewrite runs these until its
// swap.
func (suite suite) exclusive(t *testing.T) {
	pinned := func(s Spec, role fleetRole) Spec {
		if role != "" {
			if s.Advanced == nil {
				s.Advanced = &Advanced{}
			}
			s.Advanced.Pin = &Pin{Host: string(role), Reason: "architecture: qualify this machine"}
		}
		return s
	}
	small := func(role fleetRole) Spec {
		s := scenarioJob()
		s.Name, s.Needs.CPUCores = "small", 1
		return pinned(s, role)
	}
	whole := func(role fleetRole) Spec {
		s := scenarioJob()
		s.Name, s.Advanced = "whole-host", &Advanced{Exclusive: "host"}
		return pinned(s, role)
	}
	// Two CPU machines without a slot limit. Both kinds of work have a
	// measured 1 GiB peak, so memory alone would let them run side by side.
	fleet := func(t *testing.T) *scenarioFleet {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		for _, role := range []fleetRole{cpuNode, peerCPU} {
			m := f.workers[role]
			m.MaxJobs = 0
			f.workers[role] = m
		}
		for _, s := range []Spec{small(cpuNode), whole(cpuNode)} {
			j := f.start(cpuNode, f.submit(s).ID)
			f.advance(time.Minute)
			done := scenarioResult(j)
			done.Success, done.OutputRefs = true, FileManifest{"result.txt": f.upload("result\n")}
			done.MemoryPeak = &MemoryPeak{HostGB: 1, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: 1, Complete: true}}}
			f.call("/api/workers/complete", done, nil)
		}
		return f
	}
	offers := func(f *scenarioFleet, role fleetRole, running ...*Job) []*Job {
		return offered(f.check(role, running...))
	}

	t.Run("a whole-host job takes an empty machine and runs alone", func(t *testing.T) {
		f := fleet(t)
		holder := f.start(cpuNode, f.submit(small(cpuNode)).ID)
		w := f.start(peerCPU, f.submit(whole("")).ID)
		f.advance(time.Second)
		beside := f.submit(small(peerCPU))
		f.noOffer(peerCPU, w)
		other := f.start(cpuNode, f.submit(small(cpuNode)).ID)
		f.succeed(w, peerCPU)
		f.succeed(f.start(peerCPU, beside.ID), peerCPU)
		f.succeed(holder, cpuNode)
		f.succeed(other, cpuNode)
	})

	t.Run("a waiting whole-host job keeps one busy machine and the rest keep admitting", func(t *testing.T) {
		f := fleet(t)
		running := map[fleetRole][]*Job{}
		for _, role := range []fleetRole{cpuNode, peerCPU} {
			running[role] = append(running[role], f.start(role, f.submit(small(role)).ID))
		}
		w := f.submit(whole(""))
		var kept fleetRole
		for round := range 3 {
			for _, role := range []fleetRole{cpuNode, peerCPU} {
				f.advance(time.Second)
				j := f.submit(small(role))
				got := offers(f, role, running[role]...)
				switch {
				case len(got) == 1 && got[0].ID == j.ID:
					running[role] = append(running[role], f.launch(role, got[0]))
				case len(got) == 0 && (kept == "" || kept == role):
					kept = role
				default:
					t.Fatalf("round %d on %s: offers %d, kept %q", round, role, len(got), kept)
				}
			}
		}
		if kept == "" {
			t.Fatal("no machine was kept for the whole-host job")
		}
		f.expect(w.ID, "queued", "")
		for _, j := range running[kept] {
			f.succeed(j, kept)
		}
		if got := offers(f, kept); len(got) != 1 || got[0].ID != w.ID {
			t.Fatalf("the drained machine did not start the whole-host job: %d offers", len(got))
		}
	})

	t.Run("two waiting whole-host jobs keep different machines", func(t *testing.T) {
		f := fleet(t)
		running := map[fleetRole]*Job{}
		for _, role := range []fleetRole{cpuNode, peerCPU} {
			running[role] = f.start(role, f.submit(small(role)).ID)
		}
		first, second := f.submit(whole("")), f.submit(whole(""))
		for _, role := range []fleetRole{cpuNode, peerCPU} {
			f.advance(time.Second)
			f.submit(small(role))
			f.noOffer(role, running[role])
		}
		started := map[string]bool{}
		for _, role := range []fleetRole{cpuNode, peerCPU} {
			f.succeed(running[role], role)
			for _, j := range offers(f, role) {
				started[j.ID] = true
			}
		}
		if !started[first.ID] || !started[second.ID] {
			t.Fatalf("both whole-host jobs did not start once their machines drained: %v", started)
		}
	})

	t.Run("higher-tier work still starts on a kept machine", func(t *testing.T) {
		f := fleet(t)
		holder := f.start(cpuNode, f.submit(small(cpuNode)).ID)
		f.submit(whole(cpuNode))
		f.advance(time.Second)
		f.submit(small(cpuNode))
		f.noOffer(cpuNode, holder)
		high := small(cpuNode)
		high.Class = "production"
		j := f.submit(high)
		if got := offers(f, cpuNode, holder); len(got) != 1 || got[0].ID != j.ID {
			t.Fatalf("a kept machine refused higher-tier work: %d offers", len(got))
		}
	})

	t.Run("a whole-host job keeps nothing before its upstream finishes", func(t *testing.T) {
		f := fleet(t)
		producer := f.submit(small(cpuNode))
		// Ranked above its producer, it would deadlock if it kept the
		// machine while its upstream ran.
		next := whole(cpuNode)
		next.Class = "production"
		next.After = &PieceDependency{Job: producer.ID, Outputs: map[string]string{"upstream.txt": "result.txt"}}
		consumer := f.submit(next)
		p := f.start(cpuNode, producer.ID)
		f.expect(consumer.ID, "queued", "")
		f.succeed(p, cpuNode)
		f.succeed(f.start(cpuNode, consumer.ID), cpuNode)
	})

	t.Run("whole-host jobs waiting for one machine take turns in rank order", func(t *testing.T) {
		f := fleet(t)
		holder := f.start(cpuNode, f.submit(small(cpuNode)).ID)
		first := f.submit(whole(cpuNode))
		f.advance(time.Second)
		second := f.submit(whole(cpuNode))
		f.noOffer(cpuNode, holder)
		f.succeed(holder, cpuNode)
		a := f.start(cpuNode, first.ID)
		f.noOffer(cpuNode, a)
		f.succeed(a, cpuNode)
		f.succeed(f.start(cpuNode, second.ID), cpuNode)
	})
}
