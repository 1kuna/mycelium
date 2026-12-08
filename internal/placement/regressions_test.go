package placement

// Regressions for planner and checker defects that review rounds and property
// sweeps found and no differential seed reproduces. Each fails when its fix is
// reverted.

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// Sol's first MY-71 review of PR 2674. Each test fails when its fix is
// reverted: the planner's for findings 1 and 3, the checker's for 1 and 4.

// violations lists the properties a plan breaks, by property name.
func violations(s Snapshot, p Plan, clock Clock) []string {
	var out []string
	for _, v := range CheckPlan(s, p, clock) {
		out = append(out, v.Property+": "+v.Detail)
	}
	return out
}

func breaks(s Snapshot, p Plan, clock Clock, property, ruling string) bool {
	return slices.ContainsFunc(CheckPlan(s, p, clock), func(v Violation) bool { return v.Property == property && v.Ruling == ruling })
}

// installed is the snapshot after the plan's starts became live attempts,
// acknowledged at once.
func installed(s Snapshot, p Plan, now time.Time) Snapshot {
	out := s
	out.Jobs = slices.Clone(s.Jobs)
	for _, st := range p.Starts {
		for i := range out.Jobs {
			if j := &out.Jobs[i]; j.ID == st.Job {
				j.Attempts = append(slices.Clone(j.Attempts), Attempt{Number: len(j.Attempts) + 1, Machine: st.Machine, Session: "s-" + st.Machine,
					Platform: st.Platform, Devices: st.Devices, Cores: st.Cores, RAM: st.RAM, Card: st.Card, Offered: now, Started: now, Live: true})
			}
		}
	}
	return out
}

// Finding 1: on an idle unified CUDA host a higher-ranked CPU job cools down
// for one second. A lower-ranked first CUDA run there holds the machine alone
// until it is measured, so starting it delays the higher job past its
// cooldown (MY-70). The planner's forecast counts that custody, and the rank
// check counts the cooldown's end.
func TestColdUnifiedRunWaitsForACoolingHead(t *testing.T) {
	now := at.Now()
	m := Machine{ID: "u", Session: "s-u", OS: "linux", Arch: "arm64", Cores: 8, MemoryTotal: 64, RAM: Pool{Free: 60, Capacity: 64},
		Cards: []Card{{ID: "0", Backend: "cuda", Unified: true}}}
	cpu := Job{ID: "cpu", Project: "w4", QueuedAt: t0, Needs: Needs{AvoidUntil: map[string]time.Time{"u": now.Add(time.Second)}},
		History: []Run{{Platform: armCPU, RAM: 1, Took: time.Minute}}}
	cold := Job{ID: "cold", Project: "low", QueuedAt: t0.Add(time.Second), Needs: Needs{Backends: []string{"cuda"}, HostRAM: 4}}
	s := Snapshot{Machines: []Machine{m}, Jobs: []Job{cpu, cold}, Policy: weights}
	if got := Place(s, at); len(got.Starts) != 0 {
		t.Fatalf("a solitary first run started ahead of a head cooling down for 1 s: %+v", got.Starts)
	}
	// The rank check flags the start the unfixed planner made.
	bad := Plan{Starts: []Start{{Job: "cold", Machine: "u", Platform: unifiedCUDA, Devices: []string{"0"}, Cores: 1, RAM: 4}}}
	if v := CheckRank(s, bad.Starts, nil, at); len(v) != 1 || !strings.Contains(v[0].Detail, "cpu") {
		t.Fatalf("the rank check missed the cooldown's end: %v", v)
	}
	// Across the beat: with the cold run live, the head can't start when its
	// cooldown ends; without it, it can.
	later := fixed(now.Add(time.Second))
	if got := Place(installed(s, bad, now), later); acts(got, "cpu") {
		t.Fatalf("the fixture doesn't hold the machine alone: %+v", got.Starts)
	}
	if got := Place(s, later); got.Starts[0].Job != "cpu" {
		t.Fatalf("the head didn't start once cooled: %+v", got.Starts)
	}
	// Ending before the cooldown does, a timed lower job still runs.
	short := cold
	short.Needs.Backends = nil
	short.History = []Run{{Platform: armCPU, RAM: 1, Took: 500 * time.Millisecond}}
	s.Jobs[1] = short
	if got := Place(s, at); !acts(got, "cold") {
		t.Fatalf("timed backfill that ends first waited: %+v", got)
	}
}

// Finding 3: a MY-26 move keeps production's repeat-stop grace, and needs a
// recorded hard reason, which a pin alone isn't.
func TestMovesKeepGraceAndNeedARecordedReason(t *testing.T) {
	gpu := func(id string) Machine {
		return Machine{ID: id, Session: "s-" + id, OS: "linux", Arch: "amd64", Cores: 8, Slots: 1, RAM: Pool{Free: 40, Capacity: 64},
			Cards: []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 8, Capacity: 8}}}}
	}
	peer := Machine{ID: "peer", Session: "s-peer", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 64, Capacity: 64}}
	saver := cpuHolder("saver", "p", 1, t0)
	saver.Saved, saver.Resume = true, []string{"linux/amd64/cpu"}
	saver.Attempts[0].Machine, saver.Attempts[0].Session = "gpu", "s-gpu"
	demand := Job{ID: "demand", Project: "p", QueuedAt: t0.Add(time.Second),
		Needs:   Needs{Backends: []string{"cuda"}, Reasons: map[string]string{"backend:cuda": "architecture: CUDA kernels"}},
		History: []Run{{Platform: "linux/amd64/cuda/discrete", RAM: 1, Card: 1, Took: time.Minute}}}
	moves := func(s Snapshot, clock Clock) []Stop {
		p := Place(s, clock)
		if v := violations(s, p, clock); len(v) > 0 {
			t.Errorf("%v", v)
		}
		return slices.DeleteFunc(p.Stops, func(st Stop) bool { return st.Cause != "move" })
	}
	t.Run("repeat-stop grace", func(t *testing.T) {
		restarted := saver
		restarted.PreemptionCount = 2
		restarted.Attempts = []Attempt{saver.Attempts[0]}
		restarted.Attempts[0].Number, restarted.Attempts[0].Started = 3, at.Now().Add(-time.Second)
		s := Snapshot{Machines: []Machine{gpu("gpu"), peer}, Jobs: []Job{restarted, demand}}
		if got := moves(s, at); len(got) != 0 {
			t.Fatalf("a move inside the repeat-stop grace: %+v", got)
		}
		if got := moves(s, fixed(at.Now().Add(stopGrace))); len(got) != 1 {
			t.Fatalf("no move once the grace passed: %+v", got)
		}
	})
	t.Run("a pin needs its recorded reason", func(t *testing.T) {
		pinned := demand
		pinned.Needs.Reasons, pinned.Needs.Pin = nil, Pin{Machine: "gpu"}
		s := Snapshot{Machines: []Machine{gpu("gpu"), gpu("gpu2"), peer}, Jobs: []Job{saver, pinned}}
		s.Machines[1].Slots = 0
		s.Jobs = append(s.Jobs, Job{ID: "busy", Project: "q", Attempts: []Attempt{{Number: 1, Machine: "gpu2", Session: "s-gpu2",
			Platform: "linux/amd64/cuda/discrete", Devices: []string{"0"}, Cores: 8, RAM: 1, Card: 8, Started: t0, Live: true}}})
		if got := moves(s, at); len(got) != 0 {
			t.Fatalf("a pin with no recorded reason moved work: %+v", got)
		}
		s.Jobs[1].Needs.Reasons = map[string]string{"host": "architecture: qualify this machine"}
		if got := moves(s, at); len(got) != 1 {
			t.Fatalf("a reasoned pin didn't move portable work: %+v", got)
		}
	})
	t.Run("a pin alone proves no scarcity on the only GPU host", func(t *testing.T) {
		// With one CUDA host every CUDA demand finds one machine, so only the
		// missing reason keeps a pin-only demand from moving work (Sol's second
		// review: the mutant "a pin alone is a hard reason" survived on two
		// hosts).
		pinned := demand
		pinned.Needs.Reasons, pinned.Needs.Pin = nil, Pin{Machine: "gpu"}
		s := Snapshot{Machines: []Machine{gpu("gpu"), peer}, Jobs: []Job{saver, pinned}}
		if got := moves(s, at); len(got) != 0 {
			t.Fatalf("a pin with no recorded reason moved work off the only GPU host: %+v", got)
		}
	})
	t.Run("a pin binds scarcity only with its own reason", func(t *testing.T) {
		// A CUDA reason without a host reason: the pinned host isn't the only
		// one that can run the demand, so nothing moves.
		pinned := demand
		pinned.Needs.Pin = Pin{Machine: "gpu"}
		s := Snapshot{Machines: []Machine{gpu("gpu"), gpu("gpu2"), peer}, Jobs: []Job{saver, pinned}}
		s.Machines[1].Slots = 0
		s.Jobs = append(s.Jobs, Job{ID: "busy", Project: "q", Attempts: []Attempt{{Number: 1, Machine: "gpu2", Session: "s-gpu2",
			Platform: "linux/amd64/cuda/discrete", Devices: []string{"0"}, Cores: 8, RAM: 1, Card: 8, Started: t0, Live: true}}})
		if got := moves(s, at); len(got) != 0 {
			t.Fatalf("an unreasoned pin made a host scarce: %+v", got)
		}
	})
	t.Run("the checker requires the reason on its own", func(t *testing.T) {
		s := Snapshot{Machines: []Machine{gpu("gpu"), peer}, Jobs: []Job{saver, demand}}
		s.Jobs[1].Needs.Reasons = nil
		bad := Plan{Stops: []Stop{{Job: "saver", Attempt: 1, Machine: "gpu", Cause: "move", For: "demand", Save: true, Destination: "peer",
			Fence: Fence{Machine: "gpu", Session: "s-gpu", Job: "saver", Attempt: 1}}}}
		if !breaks(s, bad, at, "production", "MY-26") {
			t.Fatalf("a move for a demand with no recorded reason passed: %v", violations(s, bad, at))
		}
		s.Jobs[1].Needs.Reasons = demand.Needs.Reasons
		if breaks(s, bad, at, "production", "MY-26") {
			t.Fatalf("a legal move failed: %v", violations(s, bad, at))
		}
	})
}

// Finding 4: each of Sol's mutant plans breaks a property; its valid control
// doesn't.
func TestPropertiesCatchSafetyRegressions(t *testing.T) {
	type check struct{ property, ruling string }
	for _, tc := range []struct {
		name      string
		snap      Snapshot
		bad, good func(Snapshot) Plan
		want      check
	}{{
		name: "a learned 80 GiB card job on an 8 GiB card",
		snap: Snapshot{Machines: []Machine{cards("h", "xpu", 8, 1)}, Jobs: []Job{learnedCard("big", "p", "experiment", "xpu", 80, time.Minute, t0)}},
		bad: func(Snapshot) Plan {
			return Plan{Starts: []Start{{Job: "big", Machine: "h", Platform: xpuCard, Devices: []string{"0"}, Cores: 1, RAM: 1, Card: 80, Fence: Fence{Machine: "h", Session: "s-h", Job: "big"}}}}
		},
		good: func(s Snapshot) Plan { return Place(s, at) },
		want: check{"memory", "MY-60"},
	}, {
		name: "admission against a stale measured sample",
		snap: func() Snapshot {
			m := cards("h", "xpu", 8, 0)
			m.RAM = Pool{Free: 60, Capacity: 64, Measured: true, Stale: true}
			return Snapshot{Machines: []Machine{m}, Jobs: []Job{{ID: "j", Project: "p", History: []Run{{Platform: amdCPU, RAM: 1}}}}}
		}(),
		bad: func(Snapshot) Plan {
			return Plan{Starts: []Start{{Job: "j", Machine: "h", Platform: amdCPU, Cores: 1, RAM: 1, Measured: true, Fence: Fence{Machine: "h", Session: "s-h", Job: "j"}}}}
		},
		good: func(s Snapshot) Plan { return Place(s, at) },
		want: check{"memory", "MY-60"},
	}, {
		name: "production joins an experiment's CUDA card",
		snap: Snapshot{Machines: []Machine{cards("h", "cuda", 24, 1)},
			Jobs: []Job{holding("exp", "q", "experiment", "cuda", 4, 0, t0), learnedCard("prod", "p", "production", "cuda", 4, time.Minute, t0)}},
		bad: func(Snapshot) Plan {
			return Plan{Starts: []Start{{Job: "prod", Machine: "h", Platform: "linux/amd64/cuda/discrete", Devices: []string{"0"}, Cores: 1, RAM: 1, Card: 4,
				Fence: Fence{Machine: "h", Session: "s-h", Job: "prod"}}}}
		},
		good: func(s Snapshot) Plan { return Place(s, at) },
		want: check{"production", "MY-50"},
	}, {
		name: "a memory stop takes the card's only production attempt",
		snap: func() Snapshot {
			m := cards("h", "xpu", 8, 1)
			m.Cards[0].Free, m.Cards[0].Usage = -1, map[AttemptKey]Usage{{"card", 1}: use(9)}
			card := holding("card", "p", "production", "xpu", 4, 0, t0)
			card.Resumable = true
			other := cpuHolder("cpu", "p", 1, t0)
			other.Class, other.Attempts[0].Machine, other.Attempts[0].Session = "production", "h", "s-h"
			return Snapshot{Machines: []Machine{m}, Jobs: []Job{card, other}}
		}(),
		bad: func(Snapshot) Plan {
			return Plan{Stops: []Stop{{Job: "card", Attempt: 1, Machine: "h", Cause: "memory", Pool: "card/0", Fence: Fence{Machine: "h", Session: "s-h", Job: "card", Attempt: 1}}}}
		},
		good: func(s Snapshot) Plan { return Place(s, at) },
		want: check{"production", "MY-59"},
	}, {
		name: "production waits behind batch on the only core and nothing releases",
		snap: func() Snapshot {
			m := Machine{ID: "b", Session: "s-b", OS: "linux", Arch: "amd64", Cores: 1, RAM: Pool{Free: 60, Capacity: 64}}
			batch := cpuHolder("batch", "q", 1, t0)
			prod := Job{ID: "prod", Class: "production", Project: "p", QueuedAt: t0, Needs: Needs{Cores: 1}, History: []Run{{Platform: amdCPU, RAM: 1}}}
			return Snapshot{Machines: []Machine{m}, Jobs: []Job{batch, prod}}
		}(),
		bad:  func(Snapshot) Plan { return Plan{} },
		good: func(s Snapshot) Plan { return Place(s, at) },
		want: check{"production", "MY-56"},
	}, {
		// #2829: "can't run anywhere" named one machine's reason while
		// another machine could run the job.
		name: "can't run anywhere while a machine fits",
		snap: Snapshot{Machines: []Machine{cards("h", "xpu", 8, 1)}, Jobs: []Job{{ID: "j", Project: "p", History: []Run{{Platform: amdCPU, RAM: 1}}}}},
		bad: func(Snapshot) Plan {
			return Plan{Waiting: map[string]Reason{"j": {Kind: CannotRun, Code: "backend", Machine: "mac", Owner: OwnerYou, Clears: "a machine joins"}},
				Here: map[string]map[string]Reason{"j": {"h": {}}}}
		},
		good: func(s Snapshot) Plan { return Place(s, at) },
		want: check{"waits", "#2847"},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			bad := tc.bad(tc.snap)
			bad.Revision = tc.snap.Revision
			if !breaks(tc.snap, bad, at, tc.want.property, tc.want.ruling) {
				t.Errorf("the mutant passed %s (%s): %v", tc.want.property, tc.want.ruling, violations(tc.snap, bad, at))
			}
			good := tc.good(tc.snap)
			if v := violations(tc.snap, good, at); len(v) > 0 {
				t.Errorf("the planner's own plan %+v: %v", good, v)
			}
		})
	}
}

// The differential's fast seeds keep the property sweeps' planner defects;
// these tests keep the ones no seed reproduces.

// host is a Linux machine whose RAM reading is free GiB.
func host(id string, cores int, free float64) Machine {
	return Machine{ID: id, Session: "s-" + id, OS: "linux", Arch: "amd64", Cores: cores, MemoryTotal: 64, RAM: Pool{Free: free, Capacity: 64}}
}

// cpuJob is a CPU job of the given rank, measured at ram GiB and took long
// (zero: no measured duration).
func cpuJob(id, project, class string, cores int, ram float64, took time.Duration) Job {
	return Job{ID: id, Project: project, Class: class, QueuedAt: t0, Needs: Needs{Cores: cores}, History: []Run{{Platform: amdCPU, RAM: ram, Took: took}}}
}

// on runs a job on a machine, started at start; stopping it for demand
// when demand isn't empty.
func on(j Job, m string, ram float64, start time.Time, demand string) Job {
	j.Attempts = []Attempt{{Number: 1, Machine: m, Session: "s-" + m, Platform: amdCPU, Cores: max(1, j.Needs.Cores), RAM: ram, Started: start, Live: true,
		Stopping: demand != "", StopCause: map[bool]string{true: "priority"}[demand != ""], StopFor: demand}}
	return j
}

func stopsFor(p Plan, demand string) []string {
	var out []string
	for _, s := range p.Stops {
		if s.For == demand {
			out = append(out, s.Job)
		}
	}
	return out
}

func planChecked(t *testing.T, s Snapshot) Plan {
	t.Helper()
	p := Place(s, at)
	if v := violations(s, p, at); len(v) > 0 {
		t.Errorf("properties: %v", v)
	}
	return p
}

// Work stopping now releases by its stop's deadline, and at the unknown
// moment the head waits for: the forecast counts it, and the rank check
// does too.
func TestStoppingWorkReleasesForTheHead(t *testing.T) {
	head := cpuJob("head", "w4", "", 5, 1, 0)
	head.QueuedAt, head.WaitingSince = t0, t0
	stopping := on(cpuJob("l", "low", "", 4, 1, 0), "h", 1, t0.Add(time.Second), "")
	stopping.Attempts[0].Stopping, stopping.Attempts[0].StopCause = true, "memory"
	s := Snapshot{Machines: []Machine{host("h", 6, 60)}, Policy: weights, Jobs: []Job{stopping, head, cpuJob("back", "low", "", 2, 1, 0)}}
	if got := planChecked(t, s); acts(got, "back") {
		t.Fatalf("lower work took room a stopping attempt frees for the head: %+v", got.Starts)
	}
	bad := []Start{{Job: "back", Machine: "h", Platform: amdCPU, Cores: 2, RAM: 1}}
	if v := CheckRank(s, bad, nil, at); len(v) != 1 {
		t.Fatalf("the rank check missed the stopping attempt's release: %v", v)
	}
}

// A lower-ranked device setup holds the worker's accelerator lane until it
// is prepared, so it can't start where a head's card start comes first.
func TestDeviceSetupKeepsTheAcceleratorLane(t *testing.T) {
	m := xpuHost("h", 0, 0)
	m.Cores, m.Builder = 4, true
	y := on(cpuJob("y", "q", "", 3, 1, time.Minute), "h", 1, at.Now().Add(-30*time.Second), "")
	head := queued("head", "w4", 2, time.Minute, "")
	head.Needs.Cores = 2
	setup := queued("setup", "low", 2, time.Minute, "")
	setup.Environment, setup.SetupOnDevice, setup.QueuedAt = "env", true, t0.Add(time.Minute)
	s := Snapshot{Machines: []Machine{m}, Policy: weights, Jobs: []Job{y, head, setup}}
	if got := planChecked(t, s); len(got.Prepares) != 0 {
		t.Fatalf("a device setup took the lane a head starts on: %+v", got.Prepares)
	}
}

// Sol's second MY-71 review: the properties check that each stop is one its
// cause allows and each start lands where the job may run. Each hand-built
// plan breaks its property; the planner's own plan of a legal variant passes
// every property.
func TestPropertiesCatchIllegalStopsAndStarts(t *testing.T) {
	late := fixed(t0.Add(10 * time.Minute))
	stop := func(job, machine, cause, demand string) Stop {
		return Stop{Job: job, Attempt: 1, Machine: machine, Cause: cause, For: demand, Save: true, Grace: stopGrace,
			Fence: Fence{Machine: machine, Session: "s-" + machine, Job: job, Attempt: 1}}
	}
	oneCore := Machine{ID: "b", Session: "s-b", OS: "linux", Arch: "amd64", Cores: 1, MemoryTotal: 64, RAM: Pool{Free: 60, Capacity: 64}}
	rank := func(victim, demand string) Snapshot {
		d := Job{ID: "d", Project: demand, QueuedAt: t0, History: []Run{{Platform: amdCPU, RAM: 1, Took: time.Minute}}}
		return Snapshot{Machines: []Machine{oneCore}, Jobs: []Job{cpuHolder("v", victim, 1, t0), d}, Policy: weights}
	}
	type check struct{ property, ruling string }
	for _, tc := range []struct {
		name        string
		snap, legal Snapshot // legal: a variant whose own plan makes the stop or start legally
		clock       Clock
		bad         func(Snapshot) Plan
		want        check
	}{{
		name:  "a rank stop of higher-weight work",
		snap:  rank("w4", "low"),
		legal: rank("low", "w4"),
		clock: late,
		bad:   func(Snapshot) Plan { return Plan{Stops: []Stop{stop("v", "b", "rank", "d")}} },
		want:  check{"rank", "MY-70"},
	}, {
		name:  "a rank stop of equal-weight work",
		snap:  rank("w4", "w4"),
		legal: rank("low", "w4"),
		clock: late,
		bad:   func(Snapshot) Plan { return Plan{Stops: []Stop{stop("v", "b", "rank", "d")}} },
		want:  check{"rank", "MY-70"},
	}, {
		name: "a rank stop inside the victim's starvation guard",
		snap: func() Snapshot {
			s := rank("low", "w4")
			s.Jobs[0].Guard = 30 * time.Minute
			return s
		}(),
		legal: rank("low", "w4"),
		clock: late,
		bad:   func(Snapshot) Plan { return Plan{Stops: []Stop{stop("v", "b", "rank", "d")}} },
		want:  check{"rank", "MY-70"},
	}, {
		name: "three releases for a one-core need",
		snap: func() Snapshot {
			m := oneCore
			m.Cores = 3
			prod := Job{ID: "prod", Project: "p", Class: "production", QueuedAt: t0, History: []Run{{Platform: amdCPU, RAM: 1, Took: time.Minute}}}
			return Snapshot{Machines: []Machine{m}, Jobs: []Job{cpuHolder("x", "q", 1, t0), cpuHolder("y", "q", 1, t0), cpuHolder("z", "q", 1, t0), prod}}
		}(),
		clock: at,
		bad: func(Snapshot) Plan {
			return Plan{Stops: []Stop{stop("x", "b", "priority", "prod"), stop("y", "b", "priority", "prod"), stop("z", "b", "priority", "prod")}}
		},
		want: check{"production", "MY-50"},
	}, {
		name: "a release of CPU work for production that needs only a card",
		snap: func() Snapshot {
			m := cards("h", "cuda", 16, 1)
			m.Cores = 4
			card := holding("card", "q", "", "cuda", 16, 0, t0)
			card.Resumable = true
			cpu := cpuHolder("cpu", "q", 1, t0)
			cpu.Attempts[0].Machine, cpu.Attempts[0].Session = "h", "s-h"
			return Snapshot{Machines: []Machine{m}, Jobs: []Job{card, cpu, learnedCard("prod", "p", "production", "cuda", 8, time.Minute, t0)}}
		}(),
		clock: at,
		bad: func(s Snapshot) Plan {
			p := Place(s, at)
			p.Stops = append(p.Stops, stop("cpu", "h", "priority", "prod"))
			return p
		},
		want: check{"production", "MY-50"},
	}, {
		name: "a memory stop with 40 GiB free",
		snap: func() Snapshot {
			m := oneCore
			m.Cores, m.RAM = 8, Pool{Free: 40, Capacity: 64, SampledAt: at.Now(), Usage: map[AttemptKey]Usage{{"x", 1}: use(1)}}
			return Snapshot{Machines: []Machine{m}, Jobs: []Job{cpuHolder("x", "q", 1, t0)}}
		}(),
		legal: func() Snapshot {
			m := oneCore
			m.Cores, m.RAM = 8, Pool{Free: -1, Capacity: 64, SampledAt: at.Now(), Usage: map[AttemptKey]Usage{{"x", 1}: use(1)}}
			return Snapshot{Machines: []Machine{m}, Jobs: []Job{cpuHolder("x", "q", 1, t0)}}
		}(),
		clock: at,
		bad: func(Snapshot) Plan {
			s := stop("x", "b", "memory", "")
			s.Pool = "ram"
			return Plan{Stops: []Stop{s}}
		},
		want: check{"memory", "MY-60"},
	}, {
		name: "a start off a reasoned host pin",
		snap: func() Snapshot {
			a, b := oneCore, oneCore
			a.ID, a.Session, a.Cores, b.Cores = "a", "s-a", 8, 8
			j := Job{ID: "j", Project: "p", QueuedAt: t0, Needs: Needs{Pin: Pin{Machine: "b"}, Reasons: map[string]string{"host": "license"}},
				History: []Run{{Platform: amdCPU, RAM: 1, Took: time.Minute}}}
			return Snapshot{Machines: []Machine{a, b}, Jobs: []Job{j}}
		}(),
		clock: at,
		bad: func(Snapshot) Plan {
			return Plan{Starts: []Start{{Job: "j", Machine: "a", Platform: amdCPU, Cores: 1, RAM: 1, Fence: Fence{Machine: "a", Session: "s-a", Job: "j"}}}}
		},
		want: check{"placement", "job needs"},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			bad := tc.bad(tc.snap)
			if !breaks(tc.snap, bad, tc.clock, tc.want.property, tc.want.ruling) {
				t.Errorf("the hand-built plan passed %s (%s): %v", tc.want.property, tc.want.ruling, violations(tc.snap, bad, tc.clock))
			}
			legal := tc.legal
			if legal.Machines == nil {
				legal = tc.snap
			}
			good := Place(legal, tc.clock)
			if len(good.Stops)+len(good.Starts) == 0 {
				t.Errorf("the legal variant's plan acts on nothing: %+v", good)
			}
			if v := violations(legal, good, tc.clock); len(v) > 0 {
				t.Errorf("the planner's own plan %+v: %v", good, v)
			}
		})
	}
}

// Seed 257 (the long phase): a release's trial room re-applies the starts
// made earlier in the same pass with their card custody and tier. A first
// CUDA run started this pass holds its card whole, so production that needs
// that card can't count it, and releasing lower-tier CPU work beside it
// frees nothing it can use. On a worker that declares memory the first run
// is charged its declared card size, none here, so only custody keeps it.
func TestReleaseKeepsThisPassCardCustody(t *testing.T) {
	m := cards("h", "cuda", 8, 1)
	m.RAM.Declared, m.Cards[0].Declared = true, true
	low := on(cpuJob("low", "q", "", 1, 1, 0), "h", 1, t0, "")
	first := Job{ID: "first", Project: "p", Class: "production", QueuedAt: t0, Needs: Needs{Backends: []string{"cuda"}, Cores: 4}}
	second := learnedCard("second", "p", "production", "cuda", 4, time.Minute, t0.Add(time.Second))
	second.Needs.Cores = 4
	s := Snapshot{Machines: []Machine{m}, Jobs: []Job{low, first, second}}
	got := planChecked(t, s)
	if !acts(got, "first") || len(got.Stops) != 0 {
		t.Fatalf("a release counted a card a start of this pass holds whole: %+v", got)
	}
}

func TestReleasePreservesTheHeadsCardTurn(t *testing.T) {
	for _, tc := range []struct {
		name    string
		left    time.Duration
		project string
		stop    bool
	}{
		{"equal head has an earlier turn", 4 * time.Second, "low", true},
		{"equal head needs the card at the stop deadline", stopGrace, "low", false},
		{"higher head keeps its card", 4 * time.Second, "w4", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := xpuHost("h", 1)
			m.Cores = 8
			live := runningOn(&m, "live", "0", 1, tc.left)
			live.Project, live.Class, live.Attempts[0].Cores = "w4", "production", 4
			low := on(cpuJob("low", "q", "", 3, 1, 0), "h", 1, t0, "")
			head := learnedCard("head", tc.project, "production", "xpu", 1, 0, t0)
			head.Needs.Cores, head.Needs.Exclusive = 4, "device"
			next := learnedCard("next", "low", "production", "xpu", 1, 4*time.Second, t0.Add(time.Second))
			next.Needs.Cores = 4
			s := Snapshot{Machines: []Machine{m}, Jobs: []Job{live, low, head, next}, Policy: weights}
			got := Place(s, at)
			want := []string(nil)
			if tc.stop {
				want = []string{"low"}
			}
			if !slices.Equal(stopsFor(got, "next"), want) {
				t.Fatalf("stops for next = %v, want %v\n%s", got.Stops, want, Describe(s, got, at))
			}
			if tc.stop {
				// Confirmation returns the CPU cores before the card frees.
				low.Attempts[0].Live = false
				low.Attempts[0].Ended, low.Attempts[0].StopFor = "priority", next.ID
				low.Paused = true
				s.Jobs = []Job{live, low, head, next}
				if got := Place(s, fixed(at.Now().Add(time.Second))); acts(got, "next") {
					t.Fatalf("the claimant took the head's card: %+v", got)
				}
				s.Jobs = []Job{low, head, next}
				if got := Place(s, fixed(at.Now().Add(tc.left))); !acts(got, "head") || acts(got, "next") {
					t.Fatalf("the head did not get its card turn: %+v", got)
				}
			}
		})
	}
}

func TestUnboundedBackfillKeepsItsCores(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  time.Duration
	}{
		{"measured release", 6 * time.Second},
		{"unknown release", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := t0.Add(3 * time.Second)
			m := Machine{ID: "h", Session: "s-h", OS: "linux", Arch: "amd64", Cores: 4, RAM: Pool{Free: 60, Capacity: 64}}
			holder := on(cpuJob("holder", "w4", "", 3, 1, tc.end), m.ID, 1, t0, "")
			head := cpuJob("head", "w4", "", 4, 1, time.Minute)
			head.QueuedAt = t0.Add(time.Second)
			backfill := cpuJob("backfill", "low", "", 1, 1, 2*time.Second)
			backfill.QueuedAt, backfill.Unbounded = t0.Add(2*time.Second), true
			s := Snapshot{Machines: []Machine{m}, Jobs: []Job{holder, head, backfill}, Policy: weights}
			bad := Plan{Starts: []Start{{Job: backfill.ID, Machine: m.ID, Platform: amdCPU, Cores: 1, RAM: 1}}}
			if got := Place(s, fixed(now)); len(got.Starts) != 0 {
				t.Fatalf("unbounded backfill took the head's cores: %+v", got.Starts)
			}
			without := s
			without.Jobs = without.Jobs[1:]
			release := fixed(now.Add(3 * time.Second))
			if !acts(Place(without, release), head.ID) || acts(Place(installed(without, bad, now), release), head.ID) {
				t.Fatal("the head should start after the holder releases only if backfill stayed queued")
			}
			if got := CheckRank(s, bad.Starts, nil, fixed(now)); len(got) != 1 {
				t.Fatalf("MY-70 rank violations = %d, want 1: %v", len(got), got)
			}
			// With the same history, finite work would release before the head.
			s.Jobs[2].Unbounded = false
			if got := CheckRank(s, bad.Starts, nil, fixed(now)); len(got) != 0 {
				t.Fatalf("finite measured backfill delays the head: %v", got)
			}
		})
	}
}

// The #2674 milestone-2 review probes, each asserting what the queue on main
// does, or what the orchestrator decided where the two differ on purpose.

const (
	unifiedCUDA = "linux/arm64/cuda/unified"
	armCPU      = "linux/arm64/cpu/host"
	xpuCard     = "linux/amd64/xpu/discrete"
)

var at = fixed(t0.Add(50 * time.Second))

func use(fp float64) Usage { return Usage{Footprint: fp, HighWater: fp, Sampled: true} }

// live is a running resumable CUDA attempt on machine "u" in its current
// session, with expected size e, started at start.
func live(id, class string, e float64, start time.Time, devices ...string) Job {
	return Job{ID: id, Class: class, Project: "p", Resumable: true, Needs: Needs{Backends: []string{"cuda"}},
		Attempts: []Attempt{{Number: 1, Machine: "u", Session: "s-u", Platform: unifiedCUDA, Devices: devices, Cores: 1, RAM: e, Card: e, Started: start, Live: true}}}
}

// waiter is a queued CUDA job measured at need on the unified host.
func waiter(id, class string, need float64) Job {
	return Job{ID: id, Class: class, Project: "p", QueuedAt: t0.Add(time.Second), Needs: Needs{Backends: []string{"cuda"}},
		History: []Run{{Platform: unifiedCUDA, RAM: need, Took: time.Minute}}}
}

// unified is a unified-memory CUDA host with a 115 GiB allowance.
func unified(free float64, usage map[AttemptKey]Usage) Machine {
	if usage == nil {
		usage = map[AttemptKey]Usage{}
	}
	return Machine{ID: "u", Session: "s-u", OS: "linux", Arch: "arm64", Cores: 16, Slots: 8,
		RAM: Pool{Free: free, Allowance: 115, Capacity: 115, Usage: usage}, Cards: []Card{{ID: "0", Backend: "cuda", Unified: true}}}
}

func place(machines []Machine, jobs ...Job) Plan {
	return Place(Snapshot{Machines: machines, Jobs: jobs}, at)
}

func TestReviewRelease(t *testing.T) {
	t.Run("a released holder's resident footprint is credited", func(t *testing.T) {
		// 35 GiB free, a lower-tier holder resident at 65, a 70 GiB
		// production waiter: stopping the holder frees 100.
		got := place([]Machine{unified(35, map[AttemptKey]Usage{{"loan", 1}: use(65)})}, live("loan", "experiment", 65, t0, "0"), waiter("prod", "production", 70))
		if len(got.Stops) != 1 || got.Stops[0].Job != "loan" || got.Stops[0].Cause != "priority" || got.Waiting["prod"].Code != "release" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("one attempt gets one stop when memory and priority both want it", func(t *testing.T) {
		m := unified(-1, map[AttemptKey]Usage{{"loan", 1}: use(1)})
		m.Slots, m.Builder = 1, true
		prod := waiter("prod", "production", 1)
		prod.Environment = "recipe"
		got := place([]Machine{m}, live("loan", "experiment", 10, t0), prod)
		if len(got.Stops) != 1 || got.Stops[0].Cause != "memory" || len(got.Prepares) != 1 {
			t.Fatalf("%+v", got)
		}
		// A production start that needs the victim's room counts the memory
		// stop as its release instead of stopping it again.
		m.Slots, m.Builder = 1, false
		m.RAM.Usage[AttemptKey{"loan", 1}] = use(10)
		got = place([]Machine{m}, live("loan", "experiment", 10, t0), waiter("prod", "production", 1))
		if len(got.Stops) != 1 || got.Stops[0].Cause != "memory" || got.Waiting["prod"].Code != "release" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("overdue stop keeps custody and loses release credit", func(t *testing.T) {
		m := unified(35, map[AttemptKey]Usage{{"loan", 1}: use(65)})
		loan := live("loan", "experiment", 65, t0, "0")
		loan.Attempts[0].Stopping = true
		loan.Attempts[0].StopDeadline = at.Now().Add(time.Second)
		prod := waiter("prod", "production", 70)
		got := place([]Machine{m}, loan, prod)
		if len(got.Starts) != 0 || len(got.Stops) != 0 || got.Waiting[prod.ID].Code != "release" {
			t.Fatalf("pending release should get forecast credit only: %+v", got)
		}
		loan.Attempts[0].StopOverdue = true
		loan.Attempts[0].StopDeadline = at.Now()
		got = place([]Machine{m}, loan, prod)
		if len(got.Starts) != 0 || len(got.Stops) != 0 || got.Waiting[prod.ID].Code == "release" {
			t.Fatalf("expired release credit changed live custody: %+v", got)
		}
	})
}

func TestReviewMemoryStops(t *testing.T) {
	t.Run("unified CUDA keeps the forecast stop when owners take the spare room", func(t *testing.T) {
		m := unified(6, map[AttemptKey]Usage{{"loan", 1}: use(80)})
		m.RAM.Forecast = f64(-1)
		loan := live("loan", "experiment", 80, t0, "0")
		loan.History = []Run{{Platform: unifiedCUDA, RAM: 80}}
		if got := place([]Machine{m}, loan); len(got.Stops) != 1 || got.Stops[0].Trigger != "attempt_forecast" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("unified CUDA stops the newest attempt first", func(t *testing.T) {
		m := unified(-1, map[AttemptKey]Usage{{"old", 1}: use(25), {"new", 1}: use(10)})
		got := place([]Machine{m}, live("old", "experiment", 5, t0), live("new", "experiment", 5, t0.Add(time.Second)))
		if len(got.Stops) != 1 || got.Stops[0].Job != "new" {
			t.Fatalf("%+v", got)
		}
		m.RAM.Usage = map[AttemptKey]Usage{{"old", 1}: use(19), {"new", 1}: use(10)}
		got = place([]Machine{m}, live("old", "experiment", 20, t0), live("new", "experiment", 20, t0.Add(time.Second)))
		if len(got.Stops) != 1 || got.Stops[0].Job != "new" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("within expected size, overage is zero and resumability and age decide", func(t *testing.T) {
		// Off unified CUDA: two within-E attempts, the older one closer to
		// its size. A negative overage must not pick it.
		m := Machine{ID: "c", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: -1, Capacity: 64, Usage: map[AttemptKey]Usage{{"old", 1}: use(19), {"new", 1}: use(10)}}}
		mk := func(id string, start time.Time) Job {
			return Job{ID: id, Project: "p", Resumable: true, History: []Run{{Platform: "linux/amd64/cpu/host", RAM: 20}},
				Attempts: []Attempt{{Number: 1, Machine: "c", Platform: "linux/amd64/cpu/host", Cores: 1, RAM: 20, Started: start, Live: true}}}
		}
		got := place([]Machine{m}, mk("old", t0), mk("new", t0.Add(time.Second)))
		if len(got.Stops) != 1 || got.Stops[0].Job != "new" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("ties don't depend on snapshot order", func(t *testing.T) {
		m := unified(-1, map[AttemptKey]Usage{{"a", 1}: use(10), {"b", 1}: use(10)})
		j := []Job{live("a", "experiment", 5, t0), live("b", "experiment", 5, t0)}
		first := place([]Machine{m}, j...)
		slices.Reverse(j)
		second := place([]Machine{m}, j...)
		if len(first.Stops) != 1 || len(second.Stops) != 1 || first.Stops[0].Job != second.Stops[0].Job {
			t.Fatalf("before %+v after %+v", first, second)
		}
	})
	t.Run("one stop per machine when RAM and its card are both short", func(t *testing.T) {
		m := xpuMachine(-1, nil, false, use(18))
		m.RAM.Free = -1
		m.RAM.Usage[AttemptKey{"a", 1}] = use(18)
		got := place([]Machine{m}, running("a", 10, 10, t0, xpuCard, "0"))
		if len(got.Stops) != 1 || got.Stops[0].Pool != "ram" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("one stop per machine when two pools are short for different attempts", func(t *testing.T) {
		m := xpuMachine(-1, nil, false, use(18))
		m.RAM.Free = -1
		m.RAM.Usage[AttemptKey{"b", 1}] = use(30)
		b := running("b", 20, 1, t0, xpuCard)
		b.History = []Run{{Platform: xpuCard, RAM: 20}}
		if got := place([]Machine{m}, running("a", 1, 10, t0, xpuCard, "0"), b); len(got.Stops) != 1 {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("XPU forecast needs overage beyond keep", func(t *testing.T) {
		// E=10, use=13, keep=6, forecast -2: 3 GiB over is inside keep.
		if got := place([]Machine{xpuMachine(7, f64(-2), false, use(13))}, running("a", 1, 10, t0, xpuCard, "0")); len(got.Stops) != 0 {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("XPU owners-only RAM forecast stops nothing", func(t *testing.T) {
		m := xpuMachine(30, nil, false, use(1))
		m.RAM = Pool{Free: 3, Capacity: 64, Forecast: f64(-1), OwnersGrowth: 5, Usage: map[AttemptKey]Usage{{"a", 1}: use(40)}}
		a := running("a", 10, 1, t0, xpuCard, "0")
		a.History = []Run{{Platform: xpuCard, RAM: 10, Card: 1}}
		if got := place([]Machine{m}, a); len(got.Stops) != 0 {
			t.Fatalf("%+v", got)
		}
		m.RAM.OwnersGrowth = 0
		if got := place([]Machine{m}, a); len(got.Stops) != 1 {
			t.Fatalf("attempt growth: %+v", got)
		}
	})
	t.Run("the OS pressure warning stops one attempt", func(t *testing.T) {
		m := unified(20, map[AttemptKey]Usage{{"a", 1}: use(10)})
		m.RAM.Pressure = true
		if got := place([]Machine{m}, live("a", "experiment", 30, t0)); len(got.Stops) != 1 || got.Stops[0].Trigger != "host_pressure" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("lone production is left to the kernel; two let the newer stop", func(t *testing.T) {
		m := unified(-1, map[AttemptKey]Usage{{"a", 1}: use(10)})
		if got := place([]Machine{m}, live("a", "production", 5, t0)); len(got.Stops) != 0 {
			t.Fatalf("%+v", got)
		}
		m.RAM.Usage[AttemptKey{"b", 1}] = use(10)
		if got := place([]Machine{m}, live("a", "production", 5, t0), live("b", "production", 5, t0.Add(time.Second))); len(got.Stops) != 1 || got.Stops[0].Job != "b" {
			t.Fatalf("%+v", got)
		}
	})
}

// A forecast crossing keep stops a victim as the queue does: the attempt's
// own load inside its expected size is no exception, and the only eligible
// victim is never suppressed (#2674 review).
func TestForecastStopsAsTheQueueDoes(t *testing.T) {
	cpu := func(free float64, usage map[AttemptKey]Usage) Machine {
		return Machine{ID: "c", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: free, Capacity: 115, Forecast: f64(-1), Usage: usage}}
	}
	job := func(id, class string, e float64) Job {
		return Job{ID: id, Class: class, Project: "p", Resumable: true, History: []Run{{Platform: amdCPU, RAM: e}},
			Attempts: []Attempt{{Number: 1, Machine: "c", Platform: amdCPU, Cores: 1, RAM: e, Started: t0, Live: true}}}
	}
	if got := place([]Machine{cpu(31, map[AttemptKey]Usage{{"a", 1}: use(65)})}, job("a", "experiment", 70)); len(got.Stops) != 1 {
		t.Fatalf("own load inside E: %+v", got)
	}
	// 6 GiB free, a 7 GiB predicted loss, and only 5 GiB of growth inside
	// expectation: the batch attempt is the only victim and stops.
	m := cpu(6, map[AttemptKey]Usage{{"batch", 1}: use(5), {"prod", 1}: use(53)})
	if got := place([]Machine{m}, job("batch", "experiment", 10), job("prod", "production", 45)); len(got.Stops) != 1 || got.Stops[0].Job != "batch" {
		t.Fatalf("the only eligible stop was suppressed: %+v", got)
	}
}

func TestReviewBackfill(t *testing.T) {
	t.Run("a late holder over the head's surplus leaves backfill the projected room", func(t *testing.T) {
		// late (48 GiB, admitted after the head waited) exceeds the head's
		// 45 GiB surplus, so it must release before the head anyway: the
		// budget is the room once it and the earlier holder release, 40 GiB
		// (poolBackfillFits; the "oversized timed backfill" scenario).
		m := unified(22, map[AttemptKey]Usage{{"original", 1}: use(40), {"late", 1}: use(48)})
		original := live("original", "experiment", 40, t0)
		original.History = []Run{{Platform: unifiedCUDA, RAM: 40, Took: time.Minute}}
		late := live("late", "experiment", 48, t0.Add(10*time.Second))
		late.History = []Run{{Platform: unifiedCUDA, RAM: 48, Took: 110 * time.Second}}
		back := Job{ID: "back", Class: "experiment", Project: "p", QueuedAt: t0.Add(20 * time.Second), History: []Run{{Platform: armCPU, RAM: 10, Took: 20 * time.Second}}}
		if got := place([]Machine{m}, original, waiter("head", "experiment", 70), late, back); len(got.Starts) != 1 || got.Starts[0].Job != "back" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a backfill that leaves the head its room at its start runs", func(t *testing.T) {
		// MY-71: the queue's ledger refused this (52 free less late's 28
		// still to grow is 24, and its budget left the 60 GiB head 14). The
		// head's start is late's measured end; then 72 GiB is free, so a
		// 10 GiB backfill still running leaves it 62: room for both (MY-70).
		m := unified(52, map[AttemptKey]Usage{{"late", 1}: use(20)})
		late := live("late", "experiment", 48, t0.Add(10*time.Second))
		late.History = []Run{{Platform: unifiedCUDA, RAM: 48, Took: time.Hour}}
		back := Job{ID: "back", Class: "experiment", Project: "p", QueuedAt: t0.Add(20 * time.Second), History: []Run{{Platform: armCPU, RAM: 10, Took: time.Hour}}}
		got := place([]Machine{m}, waiter("head", "experiment", 60), late, back)
		if len(got.Starts) != 1 || got.Starts[0].Job != "back" {
			t.Fatalf("%+v", got)
		}
		// 20 GiB would leave it 52: that waits.
		back.History[0].RAM = 20
		if got := place([]Machine{m}, waiter("head", "experiment", 60), late, back); len(got.Starts) != 0 || got.Waiting["back"].Code != "ranked_ahead" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a waiter pinned to card 0 isn't helped by card 1", func(t *testing.T) {
		m := xpuMachine(4, nil, false, use(4))
		m.Cards[0].Capacity = 8
		m.Cards = append(m.Cards, Card{ID: "1", Backend: "xpu", Pool: Pool{Capacity: 8, Free: 8}})
		holder := running("a", 1, 4, t0, xpuCard, "0")
		holder.History = []Run{{Platform: xpuCard, RAM: 1, Card: 4, Took: time.Minute}}
		head := Job{ID: "head", Project: "p", QueuedAt: t0.Add(time.Second), History: []Run{{Platform: xpuCard, RAM: 1, Card: 6}},
			Needs: Needs{Backends: []string{"xpu"}, Pin: Pin{Device: "0"}}}
		back := Job{ID: "back", Project: "p", QueuedAt: t0.Add(2 * time.Second), History: []Run{{Platform: xpuCard, RAM: 1, Card: 3, Took: 2 * time.Minute}},
			Needs: Needs{Backends: []string{"xpu"}, Pin: Pin{Device: "0"}}}
		if got := place([]Machine{m}, holder, head, back); len(got.Starts) != 0 {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a head with no known start keeps its room on unified memory", func(t *testing.T) {
		m := unified(40, map[AttemptKey]Usage{{"holder", 1}: use(24)})
		holder := live("holder", "experiment", 24, t0)
		back := waiter("back", "experiment", 24)
		back.History[0].Took, back.QueuedAt = time.Second, t0.Add(2*time.Second)
		if got := place([]Machine{m}, holder, waiter("head", "experiment", 48), back); len(got.Starts) != 0 {
			t.Fatalf("%+v", got)
		}
	})
}

func TestReviewCards(t *testing.T) {
	m := xpuMachine(8, nil, false, use(0))
	m.Cards[0].Capacity = 8
	m.Cards = append(m.Cards, Card{ID: "1", Backend: "xpu", Off: true, Pool: Pool{Free: 8, Capacity: 8}})
	j := Job{ID: "hint", Needs: Needs{Backends: []string{"xpu"}, CardHint: 12}}
	if got := place([]Machine{m}, j); len(got.Starts) != 1 || !slices.Equal(got.Starts[0].Devices, []string{"0"}) {
		t.Fatalf("%+v", got)
	}
	// A hint above every card is still a hint (differential seed 7: the
	// queue offers a 20 GiB-hinted job one 8 GiB card); a hard floor isn't.
	j.Needs.CardHint = 24
	if got := place([]Machine{m}, j); len(got.Starts) != 1 {
		t.Fatalf("%+v", got)
	}
	j.Needs.MinCard = 24
	if got := place([]Machine{m}, j); len(got.Starts) != 0 || got.Waiting[j.ID].Code != "card_capacity" {
		t.Fatalf("%+v", got)
	}
}

func TestReviewSizing(t *testing.T) {
	// Finding 3 (round 3): only an offer at the 64 KiB floor holds a measured
	// Mac alone (darwinFloorRAM); a hard floor sizes it beside others.
	t.Run("a measured Mac holder at the 64 KiB floor keeps solitary custody", func(t *testing.T) {
		m := Machine{ID: "u", OS: "darwin", Arch: "arm64", Cores: 8, RAM: Pool{Free: 15, Capacity: 18, Measured: true, Usage: map[AttemptKey]Usage{{"cold", 1}: use(5)}},
			Cards: []Card{{ID: "0", Backend: "metal", Unified: true}}}
		for _, tc := range []struct {
			charge float64
			alone  bool
		}{{minimumRAM, true}, {1, false}} {
			cold := live("cold", "experiment", tc.charge, t0, "0")
			cold.Needs.Backends = []string{"metal"}
			cold.Attempts[0].Platform, cold.Attempts[0].Measured = "darwin/arm64/metal/unified", true
			join := Job{ID: "join", Project: "p", Needs: Needs{Backends: []string{"metal"}}, History: []Run{{Platform: "darwin/arm64/metal/unified", RAM: 2}}}
			got := place([]Machine{m}, cold, join)
			if alone := len(got.Starts) == 0 && got.Waiting["join"].Code == "solitary"; alone != tc.alone {
				t.Fatalf("holder charged %g: %+v", tc.charge, got)
			}
		}
	})
	t.Run("a clean run clears an older memory raise", func(t *testing.T) {
		j := waiter("retry", "experiment", 20)
		j.Attempts = []Attempt{{Number: 1, Platform: unifiedCUDA, RAM: 20, HighWaterRAM: 30, Ended: "memory"},
			{Number: 2, Platform: unifiedCUDA, RAM: 60, HighWaterRAM: 20, Ended: "succeeded"}}
		if got := place([]Machine{unified(45, nil)}, j); len(got.Starts) != 1 || got.Starts[0].RAM != 30 {
			t.Fatalf("%+v", got)
		}
	})
	// #2467, #2829: a 63 GiB peak raised to 126 left a CUDA job "can't run
	// anywhere" on a 115 GiB pool, the hold naming a Mac without CUDA.
	// Capped at the pool's capacity it waited for free room a live pool
	// never shows, and charged all the room it found, its launch needed all
	// of it again (five admission requeues). The raise takes the pool alone,
	// charged its free room, and launches from what it reached.
	t.Run("a memory raise past the largest pool takes a pool alone", func(t *testing.T) {
		mac := Machine{ID: "a-mac", Session: "s-a", OS: "darwin", Arch: "arm64", Cores: 8, Slots: 4, RAM: Pool{Free: 20, Capacity: 24},
			Cards: []Card{{ID: "0", Backend: "metal", Unified: true}}}
		for _, tc := range []struct {
			peak  float64
			start bool
		}{{63, true}, {120, false}} {
			j := waiter("raised", "experiment", 20)
			j.History = append(j.History, Run{Platform: unifiedCUDA, RAMFloor: 2 * tc.peak})
			got := place([]Machine{mac, unified(110, nil)}, j)
			if tc.start && (len(got.Starts) != 1 || got.Starts[0].RAM != 110 || !got.Starts[0].Solitary ||
				got.Starts[0].RAMEvidence != "reach" || got.Starts[0].PriorPeak != tc.peak) ||
				!tc.start && (len(got.Starts) != 0 || got.Waiting["raised"].Code != "memory_capacity" || got.Waiting["raised"].Machine != "u") {
				t.Fatalf("peak %g: %+v", tc.peak, got)
			}
		}
	})
	t.Run("a retry on a worker that doesn't sample is charged its lost peak", func(t *testing.T) {
		m := Machine{ID: "c", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 25, Capacity: 64, Declared: true}}
		j := Job{ID: "r", Project: "p", Needs: Needs{HostRAM: 4}, Attempts: []Attempt{{Number: 1, Machine: "c", Platform: "linux/amd64/cpu/host", RAM: 4, HighWaterRAM: 26, Ended: "lost"}}}
		if got := place([]Machine{m}, j); len(got.Starts) != 0 || got.Waiting["r"].Need != 26 {
			t.Fatalf("25 free: %+v", got)
		}
		m.RAM.Free = 60
		if got := place([]Machine{m}, j); len(got.Starts) != 1 || got.Starts[0].RAM != 26 {
			t.Fatalf("60 free: %+v", got)
		}
	})
}

func TestReviewMoves(t *testing.T) {
	t.Run("a batch waiter never moves running production", func(t *testing.T) {
		m := unified(65, nil)
		m.Slots = 1
		mover := live("prod", "production", 5, t0)
		mover.Needs.Backends, mover.Saved, mover.Resume = nil, true, []string{"darwin/arm64/cpu"}
		mover.Attempts[0].Platform = armCPU
		mover.History = []Run{{Platform: armCPU, RAM: 5, Took: time.Minute}}
		peer := Machine{ID: "mac", OS: "darwin", Arch: "arm64", RAM: Pool{Free: 30, Capacity: 32}}
		if got := place([]Machine{m, peer}, mover, waiter("batch", "experiment", 30)); len(got.Stops) != 0 {
			t.Fatalf("%+v", got)
		}
		// Not even when one tier holds both.
		one := Policy{Tiers: []Tier{{Name: "all", Selectors: []string{"*/*"}}}}
		if got := Place(Snapshot{Machines: []Machine{m, peer}, Jobs: []Job{mover, waiter("batch", "experiment", 30)}, Policy: one}, at); len(got.Stops) != 0 {
			t.Fatalf("one tier: %+v", got)
		}
	})
}

// Sol's round-3 blocking findings on PR 2674, one test each. Each fails when
// its fix is reverted.

// cards is a host with discrete cards of the given backend, each sized gb
// and reporting its free memory as the host's own reading.
func cards(id, backend string, gb float64, n int) Machine {
	m := Machine{ID: id, Session: "s-" + id, OS: "linux", Arch: "amd64", Cores: 8, MemoryTotal: 64, RAM: Pool{Free: 60, Capacity: 64}, ReportBy: at.Now().Add(time.Minute)}
	for i := range n {
		free := gb
		m.Cards = append(m.Cards, Card{ID: string(rune('0' + i)), Backend: backend, Pool: Pool{Free: free, Reading: &free, Capacity: gb}})
	}
	return m
}

// holding is a running attempt on card 0 with a learned card size.
func holding(id, project, class, backend string, card float64, took time.Duration, started time.Time) Job {
	platform := "linux/amd64/" + backend + "/discrete"
	return Job{ID: id, Project: project, Class: class, Needs: Needs{Backends: []string{backend}},
		History:  []Run{{Platform: platform, RAM: 1, Card: card, Took: took}},
		Attempts: []Attempt{{Number: 1, Machine: "h", Session: "s-h", Platform: platform, Devices: []string{"0"}, Cores: 1, RAM: 1, Card: card, Started: started, Live: true}}}
}

func learnedCard(id, project, class, backend string, card float64, took time.Duration, queued time.Time) Job {
	return Job{ID: id, Project: project, Class: class, QueuedAt: queued, Needs: Needs{Backends: []string{backend}},
		History: []Run{{Platform: "linux/amd64/" + backend + "/discrete", RAM: 1, Card: card, Took: took}}}
}

// learnedGroup has run on two cards at card GiB each.
func learnedGroup(id, backend string, card float64) Job {
	j := learnedCard(id, "p", "experiment", backend, card, 0, t0)
	j.History[0].Cards = 2
	j.Needs.CardHint = 2 * card
	return j
}

// Finding 1: on CUDA and XPU nothing starts on a card beside a different
// tier's holder, in either direction (batchSlotFree, deviceTiersSettled).
func TestTierIsolationOnCards(t *testing.T) {
	for _, backend := range []string{"cuda", "xpu"} {
		m := cards("h", backend, 8, 1)
		m.Cards[0].Free, m.Cards[0].Reading = 7, ptr(7.0)
		// A production holder: an experiment doesn't join it.
		holder := holding("holder", "p", "production", backend, 1, 0, t0)
		got := place([]Machine{m}, holder, learnedCard("exp", "p", "experiment", backend, 1, 0, t0))
		if len(got.Starts) != 0 {
			t.Fatalf("%s: an experiment joined a production holder: %+v", backend, got.Starts)
		}
		// An experiment holder: production doesn't start before it releases.
		holder = holding("holder", "p", "experiment", backend, 1, 0, t0)
		got = place([]Machine{m}, holder, learnedCard("prod", "p", "production", backend, 1, 0, t0))
		if len(got.Starts) != 0 {
			t.Fatalf("%s: production joined an experiment holder: %+v", backend, got.Starts)
		}
		// The same tier shares.
		got = place([]Machine{m}, holder, learnedCard("peer", "p", "experiment", backend, 1, 0, t0))
		if len(got.Starts) != 1 {
			t.Fatalf("%s: the same tier didn't share: %+v", backend, got)
		}
	}
}

func ptr(v float64) *float64 { return &v }

// Finding 3: on a measured Mac only an offer at the 64 KiB floor holds the
// pool alone (darwinFloorRAM). A cold job with a hard 1 GiB floor is charged
// 1 GiB and a second such job starts beside it.
func TestMeasuredMacFloorCustody(t *testing.T) {
	const mac = "darwin/arm64/cpu/host"
	m := Machine{ID: "mac", Session: "s-mac", OS: "darwin", Arch: "arm64", Cores: 8, MemoryTotal: 24,
		RAM: Pool{Free: 12, Capacity: 19, Measured: true, Usage: map[AttemptKey]Usage{{"first", 1}: use(1)}}}
	cold := func(id string) Job {
		return Job{ID: id, Project: "p", QueuedAt: t0, Needs: Needs{Cores: 1, MinRAM: 1}}
	}
	got := place([]Machine{m}, cold("first"))
	if len(got.Starts) != 1 || got.Starts[0].RAM != 1 || !got.Starts[0].Measured {
		t.Fatalf("the first run should be charged its floor: %+v", got)
	}
	first := cold("first")
	first.Attempts = []Attempt{{Number: 1, Machine: "mac", Session: "s-mac", Platform: mac, Cores: 1, RAM: 1, Measured: true, Started: t0, Live: true}}
	if got := place([]Machine{m}, first, cold("second")); len(got.Starts) != 1 || got.Starts[0].Job != "second" {
		t.Fatalf("a floor-sized holder kept the Mac alone: %+v", got)
	}
}

// Finding 4: production's release honours the repeat-stop grace: work
// stopped twice by production isn't stopped again within one grace of its
// new start (batchPreemptible).
func TestReleaseHonoursRepeatStopGrace(t *testing.T) {
	m := Machine{ID: "b", Session: "s-b", OS: "linux", Arch: "amd64", Cores: 1, RAM: Pool{Free: 60, Capacity: 64}}
	holder := cpuHolder("low", "q", 1, t0)
	holder.PreemptionCount = 2
	holder.Attempts[0].Number = 3
	prod := Job{ID: "prod", Class: "production", Project: "p", QueuedAt: t0, Needs: Needs{Cores: 1}, History: []Run{{Platform: amdCPU, RAM: 1}}}
	plan := func(now time.Time) Plan {
		return Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{holder, prod}}, fixed(now))
	}
	if got := plan(t0.Add(time.Second)); len(got.Stops) != 0 {
		t.Fatalf("a stop inside the repeat-stop grace: %+v", got.Stops)
	}
	if got := plan(t0.Add(stopGrace + time.Second)); len(got.Stops) != 1 || got.Stops[0].Cause != "priority" {
		t.Fatalf("no stop after the grace: %+v", got)
	}
}

// Finding 5: a stop for an attempt the worker's previous process started is
// fenced to that attempt's own session, never the worker's current one.
func TestStopCarriesTheVictimSession(t *testing.T) {
	m := Machine{ID: "b", Session: "current", OS: "linux", Arch: "amd64", Cores: 1, RAM: Pool{Free: 60, Capacity: 64}}
	holder := cpuHolder("low", "q", 1, t0)
	holder.Attempts[0].Session = "old"
	prod := Job{ID: "prod", Class: "production", Project: "p", QueuedAt: t0, Needs: Needs{Cores: 1}, History: []Run{{Platform: amdCPU, RAM: 1}}}
	got := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{holder, prod}}, at)
	if len(got.Stops) != 1 || got.Stops[0].Fence.Session != "old" {
		t.Fatalf("the stop should name the victim's session: %+v", got.Stops)
	}
}

// Finding 6: a departed or silent worker's sample stops nothing
// (stopShortMemoryPool).
func TestMemoryStopsNeedALiveWorker(t *testing.T) {
	m := unified(-1, map[AttemptKey]Usage{{"loan", 1}: use(30)})
	m.RAM.SampledAt = t0.Add(40 * time.Second)
	holder := live("loan", "experiment", 10, t0, "0")
	if got := place([]Machine{m}, holder); len(got.Stops) != 1 || got.Stops[0].Cause != "memory" {
		t.Fatalf("control: a live worker's short pool stops its overshooter: %+v", got)
	}
	for _, off := range []func(*Machine){func(m *Machine) { m.Gone = true }, func(m *Machine) { m.Silent = true }} {
		gone := m
		off(&gone)
		if got := place([]Machine{gone}, holder); len(got.Stops) != 0 {
			t.Fatalf("an unavailable worker's sample stopped work: %+v", got.Stops)
		}
	}
}

// Finding 7: an incoming card group not offered from measurements joins no
// holder: every card it takes must be idle (deviceCoTenants).
func TestIncomingGroupNeedsIdleCards(t *testing.T) {
	m := cards("h", "xpu", 8, 2)
	m.Cards[0].Free, m.Cards[0].Reading = 7, ptr(7.0)
	holder := holding("holder", "p", "experiment", "xpu", 1, 0, t0)
	group := learnedGroup("group", "xpu", 6)
	// Its group size is learned at two cards; one card alone is a first run
	// there, which takes an idle card whole, never the held one.
	if got := place([]Machine{m}, holder, group); slices.ContainsFunc(got.Starts, func(s Start) bool { return slices.Contains(s.Devices, "0") }) {
		t.Fatalf("an unmeasured group joined a holder: %+v", got.Starts)
	}
	idle := cards("h", "xpu", 8, 2)
	if got := place([]Machine{idle}, group); len(got.Starts) != 1 || len(got.Starts[0].Devices) != 2 {
		t.Fatalf("control: the group starts on two idle cards: %+v", got)
	}
}

// Finding 8: each backend is its own view of the machine, so a card's
// platform is its own, and the card chosen doesn't depend on inventory
// order (machineTargets, compareVariants).
func TestDeviceViewsAreBackendQualified(t *testing.T) {
	job := Job{ID: "any", Project: "p", Needs: Needs{Backends: []string{"any"}}}
	m := cards("h", "cuda", 8, 2)
	reversed := m
	reversed.Cards = []Card{m.Cards[1], m.Cards[0]}
	for _, host := range []Machine{m, reversed} {
		if got := place([]Machine{host}, job); len(got.Starts) != 1 || !slices.Equal(got.Starts[0].Devices, []string{"0"}) {
			t.Fatalf("inventory order chose the card: %+v", got)
		}
	}
	// A busy CUDA card listed first and a free XPU card: the job runs on
	// the XPU card as XPU work.
	mixed := cards("h", "cuda", 16, 1)
	xpu := 8.0
	mixed.Cards = append(mixed.Cards, Card{ID: "1", Backend: "xpu", Pool: Pool{Free: xpu, Reading: &xpu, Capacity: 8}})
	busy := Job{ID: "busy", Project: "p", Needs: Needs{Backends: []string{"cuda"}, Exclusive: "device"},
		Attempts: []Attempt{{Number: 1, Machine: "h", Session: "s-h", Platform: cudaCard, Devices: []string{"0"}, Cores: 1, RAM: 1, Card: 16, Started: t0, Live: true}}}
	got := place([]Machine{mixed}, busy, job)
	if len(got.Starts) != 1 || !slices.Equal(got.Starts[0].Devices, []string{"1"}) || got.Starts[0].Platform != xpuCard {
		t.Fatalf("the XPU card should carry XPU work: %+v", got)
	}
}

// #2677 bypass 3: a lower-ranked job must not take the card a waiting
// higher-ranked job needs (MY-70). The cases are Sol's from the #2674 round-3
// review and both #2680 review rounds, whose failure modes the planner's
// heads avoid: a head that can start now reserves nothing, a head reserves
// only from when it can use the card, and heads take what they need in rank
// order, so two heads never count one release. Each plan also passes
// CheckRank.

// xpuHost has 8 GiB XPU cards; used is each card's resident attempt memory.
func xpuHost(id string, used ...float64) Machine {
	m := Machine{ID: id, Session: "s-" + id, OS: "linux", Arch: "amd64", Cores: 16, MemoryTotal: 64, RAM: Pool{Free: 60, Capacity: 64}}
	for i, u := range used {
		free := 8 - u
		m.Cards = append(m.Cards, Card{ID: string(rune('0' + i)), Backend: "xpu", Pool: Pool{Free: free, Reading: &free, Capacity: 8, Usage: map[AttemptKey]Usage{}}})
	}
	return m
}

// runningOn is a learned XPU job of gb per card on one card of m, started
// before the queued jobs (t0+40s) so that it ends after left (zero: no
// measured duration).
func runningOn(m *Machine, id, card string, gb float64, left time.Duration) Job {
	now := time.Time(at)
	took, started := time.Duration(0), now.Add(-20*time.Second)
	if left > 0 {
		took = left + 20*time.Second
	}
	for i := range m.Cards {
		if m.Cards[i].ID == card {
			m.Cards[i].Usage[AttemptKey{id, 1}] = use(gb)
		}
	}
	j := learnedCard(id, "low", "experiment", "xpu", gb, took, t0)
	j.Attempts = []Attempt{{Number: 1, Machine: m.ID, Session: m.Session, Platform: xpuCard, Devices: []string{card}, Cores: 1, RAM: 1, Card: gb, Started: started, Live: true}}
	return j
}

// queued is a learned XPU job of gb per card and the given duration.
func queued(id, project string, gb float64, took time.Duration, pin string) Job {
	j := learnedCard(id, project, "experiment", "xpu", gb, took, t0.Add(40*time.Second))
	j.Needs.Pin.Device = pin
	return j
}

var weights = Policy{Projects: map[string]Project{"w4": {Weight: 4}, "w3": {Weight: 3}, "low": {Weight: 1}}}

func plan(t *testing.T, machines []Machine, jobs ...Job) Plan {
	t.Helper()
	s := Snapshot{Machines: machines, Jobs: jobs, Policy: weights}
	p := Place(s, at)
	if v := CheckRank(s, p.Starts, p.Prepares, at); len(v) > 0 {
		t.Errorf("rank property: %v", v)
	}
	return p
}

func started(p Plan, job string) []string {
	for _, s := range p.Starts {
		if s.Job == job {
			return s.Devices
		}
	}
	return nil
}

func TestLowerRankLeavesAHeadsCard(t *testing.T) {
	t.Run("the head's card is kept; a flexible backfill takes the idle card", func(t *testing.T) {
		for _, left := range []time.Duration{time.Minute, 0} {
			m := xpuHost("h", 4, 0)
			holder := runningOn(&m, "holder", "0", 4, left)
			head := queued("head", "w4", 6, time.Minute, "0")
			back := queued("back", "low", 3, 2*time.Minute, "") // It outlasts the holder.
			if got := plan(t, []Machine{m}, holder, head, back); !slices.Equal(started(got, "back"), []string{"1"}) {
				t.Fatalf("holder end known %t: %+v", left > 0, got)
			}
			back.Needs.Pin.Device = "0"
			if got := plan(t, []Machine{m}, holder, head, back); len(got.Starts) != 0 {
				t.Fatalf("holder end known %t: a backfill joined the head's card: %+v", left > 0, got.Starts)
			}
		}
	})
	t.Run("two heads take two releases in rank order", func(t *testing.T) {
		// #2680 round 1, finding 3: weight 4 takes card 0 at 60 s and runs
		// past 120 s, so weight 3 needs card 1 at 120 s; a 180 s backfill
		// there would delay it. (A weight 4 run ending at 120 s frees card 0
		// for weight 3 then, and the backfill may run.)
		m := xpuHost("h", 4, 4)
		h0, h1 := runningOn(&m, "h0", "0", 4, time.Minute), runningOn(&m, "h1", "1", 4, 2*time.Minute)
		back := queued("back", "low", 3, 3*time.Minute, "1")
		jobs := []Job{h0, h1, queued("w4", "w4", 6, 2*time.Minute, ""), queued("w3", "w3", 6, time.Minute, ""), back}
		if got := plan(t, []Machine{m}, jobs...); len(got.Starts) != 0 {
			t.Fatalf("a backfill took weight 3's release: %+v", got.Starts)
		}
		// Ending before weight 3's turn, it runs.
		jobs[4].History[0].Took = 100 * time.Second
		if got := plan(t, []Machine{m}, jobs...); !slices.Equal(started(got, "back"), []string{"1"}) {
			t.Fatalf("a backfill that ends first waited: %+v", got)
		}
	})
	t.Run("heads that share one release reserve nothing else", func(t *testing.T) {
		// #2680 round 2, finding 1: both heads fit card 0 at 60 s (2 + 6 of
		// 8 GiB), so card 1 is concurrent room.
		m := xpuHost("h", 7, 4)
		h0, h1 := runningOn(&m, "h0", "0", 7, time.Minute), runningOn(&m, "h1", "1", 4, 2*time.Minute)
		got := plan(t, []Machine{m}, h0, h1, queued("w4", "w4", 2, time.Minute, "0"), queued("w3", "w3", 6, time.Minute, ""),
			queued("back", "low", 3, 3*time.Minute, "1"))
		if !slices.Equal(started(got, "back"), []string{"1"}) {
			t.Fatalf("a false reservation kept card 1 idle: %+v", got)
		}
	})
	t.Run("an idle peer counts once", func(t *testing.T) {
		// #2680 round 2, finding 2: weight 4 starts on the idle peer and
		// runs on, so weight 3 needs the busy host at 60 s; a 90 s backfill
		// there waits.
		busy, peer := xpuHost("busy", 4), xpuHost("peer", 0)
		holder := runningOn(&busy, "holder", "0", 4, time.Minute)
		got := plan(t, []Machine{busy, peer}, holder, queued("w4", "w4", 6, time.Hour, ""), queued("w3", "w3", 6, time.Minute, ""),
			pinned(queued("back", "low", 3, 90*time.Second, ""), "busy"))
		if started(got, "w4") == nil || started(got, "back") != nil {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a head that can start now reserves nothing", func(t *testing.T) {
		// #2680 round 1, finding 1.
		busy, peer := xpuHost("busy", 4), xpuHost("peer", 0)
		holder := runningOn(&busy, "holder", "0", 4, time.Minute)
		got := plan(t, []Machine{busy, peer}, holder, queued("w4", "w4", 6, time.Minute, ""), pinned(queued("back", "low", 3, 3*time.Minute, ""), "busy"))
		if started(got, "w4") == nil || started(got, "back") == nil {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a head reserves from when it can use the card", func(t *testing.T) {
		// #2680 round 1, finding 2: a device-exclusive head waits for both
		// holders (120 s); a 60 s backfill ends first.
		m := xpuHost("h", 5)
		a, b := runningOn(&m, "a", "0", 4, 30*time.Second), runningOn(&m, "b", "0", 1, 2*time.Minute)
		m.Cards[0].Usage[AttemptKey{"a", 1}], m.Cards[0].Usage[AttemptKey{"b", 1}] = use(4), use(1)
		head := queued("head", "w4", 6, time.Minute, "")
		head.Needs.Exclusive = "device"
		if got := plan(t, []Machine{m}, a, b, head, queued("back", "low", 3, time.Minute, "")); started(got, "back") == nil {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a holder past its measured end may release at any moment", func(t *testing.T) {
		// MY-71 difference: the queue let a 10 s backfill join; with no known
		// end left, the head's turn is the holder's release, which the
		// backfill would outlast if it came now (MY-70).
		m := xpuHost("h", 4)
		holder := runningOn(&m, "holder", "0", 4, 0)
		holder.History[0].Took = 15 * time.Second
		if got := plan(t, []Machine{m}, holder, queued("head", "w4", 6, time.Minute, ""), queued("back", "low", 3, 10*time.Second, "")); len(got.Starts) != 0 {
			t.Fatalf("%+v", got)
		}
	})
}

func pinned(j Job, machine string) Job {
	j.Needs.Pin.Machine = machine
	return j
}

func TestReviewGroupUsesItsLearnedHostRAM(t *testing.T) {
	m := Machine{ID: "node", OS: "linux", Arch: "amd64", Cores: 8,
		RAM: Pool{Free: 16, Capacity: 64, Declared: true},
		Cards: []Card{
			{ID: "0", Backend: "cuda", Pool: Pool{Free: 16, Capacity: 16}},
			{ID: "1", Backend: "cuda", Pool: Pool{Free: 16, Capacity: 16}},
		}}
	wide := Job{ID: "wide", Needs: Needs{Backends: []string{"cuda"}, HostRAM: 2, MinCard: 24, CardHint: 24},
		History: []Run{{Platform: "linux/amd64/cuda/discrete", Cards: 2, RAM: 24, Card: 12}}}
	p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{wide}}, fixed(t0))
	if len(p.Starts) != 0 {
		t.Errorf("16 GiB of host RAM offered a group learned at 24 GiB: %+v", p.Starts)
	}
	m.RAM.Free = 32
	p = Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{wide}}, fixed(t0))
	if len(p.Starts) != 1 || p.Starts[0].RAM != 24 {
		t.Errorf("32 GiB of room should admit exactly 24 GiB of host RAM: %+v", p.Starts)
	}
}

func TestReviewGroupUsesTwoEligibleCards(t *testing.T) {
	m := Machine{ID: "node", OS: "linux", Arch: "amd64", Cores: 8,
		RAM: Pool{Free: 64, Capacity: 64, Declared: true},
		Cards: []Card{
			{ID: "0", Backend: "cuda", Pool: Pool{Free: 16, Capacity: 16}},
			{ID: "1", Backend: "cuda", Pool: Pool{Free: 14, Capacity: 16}},
			{ID: "2", Backend: "cuda", Pool: Pool{Free: 14, Capacity: 16}},
		}}
	holder := Job{ID: "holder", Needs: Needs{Exclusive: "device", Backends: []string{"cuda"}},
		Attempts: []Attempt{{Machine: m.ID, Number: 1, Live: true, Started: t0,
			Platform: "linux/amd64/cuda/discrete", Cores: 1, RAM: 1, Card: 1, Devices: []string{"0"}}}}
	wide := Job{ID: "wide", Needs: Needs{Backends: []string{"cuda"}, HostRAM: 2, MinCard: 24, CardHint: 24}}
	p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{holder, wide}}, fixed(t0))
	if len(p.Starts) != 1 || !slices.Equal(p.Starts[0].Devices, []string{"1", "2"}) {
		t.Fatalf("cards 1 and 2 each have 14 GiB, need 12 per card: starts=%+v reasons=%+v", p.Starts, p.Waiting)
	}
}

func TestReviewWaitingHeadFencesFeasibleCardCount(t *testing.T) {
	m := cardMachine("cuda", Pool{Free: 16, Capacity: 16}, Pool{Free: 16, Capacity: 16})
	m.ID, m.Cores = "node", 4
	m.RAM = Pool{Free: 16, Capacity: 64, Declared: true}
	holder := Job{ID: "holder", Class: "production", History: []Run{{Platform: amdCPU, RAM: 8, Took: time.Minute}},
		Attempts: []Attempt{{Machine: m.ID, Number: 1, Live: true, Started: t0, Platform: amdCPU, Cores: 1, RAM: 8}}}
	head := Job{ID: "head", Class: "production", Needs: Needs{Backends: []string{"cuda"}, CardHint: 24, MinCard: 8},
		History: []Run{{Platform: cudaCard, Cards: 1, RAM: 40, Card: 8}, {Platform: cudaCard, Cards: 2, RAM: 12, Card: 12}}}
	backfill := Job{ID: "backfill", Needs: Needs{HostRAM: 6}}
	afterRelease := place([]Machine{m}, head)
	if len(afterRelease.Starts) != 1 || len(afterRelease.Starts[0].Devices) != 2 || afterRelease.Starts[0].RAM != 12 {
		t.Fatalf("fixture needs a two-card route after release: %+v", afterRelease)
	}
	p := place([]Machine{m}, holder, head, backfill)
	if len(p.Starts) != 0 || p.Waiting[head.ID].Need != 12 {
		t.Fatalf("waiting head must keep the feasible route's 12 GiB: %+v", p)
	}
}

func TestReviewGroupBackfillsAroundPinnedHead(t *testing.T) {
	m := cardMachine("cuda", Pool{Free: 16, Capacity: 16}, Pool{Free: 14, Capacity: 16}, Pool{Free: 14, Capacity: 16})
	m.ID, m.Cores = "node", 4
	m.RAM = Pool{Free: 64, Capacity: 64, Declared: true}
	holder := Job{ID: "holder", Class: "production", History: []Run{{Platform: amdCPU, RAM: 2, Took: time.Minute}},
		Attempts: []Attempt{{Machine: m.ID, Number: 1, Live: true, Started: t0, Platform: amdCPU, Cores: 2, RAM: 2}}}
	head := Job{ID: "head", Class: "production", Needs: Needs{Backends: []string{"cuda"}, Pin: Pin{Device: "0"}, Cores: 3, HostRAM: 2, MinCard: 12}}
	wide := Job{ID: "wide", Needs: Needs{Backends: []string{"cuda"}, HostRAM: 2, MinCard: 24, CardHint: 24},
		History: []Run{{Platform: cudaCard, Cards: 2, RAM: 2, Card: 12}}}
	p := place([]Machine{m}, holder, head, wide)
	if len(p.Starts) != 1 || p.Starts[0].Job != wide.ID || !slices.Equal(p.Starts[0].Devices, []string{"1", "2"}) {
		t.Fatalf("wide job fits beside the pinned head on cards 1 and 2: %+v", p)
	}
}

func TestReviewCPUStartsBesideStoppingAcceleratorBuild(t *testing.T) {
	m := cardMachine("cuda", Pool{Free: 16, Capacity: 16})
	m.ID, m.Cores = "node", 4
	m.RAM = Pool{Free: 64, Capacity: 64, Declared: true}
	m.Preparing = []Preparation{{Job: "build", Launch: "launch", Environment: "recipe", Device: "0", Cores: 1, Started: t0}}
	gpu := Job{ID: "gpu", Class: "production", QueuedAt: t0, Needs: Needs{Backends: []string{"cuda"}, HostRAM: 2, MinCard: 8}}
	cpu := Job{ID: "cpu", Class: "production", QueuedAt: t0.Add(time.Second), Needs: Needs{HostRAM: 2}}
	p := place([]Machine{m}, gpu, cpu)
	if len(p.Stops) != 1 || p.Stops[0].Preparation != "launch" || p.Stops[0].For != gpu.ID || len(p.Starts) != 1 || p.Starts[0].Job != cpu.ID {
		t.Fatalf("stop the build for the GPU job and use the independent CPU room: %+v", p)
	}
}
