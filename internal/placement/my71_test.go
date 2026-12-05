package placement

// Sol's first MY-71 review of PR 2674. Each test fails when its fix is
// reverted: the planner's for findings 1 and 3, the checker's for 1 and 4.

import (
	"slices"
	"strings"
	"testing"
	"time"
)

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

// The property sweeps found these planner defects; each test is the traced
// seed reduced to its cause.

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

// Seed 19: two claims counted one release. Two stopping attempts free room
// for two production jobs; the third needs another release.
func TestClaimsDontShareARelease(t *testing.T) {
	s := Snapshot{Machines: []Machine{host("h", 16, 60)}, Jobs: []Job{
		on(cpuJob("a", "q", "", 4, 1, 0), "h", 1, t0, "p1"), on(cpuJob("b", "q", "", 4, 1, 0), "h", 1, t0, "p1"),
		on(cpuJob("c", "q", "", 4, 1, 0), "h", 1, t0, ""), on(cpuJob("run", "p", "production", 4, 1, 0), "h", 1, t0, ""),
		cpuJob("p1", "p", "production", 4, 1, time.Minute), cpuJob("p2", "p", "production", 4, 1, time.Minute), cpuJob("p3", "p", "production", 4, 1, time.Minute)}}
	s.Jobs[5].QueuedAt, s.Jobs[6].QueuedAt = t0.Add(time.Second), t0.Add(2*time.Second)
	if got := planChecked(t, s); !slices.Equal(stopsFor(got, "p3"), []string{"c"}) {
		t.Fatalf("the third production job got no release: %+v", got.Stops)
	}
}

// Seed 776: production kept only by a higher production job's claim still
// gets lower-tier room released.
func TestClaimOnlyWaitStillReleases(t *testing.T) {
	s := Snapshot{Machines: []Machine{host("h", 16, 60)}, Policy: weights, Jobs: []Job{
		on(cpuJob("d", "q", "", 2, 1, 0), "h", 1, t0, "first"), on(cpuJob("a", "q", "", 4, 1, 0), "h", 1, t0, ""),
		on(cpuJob("b", "q", "", 4, 1, 0), "h", 1, t0, ""), on(cpuJob("e", "q", "", 4, 1, 0), "h", 1, t0, ""),
		cpuJob("first", "w4", "production", 4, 1, time.Minute), cpuJob("second", "low", "production", 2, 1, time.Minute)}}
	if got := planChecked(t, s); len(stopsFor(got, "second")) != 1 {
		t.Fatalf("production kept by a claim got no release: %+v", got)
	}
}

// Seed 1693: a first run's forecast need is what room charges it, the
// platform's median first run, not all the room it finds.
func TestColdForecastUsesTheMedianFirstRun(t *testing.T) {
	cold := func(id string) Job { j := cpuJob(id, "p", "production", 2, 0, 0); j.History = nil; return j }
	s := Snapshot{Machines: []Machine{host("h", 16, 60)}, FirstRuns: map[string][]float64{"linux/cpu/host": {2}}, Jobs: []Job{
		on(cpuJob("x", "q", "", 2, 1, 0), "h", 1, t0, "c"), on(cpuJob("y", "q", "", 4, 1, 0), "h", 1, t0, ""),
		on(cpuJob("z", "q", "", 4, 1, 0), "h", 1, t0, ""), on(cpuJob("w", "p", "production", 6, 1, 0), "h", 1, t0, ""), cold("c"), cold("d")}}
	s.Jobs[5].QueuedAt = t0.Add(time.Second)
	if got := planChecked(t, s); len(stopsFor(got, "d")) != 1 {
		t.Fatalf("a median-sized claim was forecast as taking all the room: %+v", got)
	}
}

// Seeds 714, 9778, 11629: in a release, claims made before start first,
// charged what is free once the work already stopping releases; the new
// stops' room is left for the job releasing them.
func TestReleaseCountsEarlierClaimsAtTheirStart(t *testing.T) {
	m := host("h", 16, 10)
	first := cpuJob("first", "p", "production", 1, 0, 0)
	first.History = nil
	s := Snapshot{Machines: []Machine{m}, Jobs: []Job{on(cpuJob("l1", "q", "", 1, 8, 0), "h", 8, t0, "first"),
		on(cpuJob("l2", "q", "", 1, 6, 0), "h", 6, t0, ""), first, cpuJob("second", "p", "production", 1, 2, time.Minute)}}
	s.Jobs[3].QueuedAt = t0.Add(time.Second)
	if got := planChecked(t, s); !slices.Equal(stopsFor(got, "second"), []string{"l2"}) {
		t.Fatalf("a first run's claim absorbed a later release: %+v", got)
	}
}

// Seed 11122: when the reported shortfall is one route's cards but another
// route needs memory, the release still takes what that route needs.
func TestReleaseCoversAnotherRoutesShortfall(t *testing.T) {
	m := host("h", 16, 21)
	m.Cards = []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 16, Reading: f64(16), Capacity: 16}}, {ID: "1", Backend: "xpu", Pool: Pool{Free: 8, Reading: f64(8), Capacity: 8}}}
	whole := Job{ID: "whole", Project: "p", Class: "production", Needs: Needs{Backends: []string{"any"}},
		Attempts: []Attempt{{Number: 1, Machine: "h", Session: "s-h", Platform: "linux/amd64/cuda/discrete", Devices: []string{"0"}, Cores: 1, RAM: 4, Card: 16, Started: t0, Live: true}}}
	want := learnedCard("want", "p", "production", "xpu", 2, time.Minute, t0.Add(time.Second))
	want.Needs.Backends, want.History[0].RAM = []string{"any"}, 10
	s := Snapshot{Machines: []Machine{m}, Jobs: []Job{whole, on(cpuJob("a", "q", "", 1, 8, 0), "h", 8, t0, ""), on(cpuJob("c", "q", "", 1, 8, 0), "h", 8, t0, ""), want}}
	if got := planChecked(t, s); len(stopsFor(got, "want")) != 2 {
		t.Fatalf("no release for memory another route was short of: %+v", got)
	}
}

// Seed 8755: a claim keeps the route its stops free, not the first view
// fit reported: lower work that leaves that route free may start.
func TestClaimKeepsTheFreedRoute(t *testing.T) {
	m := host("h", 8, 60)
	m.Cards = []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 16, Reading: f64(16), Capacity: 16}}, {ID: "1", Backend: "xpu", Pool: Pool{Free: 8, Reading: f64(8), Capacity: 8}}}
	q := Job{ID: "q", Project: "p", Class: "production", Needs: Needs{Backends: []string{"cuda"}},
		Attempts: []Attempt{{Number: 1, Machine: "h", Session: "s-h", Platform: "linux/amd64/cuda/discrete", Devices: []string{"0"}, Cores: 1, RAM: 1, Card: 16, Started: t0, Live: true}}}
	want := learnedCard("want", "p", "production", "xpu", 1, time.Minute, t0)
	want.Needs.Backends, want.Needs.Cores = []string{"any"}, 2
	back := cpuJob("back", "q", "", 1, 1, 0)
	back.QueuedAt = t0.Add(time.Second)
	s := Snapshot{Machines: []Machine{m}, Jobs: []Job{q, on(cpuJob("l", "q", "", 6, 1, 0), "h", 1, t0, ""), want, back}}
	got := planChecked(t, s)
	if len(stopsFor(got, "want")) != 1 || !acts(got, "back") {
		t.Fatalf("a claim on the wrong route kept the machine: %+v", got)
	}
}

// Seed 10932: before its stops' deadline a claim may already hold what they
// free, so lower work must leave a head its need beside the claim too.
func TestBackfillLeavesHeadsRoomBesideAClaim(t *testing.T) {
	now := at.Now()
	m := host("h", 8, 60)
	m.Cards = []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 24, Reading: f64(24), Capacity: 24}}}
	whole := Job{ID: "whole", Project: "w4", Needs: Needs{Backends: []string{"cuda"}}, Attempts: []Attempt{{Number: 1, Machine: "h", Session: "s-h",
		Platform: "linux/amd64/cuda/discrete", Devices: []string{"0"}, Cores: 1, RAM: 1, Card: 24, Started: t0, Live: true, Stopping: true, StopCause: "priority", StopFor: "prod"}}}
	prod := learnedCard("prod", "w4", "production", "cuda", 2, 8*time.Second, t0)
	prod.Needs.Cores = 4
	jobs := []Job{whole, prod}
	for i, left := range []time.Duration{time.Second, 2 * time.Second, 2 * time.Second} {
		jobs = append(jobs, on(cpuJob(string(rune('x'+i)), "low", "", 1, 1, 5*time.Second), "h", 1, now.Add(left-5*time.Second), ""))
	}
	head := cpuJob("head", "w4", "", 2, 1, 11*time.Second)
	back := cpuJob("back", "low", "", 1, 1, 5*time.Second)
	back.QueuedAt = t0.Add(time.Second)
	s := Snapshot{Machines: []Machine{m}, Policy: weights, Jobs: append(jobs, head, back)}
	if got := planChecked(t, s); acts(got, "back") {
		t.Fatalf("lower work took room a claim leaves the head:\n%s", Describe(s, got, at))
	}
}

// Seed 4101: a first run that needs a machine alone also needs its room at a
// known moment; an idle Mac inside its reserve doesn't make the head's start
// now, so its start on the busy host is still kept.
func TestSolitaryForecastNeedsRoom(t *testing.T) {
	now := at.Now()
	mac := Machine{ID: "mac", Session: "s-mac", OS: "darwin", Arch: "arm64", Cores: 16, MemoryTotal: 16, RAM: Pool{Free: -6, Capacity: 10, Measured: true}}
	s := Snapshot{Machines: []Machine{host("h", 8, 60), mac}, Policy: weights, Jobs: []Job{
		on(cpuJob("x", "p", "production", 4, 1, 20*time.Second), "h", 1, now.Add(-10*time.Second), ""),
		cpuJob("head", "w4", "", 6, 1, 11*time.Second), cpuJob("back", "low", "", 3, 1, 13*time.Second)}}
	s.Jobs[2].QueuedAt = t0.Add(time.Second)
	if got := planChecked(t, s); acts(got, "back") {
		t.Fatalf("lower work took the head's room on the host it will start on: %+v", got.Starts)
	}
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
