package placement

// Rank reclaim (#2660), ported from the queue's five-host fixture: a
// unified CUDA host beside an XPU host with one card disabled and three
// Macs, so only the CUDA host can run the waiter.

import (
	"slices"
	"testing"
	"time"
)

func fiveHosts(cudaFree float64, usage map[AttemptKey]Usage) []Machine {
	cuda := Machine{ID: "cuda", Session: "s", OS: "linux", Arch: "arm64", Cores: 20,
		RAM: Pool{Free: cudaFree, Allowance: 116, Capacity: 116, Usage: usage}, Cards: []Card{{ID: "0", Backend: "cuda", Unified: true}}}
	xpu := Machine{ID: "xpu", OS: "linux", Arch: "amd64", Cores: 16, RAM: Pool{Free: 60, Capacity: 64},
		Cards: []Card{{ID: "0", Backend: "xpu", Pool: Pool{Free: 16, Capacity: 16}}, {ID: "1", Backend: "xpu", Off: true, Pool: Pool{Free: 16, Capacity: 16}}}}
	out := []Machine{cuda, xpu}
	for _, id := range []string{"mac-a", "mac-b", "mac-c"} {
		out = append(out, Machine{ID: id, OS: "darwin", Arch: "arm64", Cores: 8, RAM: Pool{Free: 28, Capacity: 32},
			Cards: []Card{{ID: "0", Backend: "metal", Unified: true}}})
	}
	return out
}

func cudaJob(id, project string, gb float64, measured bool) Job {
	j := Job{ID: id, Project: project, Class: "experiment", Resumable: true, QueuedAt: t0, WaitingSince: t0,
		Needs: Needs{Backends: []string{"cuda"}, MinRAM: gb}}
	if measured {
		j.History = []Run{{Platform: unifiedCUDA, RAM: gb, Took: time.Hour}}
	}
	return j
}

func onCUDA(j Job, offered time.Time) Job {
	j.Attempts = []Attempt{{Number: 1, Machine: "cuda", Session: "s", Platform: unifiedCUDA, Devices: []string{"0"}, Cores: 1, RAM: 26,
		Offered: offered, Started: offered, Live: true}}
	return j
}

func TestRankReclaimFiveHosts(t *testing.T) {
	ready := t0.Add(reclaimWait)
	for _, tc := range []struct {
		mode  string
		moves int
	}{{"measured", 1}, {"cold", 2}, {"oversized", 0}, {"equal", 0}, {"paused", 0}, {"mixed-tier", 0}, {"two-waiters", 1}, {"unstarted", 1}, {"early", 0}} {
		t.Run(tc.mode, func(t *testing.T) {
			policy := Policy{Projects: map[string]Project{"high": {Weight: 4}, "low": {Weight: 1}}}
			if tc.mode == "equal" {
				policy.Projects["high"] = Project{Weight: 1}
			}
			first := onCUDA(cudaJob("low-1", "low", 26, true), t0.Add(-time.Hour))
			second := onCUDA(cudaJob("low-2", "low", 26, true), t0.Add(-time.Hour))
			if tc.mode == "mixed-tier" {
				policy.Tiers = []Tier{{Name: "shared", Selectors: []string{"high/*", "low/*"}}, {Name: "bottom", Selectors: []string{"*/*"}}}
				first = Job{ID: "bottom", Project: "bottom", History: []Run{{Platform: armCPU, RAM: 26, Took: time.Hour}},
					Attempts: []Attempt{{Number: 1, Machine: "cuda", Session: "s", Platform: armCPU, Cores: 1, RAM: 26, Offered: t0.Add(-time.Hour), Started: t0.Add(-time.Hour), Live: true}}}
			}
			usage := map[AttemptKey]Usage{{first.ID, 1}: use(26), {"low-2", 1}: use(26)}
			jobs := []Job{first, second}
			free := 116 - 52.0
			gb := 70.0
			switch tc.mode {
			case "oversized":
				gb = 120
			case "unstarted":
				// Only one holder, offered and not yet started.
				jobs, usage, free, gb = jobs[:1], map[AttemptKey]Usage{}, 116, 100
			case "mixed-tier":
				gb = 100
			}
			high := cudaJob("high-1", "high", gb, tc.mode != "cold")
			high.Paused = tc.mode == "paused"
			jobs = append(jobs, high)
			if tc.mode == "two-waiters" {
				h2 := high
				h2.ID = "high-2"
				jobs = append(jobs, h2)
			}
			now := ready
			if tc.mode == "early" {
				now = ready.Add(-time.Second)
			}
			s := Snapshot{Machines: fiveHosts(free, usage), Jobs: jobs, Policy: policy}
			got := Place(s, fixed(now))
			if len(got.Starts) != 0 || len(got.Stops) != tc.moves {
				t.Fatalf("stops %+v starts %+v waiting %+v", got.Stops, got.Starts, got.Waiting)
			}
			if tc.moves == 0 {
				return
			}
			for _, st := range got.Stops {
				if st.Cause != "rank" || st.Machine != "cuda" || !st.Save || st.For != "high-1" || st.Guard < reclaimMinGuard || st.Guard > reclaimMaxGuard {
					t.Fatalf("stop %+v", st)
				}
			}
			// Until the exact release, nothing starts and the stop set doesn't grow.
			for i := range s.Jobs {
				for _, st := range got.Stops {
					if s.Jobs[i].ID == st.Job {
						a := &s.Jobs[i].Attempts[0]
						a.Stopping, a.StopCause, a.StopFor = true, "rank", st.For
					}
				}
			}
			again := Place(s, fixed(now.Add(time.Second)))
			if len(again.Starts) != 0 || len(again.Stops) != 0 {
				t.Fatalf("before release: stops %+v starts %+v", again.Stops, again.Starts)
			}
			// After the release the higher-ranked waiter takes the room.
			var kept []Job
			freed := free
			for _, j := range s.Jobs {
				if a := j.live(); a != nil && a.Stopping {
					freed += usage[AttemptKey{j.ID, 1}].Footprint
					j.Attempts[0].Live, j.Attempts[0].Ended = false, "rank"
					j.Guard, j.WaitingSince = guardOf(got, j.ID), now
				}
				kept = append(kept, j)
			}
			s.Machines, s.Jobs = fiveHosts(freed, usage), kept
			after := Place(s, fixed(now.Add(2*time.Second)))
			if len(after.Starts) == 0 || after.Starts[0].Job != "high-1" || after.Starts[0].Machine != "cuda" {
				t.Fatalf("after release: %+v", after)
			}
		})
	}
}

// guardOf is the guard a rank stop in plan gave the job.
func guardOf(plan Plan, job string) time.Duration {
	for _, s := range plan.Stops {
		if s.Job == job {
			return s.Guard
		}
	}
	return 0
}

func TestRankReclaimGuardAndVictims(t *testing.T) {
	policy := Policy{Projects: map[string]Project{"high": {Weight: 4}, "low": {Weight: 1}}}
	plan := func(victim Job, now time.Time) Plan {
		usage := map[AttemptKey]Usage{{victim.ID, 1}: use(26)}
		return Place(Snapshot{Machines: fiveHosts(116-26-30, usage), Jobs: []Job{victim, cudaJob("high", "high", 70, true)}, Policy: policy}, fixed(now))
	}
	offered := t0.Add(time.Minute)
	low := onCUDA(cudaJob("low", "low", 26, true), offered)
	t.Run("the guard counts from the offer", func(t *testing.T) {
		low.Guard = reclaimMinGuard
		if got := plan(low, offered.Add(reclaimMinGuard-time.Second)); len(got.Stops) != 0 {
			t.Fatalf("inside guard: %+v", got.Stops)
		}
		if got := plan(low, offered.Add(reclaimMinGuard)); len(got.Stops) != 1 {
			t.Fatalf("guard passed: %+v", got.Stops)
		}
	})
	t.Run("the guard is capped at two hours", func(t *testing.T) {
		low.Guard = 25 * time.Hour
		if got := plan(low, offered.Add(reclaimMaxGuard-time.Second)); len(got.Stops) != 0 {
			t.Fatalf("inside cap: %+v", got.Stops)
		}
		if got := plan(low, offered.Add(reclaimMaxGuard)); len(got.Stops) != 1 {
			t.Fatalf("cap passed: %+v", got.Stops)
		}
	})
	t.Run("a long run earns at most the cap", func(t *testing.T) {
		low.Guard = 0
		low.Attempts[0].Started = t0.Add(-30 * time.Hour)
		if got := plan(low, t0.Add(time.Hour)); len(got.Stops) != 1 || got.Stops[0].Guard != reclaimMaxGuard {
			t.Fatalf("%+v", got.Stops)
		}
	})
	t.Run("the wait covers the victim's move cost", func(t *testing.T) {
		low.Attempts[0].Started = offered
		low.MoveCost = 10 * time.Minute
		if got := plan(low, t0.Add(10*time.Minute-time.Second)); len(got.Stops) != 0 {
			t.Fatalf("%+v", got.Stops)
		}
		if got := plan(low, t0.Add(10*time.Minute)); len(got.Stops) != 1 {
			t.Fatalf("%+v", got.Stops)
		}
	})
	t.Run("production and unresumable work are never victims", func(t *testing.T) {
		for _, v := range []Job{low} {
			v.MoveCost = 0
			v.Class = "production"
			if got := plan(v, t0.Add(time.Hour)); len(got.Stops) != 0 {
				t.Fatalf("production: %+v", got.Stops)
			}
			v.Class, v.Resumable = "experiment", false
			if got := plan(v, t0.Add(time.Hour)); len(got.Stops) != 0 {
				t.Fatalf("unresumable: %+v", got.Stops)
			}
		}
	})
	t.Run("XPU work is never a victim", func(t *testing.T) {
		// The CUDA control reclaims, so only the backend keeps the XPU
		// victim (an XPU stop has no safe kill deadline).
		for _, backend := range []string{"cuda", "xpu"} {
			platform := "linux/amd64/" + backend + "/discrete"
			m := Machine{ID: "x", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 60, Capacity: 64},
				Cards: []Card{{ID: "0", Backend: backend, Pool: Pool{Free: 0, Capacity: 16, Usage: map[AttemptKey]Usage{{"low", 1}: use(16)}}}}}
			v := running("low", 1, 16, t0, platform, "0")
			v.Project, v.Needs.Backends = "low", []string{backend}
			v.History = []Run{{Platform: platform, RAM: 1, Card: 16, Took: time.Hour}}
			d := Job{ID: "high", Project: "high", QueuedAt: t0, Needs: Needs{Backends: []string{backend}},
				History: []Run{{Platform: platform, RAM: 1, Card: 16, Took: time.Minute}}}
			got := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{v, d}, Policy: policy}, fixed(t0.Add(time.Hour)))
			if want := map[string]int{"cuda": 1, "xpu": 0}[backend]; len(got.Stops) != want {
				t.Fatalf("%s: %+v", backend, got.Stops)
			}
		}
	})
}

// #2677: a group that reclaimed both cards holds no claim over a
// higher-ranked job once the cards are free; rank orders that start. The
// card the group needs once the higher-ranked job ends stays the group's,
// not the lower-ranked work it reclaimed (MY-70, as #2680's RankBypass case).
func TestReclaimedGroupDoesNotOutrankHigherRank(t *testing.T) {
	const cuda = "linux/amd64/cuda/discrete"
	m := Machine{ID: "g", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 60, Capacity: 64},
		Cards: []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 8, Capacity: 8}}, {ID: "1", Backend: "cuda", Pool: Pool{Free: 8, Capacity: 8}}}}
	policy := Policy{Projects: map[string]Project{"holder": {Weight: 1}, "group": {Weight: 2}, "high": {Weight: 4}}}
	group := Job{ID: "group", Project: "group", QueuedAt: t0, Needs: Needs{Backends: []string{"cuda"}, CardHint: 16, MinCard: 16}, History: []Run{{Platform: cuda, RAM: 1, Took: time.Hour}}}
	high := Job{ID: "high", Project: "high", QueuedAt: t0.Add(time.Minute), Needs: Needs{Backends: []string{"cuda"}}, History: []Run{{Platform: cuda, RAM: 1, Took: time.Hour}}}
	var released []Job
	for _, id := range []string{"h0", "h1"} {
		released = append(released, Job{ID: id, Project: "holder", Resumable: true, QueuedAt: t0, Needs: Needs{Backends: []string{"cuda"}},
			History: []Run{{Platform: cuda, RAM: 1, Took: 2 * time.Hour}}, Attempts: []Attempt{{Number: 1, Machine: "g", Platform: cuda, RAM: 1, Ended: "rank", StopFor: "group"}}})
	}
	got := Place(Snapshot{Machines: []Machine{m}, Jobs: append(released, group, high), Policy: policy}, fixed(t0.Add(time.Hour)))
	if len(got.Starts) != 1 || got.Starts[0].Job != "high" || got.Waiting["group"].Kind != WaitingForRoom || got.Waiting["h0"].Code != "ranked_ahead" {
		t.Fatalf("%+v", got)
	}
}

// The queue's eligibility facts for rank reclaim (#2660): a recorded wait,
// finite work on both sides, repeated production stops, and the guard an
// attempt with no start acknowledgement earns.
func TestRankReclaimEligibility(t *testing.T) {
	policy := Policy{Projects: map[string]Project{"high": {Weight: 4}, "low": {Weight: 1}}}
	now := t0.Add(time.Hour)
	plan := func(victim, demand Job) Plan {
		usage := map[AttemptKey]Usage{{victim.ID, 1}: use(26)}
		return Place(Snapshot{Machines: fiveHosts(116-26-30, usage), Jobs: []Job{victim, demand}, Policy: policy}, fixed(now))
	}
	low := func() Job { return onCUDA(cudaJob("low", "low", 26, true), t0.Add(-time.Hour)) }
	high := func() Job { return cudaJob("high", "high", 70, true) }
	t.Run("an attempt never started earns the floor", func(t *testing.T) {
		v := low()
		v.Attempts[0].Started = time.Time{}
		if got := plan(v, high()); len(got.Stops) != 1 || got.Stops[0].Guard != reclaimMinGuard {
			t.Fatalf("%+v", got.Stops)
		}
	})
	t.Run("a wait with no recorded start reclaims nothing", func(t *testing.T) {
		d := high()
		d.QueuedAt, d.WaitingSince = time.Time{}, time.Time{}
		if got := plan(low(), d); len(got.Stops) != 0 {
			t.Fatalf("%+v", got.Stops)
		}
	})
	t.Run("work with no end of its own is neither demand nor victim", func(t *testing.T) {
		d := high()
		d.Unbounded = true
		if got := plan(low(), d); len(got.Stops) != 0 {
			t.Fatalf("unbounded demand: %+v", got.Stops)
		}
		v := low()
		v.Unbounded = true
		if got := plan(v, high()); len(got.Stops) != 0 {
			t.Fatalf("unbounded victim: %+v", got.Stops)
		}
	})
	t.Run("work stopped twice by production is protected right after its start", func(t *testing.T) {
		v := low()
		v.PreemptionCount = 2
		v.Attempts[0].Started = now.Add(-5 * time.Second)
		if got := plan(v, high()); len(got.Stops) != 0 {
			t.Fatalf("inside the stop grace: %+v", got.Stops)
		}
		v.Attempts[0].Started = now.Add(-stopGrace)
		if got := plan(v, high()); len(got.Stops) != 1 {
			t.Fatalf("after the stop grace: %+v", got.Stops)
		}
	})
}

// Seed 758: a demand whose rank reclaim is already releasing on one machine
// waits for it. Each check-in plans again, and a later pass that skipped
// the machine with no new victim stopped work on every other machine too.
func TestRankReclaimWaitsForItsStopsElsewhere(t *testing.T) {
	policy := Policy{Projects: map[string]Project{"high": {Weight: 4}, "low": {Weight: 1}}}
	now := fixed(t0.Add(time.Hour))
	m := func(id string) Machine {
		return Machine{ID: id, Session: "s-" + id, OS: "linux", Arch: "amd64", Cores: 1, RAM: Pool{Free: 60, Capacity: 64}}
	}
	holder := func(id, machine string) Job {
		j := cpuHolder(id, "low", 1, t0)
		j.Attempts[0].Machine, j.Attempts[0].Session = machine, "s-"+machine
		return j
	}
	high := cpuJob("high", "high", "", 1, 1, time.Minute)
	high.WaitingSince = t0
	s := Snapshot{Machines: []Machine{m("a"), m("b")}, Jobs: []Job{holder("low-a", "a"), holder("low-b", "b"), high}, Policy: policy}
	first := Place(s, now)
	if len(first.Stops) != 1 || first.Stops[0].Cause != "rank" {
		t.Fatalf("first pass: %+v", first.Stops)
	}
	if v := violations(s, first, now); len(v) > 0 {
		t.Errorf("first pass: %v", v)
	}
	i := slices.IndexFunc(s.Jobs, func(j Job) bool { return j.ID == first.Stops[0].Job })
	a := &s.Jobs[i].Attempts[0]
	a.Stopping, a.StopCause, a.StopFor = true, "rank", "high"
	again := Place(s, now)
	if len(again.Stops) != 0 {
		t.Fatalf("a second reclaim while the first releases: %+v", again.Stops)
	}
	if v := violations(s, again, now); len(v) > 0 {
		t.Errorf("second pass: %v", v)
	}
}
