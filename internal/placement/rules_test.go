package placement

// The #2674 round-two findings, one test each: the planner makes the
// queue's decision on every case the review names.

import (
	"slices"
	"testing"
	"time"
)

const cudaCard = "linux/amd64/cuda/discrete"

func cardMachine(backend string, cards ...Pool) Machine {
	m := Machine{ID: "x", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 60, Capacity: 64}}
	for i, p := range cards {
		m.Cards = append(m.Cards, Card{ID: string(rune('0' + i)), Backend: backend, Pool: p})
	}
	return m
}

func cardJob(id string, platform string, ram, card float64, took time.Duration, queued time.Time) Job {
	backend := "cuda"
	if platform == xpuCard {
		backend = "xpu"
	}
	return Job{ID: id, Project: "p", QueuedAt: queued, Needs: Needs{Backends: []string{backend}},
		History: []Run{{Platform: platform, RAM: ram, Card: card, Took: took}}}
}

func TestUnifiedCUDAAdmitsFromTheHostReading(t *testing.T) {
	reading := func(m Machine, r float64) Machine {
		m.RAM.Reading = &r
		return m
	}
	// The sample's 23 GiB above keep is not what admits; the host's own
	// 27 GiB reading is (hostMemoryRoom). A cold retry is charged that room,
	// floored at its lost attempt's 26 GiB peak.
	retry := Job{ID: "retry", Project: "p", Needs: Needs{Backends: []string{"cuda"}},
		Attempts: []Attempt{{Number: 1, Machine: "u", Platform: unifiedCUDA, RAM: 5, HighWaterRAM: 26, Ended: "lost"}}}
	if got := place([]Machine{reading(unified(23, nil), 27)}, retry); len(got.Starts) != 1 || got.Starts[0].RAM != 27 || got.Starts[0].PriorPeak != 26 {
		t.Fatalf("27 GiB reading: %+v", got)
	}
	if got := place([]Machine{reading(unified(23, nil), 25)}, retry); len(got.Starts) != 0 {
		t.Fatalf("25 GiB reading: %+v", got)
	}
	// Beside a 70 GiB production holder resident at 45, a cold CPU job is
	// charged the 51 GiB reading less the holder's 25 GiB still to grow.
	holder := live("prot", "production", 70, t0, "0")
	holder.History = []Run{{Platform: unifiedCUDA, RAM: 70}}
	m := reading(unified(47, map[AttemptKey]Usage{{"prot", 1}: use(45)}), 51)
	if got := place([]Machine{m}, holder, Job{ID: "cold", Project: "p"}); len(got.Starts) != 1 || got.Starts[0].RAM != 26 {
		t.Fatalf("cold CPU charge: %+v", got)
	}
	// A qualified local pressure stop may probe alongside measured work at
	// the floor. Without that guard, even ample measured room is exclusive.
	probe := Job{ID: "probe", Project: "p", Class: "production", Needs: Needs{Backends: []string{"cuda"}}}
	if got := place([]Machine{m}, holder, probe); len(got.Starts) != 0 {
		t.Fatalf("unguarded cold accelerator shared RAM: %+v", got)
	}
	m.GuardedUnifiedProbe = true
	if got := place([]Machine{m}, holder, probe); len(got.Starts) != 1 || got.Starts[0].RAM != minimumRAM || got.Starts[0].Solitary {
		t.Fatalf("guarded probe did not start at the floor: %+v", got)
	}
}

func TestAllowanceArmOnlyWhenOneIsInForce(t *testing.T) {
	// A cold card job on a host without an allowance took all 64 GiB and is
	// resident at 1: 1 GiB is still room for the next cold job, on the other
	// card (the queue's ledger has no allowance arm there).
	m := cardMachine("xpu", Pool{Free: 8, Capacity: 8, Usage: map[AttemptKey]Usage{}}, Pool{Free: 8, Capacity: 8})
	reading := 64.0
	m.RAM = Pool{Free: 63, Reading: &reading, Capacity: 64, Usage: map[AttemptKey]Usage{{"first", 1}: use(1)}}
	first := Job{ID: "first", Project: "p", Needs: Needs{Backends: []string{"xpu"}},
		Attempts: []Attempt{{Number: 1, Machine: "x", Platform: xpuCard, Devices: []string{"0"}, Cores: 1, RAM: 64, Card: 8, Started: t0, Live: true}}}
	next := Job{ID: "next", Project: "p", QueuedAt: t0, Needs: Needs{Backends: []string{"xpu"}}}
	got := place([]Machine{m}, first, next)
	if len(got.Starts) != 1 || !slices.Equal(got.Starts[0].Devices, []string{"1"}) || got.Starts[0].RAM != 1 {
		t.Fatalf("%+v", got)
	}
	m.RAM.Allowance = 64
	if got := place([]Machine{m}, first, next); len(got.Starts) != 0 {
		t.Fatalf("within a 64 GiB allowance: %+v", got)
	}
}

// A multi-card group not offered from measurements never shares its cards
// (the queue's sharesDevice), whatever room each card reports.
func TestFrozenGroupHoldsItsCards(t *testing.T) {
	room := func() Pool {
		return Pool{Free: 21, Capacity: 32, Usage: map[AttemptKey]Usage{{"group", 1}: use(4)}}
	}
	m := cardMachine("xpu", room(), room())
	group := cardJob("group", xpuCard, 1, 20, 0, time.Time{})
	group.History[0].Cards = 2 // Learned at its own card count.
	group.Attempts = []Attempt{{Number: 1, Machine: "x", Platform: xpuCard, Devices: []string{"0", "1"}, Cores: 1, RAM: 1, Card: 20, Started: t0, Live: true}}
	joiner := cardJob("joiner", xpuCard, 1, 4, 0, t0)
	if got := place([]Machine{m}, group, joiner); len(got.Starts) != 0 {
		t.Fatalf("joined a frozen group's card: %+v", got)
	}
	group.Attempts[0].Measured = true
	if got := place([]Machine{m}, group, joiner); len(got.Starts) != 1 {
		t.Fatalf("a measured group shares: %+v", got)
	}
}

func TestHardFloorsBeatLearnedSizes(t *testing.T) {
	m := Machine{ID: "c", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 10, Capacity: 64}}
	ram := func(id string, q time.Time) Job {
		return Job{ID: id, Project: "p", QueuedAt: q, Needs: Needs{MinRAM: 8}, History: []Run{{Platform: amdCPU, RAM: 1}}}
	}
	if got := place([]Machine{m}, ram("a", t0), ram("b", t0.Add(time.Second))); len(got.Starts) != 1 || got.Starts[0].RAM != 8 {
		t.Fatalf("RAM floor: %+v", got)
	}
	c := cardMachine("xpu", Pool{Free: 8, Capacity: 8})
	card := func(id string, q time.Time) Job {
		j := cardJob(id, xpuCard, 1, 1, 0, q)
		j.Needs.MinCard = 6
		return j
	}
	if got := place([]Machine{c}, card("a", t0), card("b", t0.Add(time.Second))); len(got.Starts) != 1 || got.Starts[0].Card != 6 {
		t.Fatalf("card floor: %+v", got)
	}
}

func TestMeasuredCardRoutes(t *testing.T) {
	measured := func(stale bool) Machine {
		m := cardMachine("xpu", Pool{Free: 25, Keep: 7, Capacity: 32, Measured: true, Stale: stale})
		m.RAM.Measured = true
		return m
	}
	known := cardJob("known", xpuCard, 1, 1, 0, t0)
	if got := place([]Machine{measured(true)}, known); len(got.Starts) != 0 {
		t.Fatalf("a stale measured card admitted: %+v", got)
	}
	if got := place([]Machine{measured(false)}, known); len(got.Starts) != 1 || !got.Starts[0].Measured {
		t.Fatalf("fresh measured card: %+v", got)
	}
	// A first run there starts at its floors and holds the card alone.
	cold := func(id string, q time.Time) Job {
		return Job{ID: id, Project: "p", QueuedAt: q, Needs: Needs{Backends: []string{"xpu"}}}
	}
	got := place([]Machine{measured(false)}, cold("a", t0), cold("b", t0.Add(time.Second)))
	if len(got.Starts) != 1 || got.Starts[0].RAM != minimumRAM || got.Starts[0].Card != minimumRAM {
		t.Fatalf("cold on a measured route: %+v", got)
	}
	// Off the measured route a first run is charged the whole card.
	if got := place([]Machine{cardMachine("xpu", Pool{Free: 25, Capacity: 32})}, cold("a", t0)); len(got.Starts) != 1 || got.Starts[0].Card != 32 || got.Starts[0].Measured {
		t.Fatalf("cold off the measured route: %+v", got)
	}
}

func TestDeviceSetupReservesItsCardAndLane(t *testing.T) {
	m := cardMachine("cuda", Pool{Free: 8, Capacity: 8}, Pool{Free: 8, Capacity: 8})
	m.ID, m.Session, m.Builder = "b", "s-b", true
	setup := cardJob("setup", cudaCard, 1, 1, 0, t0)
	setup.Class, setup.Environment, setup.SetupOnDevice, setup.Needs.Pin = "production", "recipe", true, Pin{Device: "0"}
	pinned := func(id, device string) Job {
		j := cardJob(id, cudaCard, 1, 1, time.Minute, t0)
		j.Project, j.Needs.Pin = "q", Pin{Device: device}
		return j
	}
	cpu := Job{ID: "cpu", Project: "q", QueuedAt: t0, History: []Run{{Platform: amdCPU, RAM: 1}}}
	got := place([]Machine{m}, setup, pinned("on0", "0"), pinned("on1", "1"), cpu)
	if len(got.Prepares) != 1 || got.Prepares[0].Device != "0" || len(got.Starts) != 1 || got.Starts[0].Job != "cpu" {
		t.Fatalf("setup issued: %+v", got)
	}
	// While it runs, its card and the worker's accelerator lane stay held.
	m.Preparing = []Preparation{{Environment: "recipe", Job: "setup", Cores: 1, Device: "0"}}
	if got := place([]Machine{m}, setup, pinned("on0", "0"), pinned("on1", "1")); len(got.Starts) != 0 || len(got.Prepares) != 0 {
		t.Fatalf("setup in flight: %+v", got)
	}
}

func TestReleaseSelection(t *testing.T) {
	m := Machine{ID: "b", Session: "s-b", OS: "linux", Arch: "amd64", Cores: 4, RAM: Pool{Free: 60, Capacity: 64}}
	prod := func(id, project string, cores int) Job {
		return Job{ID: id, Class: "production", Project: project, QueuedAt: t0, Needs: Needs{Cores: cores}, History: []Run{{Platform: amdCPU, RAM: 1}}}
	}
	t.Run("a higher-ranked release is not reused", func(t *testing.T) {
		pol := Policy{Projects: map[string]Project{"heavy": {Weight: 4}, "light": {Weight: 1}}}
		s := Snapshot{Machines: []Machine{m}, Policy: pol,
			Jobs: []Job{cpuHolder("l1", "q", 2, t0), cpuHolder("l2", "q", 2, t0), prod("heavy", "heavy", 2), prod("light", "light", 4)}}
		got := Place(s, at)
		if len(got.Stops) != 1 || got.Stops[0].For != "heavy" || got.Waiting["light"].Code == "release" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("one victim that suffices beats two newer ones", func(t *testing.T) {
		got := place([]Machine{m}, cpuHolder("n1", "q", 1, t0.Add(time.Second)), cpuHolder("n2", "q", 1, t0.Add(2*time.Second)),
			cpuHolder("old", "q", 2, t0), prod("prod", "p", 2))
		if len(got.Stops) != 1 || got.Stops[0].Job != "old" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a two-card release leaves the pinned head its card", func(t *testing.T) {
		m := cardMachine("cuda", Pool{Free: 16, Capacity: 16}, Pool{Free: 14, Capacity: 16}, Pool{Free: 14, Capacity: 16})
		m.Cores = 4
		holder := func(id, class string, duration time.Duration) Job {
			j := cpuHolder(id, "q", 2, t0)
			j.Class, j.Attempts[0].Machine, j.History[0] = class, m.ID, Run{Platform: amdCPU, RAM: 2, Took: duration}
			j.Attempts[0].RAM = 2
			return j
		}
		head := cardJob("head", cudaCard, 2, 12, 0, t0)
		head.Class, head.Project, head.Needs.Cores, head.Needs.Pin.Device = "production", "heavy", 3, "0"
		wide := cardJob("wide", cudaCard, 2, 12, 0, t0)
		wide.Class, wide.Needs.MinCard, wide.History[0].Cards = "production", 24, 2
		s := Snapshot{Machines: []Machine{m}, Policy: Policy{Projects: map[string]Project{"heavy": {Weight: 4}}},
			Jobs: []Job{holder("prod", "production", time.Minute), holder("exp", "experiment", 2*time.Minute), head, wide}}
		got := Place(s, at)
		if len(got.Stops) != 1 || got.Stops[0].Job != "exp" || got.Stops[0].For != "wide" || got.Stops[0].Cause != "priority" {
			t.Fatalf("release: %+v", got)
		}
		s.Jobs = slices.Delete(s.Jobs, 1, 2)
		got = Place(s, at)
		if len(got.Starts) != 1 || got.Starts[0].Job != "wide" || !slices.Equal(got.Starts[0].Devices, []string{"1", "2"}) {
			t.Fatalf("after release: %+v", got)
		}
	})
}

func TestBackfillTurns(t *testing.T) {
	t.Run("a shared build keeps its waiting payload's RAM", func(t *testing.T) {
		m := Machine{ID: "b", OS: "linux", Arch: "amd64", Builder: true, Cores: 2, RAM: Pool{Free: 16, Capacity: 16}}
		head := Job{ID: "head", Project: "heavy", Class: "production", Environment: "recipe", History: []Run{{Platform: amdCPU, RAM: 12}}}
		back := Job{ID: "back", Project: "light", Class: "production", History: []Run{{Platform: amdCPU, RAM: 8}}}
		policy := Policy{Projects: map[string]Project{"heavy": {Weight: 4}}}
		for _, tc := range []struct {
			build      string
			wait       string
			prepares   int
			backRecipe string
		}{{"issued", "preparing", 1, ""}, {"shared", "preparing", 0, ""}, {"shared during cooldown", "host_cooldown", 0, ""},
			{"shared build inherits the head's rank", "preparing", 0, "unrelated"}} {
			t.Run(tc.build, func(t *testing.T) {
				s := Snapshot{Machines: []Machine{m}, Jobs: []Job{head, back}, Policy: policy}
				if tc.prepares == 0 {
					s.Machines[0].Preparing = []Preparation{{Job: "other", Environment: "recipe", Launch: "build", Cores: 1, Started: t0}}
				}
				if tc.backRecipe != "" {
					s.Machines[0].Preparing[0].Class = "experiment"
					s.Jobs[1].Environment = tc.backRecipe
					s.Jobs[1].History = []Run{{Platform: amdCPU, RAM: 4}}
					got := Place(s, at)
					if got.Waiting["head"].Code != "preparing" || got.Waiting["back"].Code != "build_turn" || len(got.Starts)+len(got.Stops)+len(got.Prepares) != 0 {
						t.Fatalf("waiting for shared build: %+v", got)
					}
					s.Jobs[0].Paused = true
					got = Place(s, at)
					if len(got.Stops) != 1 || got.Stops[0].Preparation != "build" || got.Stops[0].For != "back" {
						t.Errorf("build without the head: %+v", got)
					}
					s.Jobs[0].Paused = false
					s.Machines[0].Preparing, s.Machines[0].Environments = nil, []string{"recipe"}
					got = Place(s, fixed(at.Now().Add(2*time.Second)))
					if len(got.Starts) != 1 || got.Starts[0].Job != "head" || len(got.Stops) != 0 {
						t.Fatalf("shared build finished: %+v", got)
					}
					return
				}
				if tc.wait == "host_cooldown" {
					s.Jobs[0].Needs.AvoidUntil = map[string]time.Time{m.ID: at.Now().Add(time.Second)}
				}
				got := Place(s, at)
				if got.Waiting["head"].Code != tc.wait || got.Waiting["back"].Code != "ranked_ahead" || len(got.Prepares) != tc.prepares || len(got.Starts)+len(got.Stops) != 0 {
					t.Errorf("waiting for build: %+v", got)
				}
				if tc.wait == "host_cooldown" {
					s.Jobs[1].History = []Run{{Platform: amdCPU, RAM: 8, Took: time.Second}}
					got = Place(s, at)
					if len(got.Starts) != 1 || got.Starts[0].Job != "back" {
						t.Errorf("backfill fits before the cooldown ends: %+v", got)
					}
				}
				s.Jobs[1].History = []Run{{Platform: amdCPU, RAM: 4}}
				got = Place(s, at)
				if len(got.Starts) != 1 || got.Starts[0].Job != "back" {
					t.Fatalf("backfill fits in the remaining room: %+v", got)
				}
				s.Machines[0].Preparing, s.Machines[0].Environments = nil, []string{"recipe"}
				s.Jobs[1].Attempts = []Attempt{{Number: 1, Machine: m.ID, Platform: amdCPU, Cores: 1, RAM: 4, Live: true}}
				got = Place(s, fixed(at.Now().Add(2*time.Second)))
				if len(got.Starts) != 1 || got.Starts[0].Job != "head" || len(got.Stops) != 0 {
					t.Fatalf("build finished: %+v", got)
				}
			})
		}
	})
	t.Run("an exclusive card turn is kept", func(t *testing.T) {
		m := cardMachine("cuda", Pool{Free: 28, Capacity: 32, Usage: map[AttemptKey]Usage{{"holder", 1}: use(4)}})
		holder := cardJob("holder", cudaCard, 1, 4, time.Hour, t0)
		holder.Attempts = []Attempt{{Number: 1, Machine: "x", Platform: cudaCard, Devices: []string{"0"}, Cores: 1, RAM: 1, Card: 4, Started: t0, Live: true}}
		head := cardJob("head", cudaCard, 1, 4, time.Minute, t0.Add(time.Second))
		head.Needs.Exclusive = "device"
		for _, tc := range []struct {
			took  time.Duration
			start bool
		}{{2 * time.Hour, false}, {30 * time.Minute, true}} {
			sharer := cardJob("sharer", cudaCard, 1, 4, tc.took, t0.Add(2*time.Second))
			if got := place([]Machine{m}, holder, head, sharer); (len(got.Starts) == 1) != tc.start {
				t.Fatalf("%s sharer: %+v", tc.took, got)
			}
		}
	})
	t.Run("an unknown runtime is not zero", func(t *testing.T) {
		// A measured route has no backfill budget: only work that ends before
		// the head's start may start ahead of it.
		m := Machine{ID: "c", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 40, Capacity: 64, Measured: true, Usage: map[AttemptKey]Usage{{"holder", 1}: use(24)}}}
		holder := Job{ID: "holder", Project: "p", History: []Run{{Platform: amdCPU, RAM: 24, Took: time.Minute}},
			Attempts: []Attempt{{Number: 1, Machine: "c", Platform: amdCPU, Cores: 1, RAM: 24, Started: t0, Live: true}}}
		head := Job{ID: "head", Project: "p", QueuedAt: t0.Add(time.Second), History: []Run{{Platform: amdCPU, RAM: 48, Took: time.Minute}}}
		for _, tc := range []struct {
			took  time.Duration
			start bool
		}{{0, false}, {5 * time.Second, true}} {
			back := Job{ID: "back", Project: "p", QueuedAt: t0.Add(2 * time.Second), History: []Run{{Platform: amdCPU, RAM: 24, Took: tc.took}}}
			if got := place([]Machine{m}, holder, head, back); (len(got.Starts) == 1) != tc.start {
				t.Fatalf("runtime %s: %+v", tc.took, got)
			}
		}
	})
}

func TestMemoryStopCustody(t *testing.T) {
	t.Run("a production cohort is started and in the sample", func(t *testing.T) {
		// A lone production attempt is left to the kernel: a peer counts only
		// once it has started and the sample names it.
		unstarted := live("b", "production", 5, time.Time{})
		unstarted.Attempts[0].Offered = t0.Add(time.Second)
		m := unified(-1, map[AttemptKey]Usage{{"a", 1}: use(10), {"b", 1}: use(1)})
		if got := place([]Machine{m}, live("a", "production", 5, t0), unstarted); len(got.Stops) != 0 {
			t.Fatalf("an unstarted peer counted: %+v", got)
		}
		m = unified(-1, map[AttemptKey]Usage{{"a", 1}: use(10)})
		if got := place([]Machine{m}, live("a", "production", 5, t0), live("b", "production", 5, t0.Add(time.Second))); len(got.Stops) != 0 {
			t.Fatalf("a peer missing from the sample counted: %+v", got)
		}
	})
	t.Run("the victim doesn't depend on card order", func(t *testing.T) {
		short := func(job string) Pool {
			return Pool{Free: -1, Capacity: 8, Usage: map[AttemptKey]Usage{{job, 1}: use(8)}}
		}
		m := cardMachine("cuda", short("a"), short("b"))
		on := func(id, device string) Job {
			j := cardJob(id, cudaCard, 1, 8, 0, time.Time{})
			j.Resumable = true
			j.Attempts = []Attempt{{Number: 1, Machine: "x", Platform: cudaCard, Devices: []string{device}, Cores: 1, RAM: 1, Card: 8, Started: t0, Live: true}}
			return j
		}
		first := place([]Machine{m}, on("a", "0"), on("b", "1"))
		slices.Reverse(m.Cards)
		second := place([]Machine{m}, on("a", "0"), on("b", "1"))
		if len(first.Stops) != 1 || len(second.Stops) != 1 || first.Stops[0].Job != "a" || second.Stops[0].Job != "a" {
			t.Fatalf("before %+v after %+v", first.Stops, second.Stops)
		}
	})
	t.Run("one sample stops one attempt", func(t *testing.T) {
		m := unified(-1, map[AttemptKey]Usage{{"b", 1}: use(10)})
		m.RAM.SampledAt, m.LastMemoryStop = t0.Add(40*time.Second), t0.Add(45*time.Second)
		if got := place([]Machine{m}, live("b", "experiment", 5, t0)); len(got.Stops) != 0 {
			t.Fatalf("the same sample stopped again: %+v", got)
		}
		m.RAM.SampledAt = t0.Add(46 * time.Second)
		if got := place([]Machine{m}, live("b", "experiment", 5, t0)); len(got.Stops) != 1 {
			t.Fatalf("a newer sample: %+v", got)
		}
	})
	t.Run("an attempt from an old worker session is not in the sample", func(t *testing.T) {
		m := unified(-1, map[AttemptKey]Usage{{"a", 1}: use(10)})
		old := live("a", "experiment", 5, t0)
		old.Attempts[0].Session = "previous"
		if got := place([]Machine{m}, old); len(got.Stops) != 0 {
			t.Fatalf("%+v", got)
		}
	})
}

func TestFairShareChargesStartsPerFamily(t *testing.T) {
	m := cardMachine("cuda", Pool{Free: 8, Capacity: 8})
	m.Slots = 2
	cpu := []Run{{Platform: amdCPU, RAM: 1}}
	got := place([]Machine{m}, cardJob("a-acc", cudaCard, 1, 1, 0, t0),
		Job{ID: "a-cpu", Project: "p", QueuedAt: t0.Add(time.Second), History: cpu},
		Job{ID: "b-cpu", Project: "q", QueuedAt: t0.Add(2 * time.Second), History: cpu})
	if len(got.Starts) != 2 || got.Starts[0].Job != "a-acc" || got.Starts[1].Job != "a-cpu" {
		t.Fatalf("%+v", got.Starts)
	}
}

// On a measured Mac a first run starts at its floor and holds the pool
// alone until it is measured (darwinFloorRAM).
func TestMeasuredMacFloorRunHoldsThePoolAlone(t *testing.T) {
	const mac = "darwin/arm64/cpu/host"
	m := Machine{ID: "m", OS: "darwin", Arch: "arm64", Cores: 8, RAM: Pool{Free: 20, Capacity: 24, Measured: true, Usage: map[AttemptKey]Usage{}}}
	known := Job{ID: "known", Project: "p", QueuedAt: t0, History: []Run{{Platform: mac, RAM: 2}}}
	cold := Job{ID: "cold", Project: "p", QueuedAt: t0.Add(time.Second)}
	got := place([]Machine{m}, known, cold)
	if len(got.Starts) != 1 || got.Starts[0].Job != "known" || got.Waiting["cold"].Code != "solitary" {
		t.Fatalf("cold beside a holder: %+v", got)
	}
	holder := cold
	holder.Attempts = []Attempt{{Number: 1, Machine: "m", Platform: mac, Cores: 1, RAM: minimumRAM, Measured: true, Started: t0, Live: true}}
	if got := place([]Machine{m}, holder, known); len(got.Starts) != 0 || got.Waiting["known"].Code != "solitary" {
		t.Fatalf("beside a floor-sized holder: %+v", got)
	}
}
