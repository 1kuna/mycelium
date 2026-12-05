package placement

// The #2674 milestone-2 review probes, each asserting what the queue on main
// does, or what the orchestrator decided where the two differ on purpose.

import (
	"slices"
	"testing"
	"time"
)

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
