package placement

import (
	"slices"
	"testing"
	"time"
)

// Sol's round-3 blocking findings on PR 2674, one test each. Each fails when
// its fix is reverted.

// cards is a host with discrete cards of the given backend, each sized gb
// and reporting its free memory as the host's own reading.
func cards(id, backend string, gb float64, n int) Machine {
	m := Machine{ID: id, Session: "s-" + id, OS: "linux", Arch: "amd64", Cores: 8, MemoryTotal: 64, RAM: Pool{Free: 60, Capacity: 64}}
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
func TestRound3TierIsolationOnCards(t *testing.T) {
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

// Finding 2: a higher-ranked head waiting on card 0 keeps that card from a
// lower-ranked job whether or not the holder's end is known, and the
// lower-ranked job takes the idle sibling instead of waiting.
func TestRound3WaitingHeadCard(t *testing.T) {
	policy := Policy{Projects: map[string]Project{"high": {Weight: 4}, "low": {Weight: 1}}}
	for _, took := range []time.Duration{time.Minute, 0} {
		m := cards("h", "xpu", 8, 2)
		m.Cards[0].Free, m.Cards[0].Reading = 4, ptr(4.0)
		m.Cards[0].Usage = map[AttemptKey]Usage{{"holder", 1}: use(4)} // 4 GiB resident: 4 free beside it.
		holder := holding("holder", "low", "experiment", "xpu", 4, took, t0.Add(30*time.Second))
		// Both queue after the holder started (Sol's reproduction order).
		head := learnedCard("head", "high", "experiment", "xpu", 6, time.Minute, t0.Add(40*time.Second))
		head.Needs.Pin.Device = "0"
		back := learnedCard("back", "low", "experiment", "xpu", 3, time.Minute, t0.Add(41*time.Second))
		got := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{holder, head, back}, Policy: policy}, at)
		if len(got.Starts) != 1 || got.Starts[0].Job != "back" || !slices.Equal(got.Starts[0].Devices, []string{"1"}) {
			t.Fatalf("holder run %s: the flexible backfill should take idle card 1: %+v", took, got)
		}
		back.Needs.Pin.Device = "0"
		got = Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{holder, head, back}, Policy: policy}, at)
		if len(got.Starts) != 0 {
			t.Fatalf("holder run %s: a backfill pinned to the head's card joined it: %+v", took, got.Starts)
		}
	}
}

// Finding 3: on a measured Mac only an offer at the 64 KiB floor holds the
// pool alone (darwinFloorRAM). A cold job with a hard 1 GiB floor is charged
// 1 GiB and a second such job starts beside it.
func TestRound3MeasuredMacFloorCustody(t *testing.T) {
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
func TestRound3ReleaseHonoursRepeatStopGrace(t *testing.T) {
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
func TestRound3StopCarriesTheVictimSession(t *testing.T) {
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
func TestRound3MemoryStopsNeedALiveWorker(t *testing.T) {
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
func TestRound3IncomingGroupNeedsIdleCards(t *testing.T) {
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
func TestRound3DeviceViewsAreBackendQualified(t *testing.T) {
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
