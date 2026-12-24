package worker

import (
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
)

const memoryGiB = 1 << 30

func ramReading(ref contract.AttemptRef, bytes uint64) contract.AttemptReading {
	ram := map[string]uint64{"ram": bytes}
	return contract.AttemptReading{Ref: ref, Footprint: ram, HighWater: ram, Clean: true}
}

func TestUnifiedLoadPreservesReserveAndSlack(t *testing.T) {
	h := newHarness(t)
	const capacity, reserve, owners, expected = 121 * memoryGiB, 4 * memoryGiB, 12 * memoryGiB, 84 * memoryGiB
	const slack = capacity - reserve - owners - expected
	set := func(foot uint64, incomplete bool) {
		h.prober.set(func(s *contract.Sample) {
			s.FreeCPUs = 6
			s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: capacity, FreeBytes: capacity - owners - foot, ReserveBytes: reserve}}
			r := ramReading(ref1, foot)
			r.Incomplete = incomplete
			s.Attempts = []contract.AttemptReading{r}
		})
	}
	set(0, false)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Expected["ram"] = expected
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	check := func(s contract.Sample, room uint64) {
		t.Helper()
		p := s.Pools[0]
		if p.ReserveBytes != reserve || p.Ceiling() != capacity-reserve {
			t.Fatalf("load changed the RAM reserve or ceiling: %+v", p)
		}
		m := contract.MachineView{ID: "node", Lending: true, Fresh: true, Sample: s, Inventory: contract.Inventory{
			LogicalCPUs: 8, RAMBytes: capacity, Kind: contract.MachineKind{Platforms: []string{"cpu"}, MemoryLayout: "unified"}},
			Running: []contract.RunningAttempt{{Ref: ref1, Cores: 2, Expected: map[string]uint64{"ram": expected}}}}
		for _, n := range []uint64{room, room + 1} {
			other := contract.JobView{ID: "other", Ready: true, State: contract.StateQueued, Class: "experiment",
				Variants: []contract.Variant{{Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1, FirstRunHost: n}}}
			result := plan.New().Plan(contract.Snapshot{Now: h.clock.Now(), Machines: []contract.MachineView{m}, Jobs: []contract.JobView{other}})
			if len(result.Stops) > 0 || (len(result.Starts) > 0) != (n == room) {
				t.Fatalf("at %d bytes of room, n=%d starts=%v stops=%v", room, n, result.Starts, result.Stops)
			}
		}
		if term, kill, _, _ := h.runner.proc(0).state(); term != 0 || kill != 0 {
			t.Fatalf("load stopped: term=%d kill=%d", term, kill)
		}
	}
	const step = 14 * memoryGiB / 5
	for i := uint64(1); i <= 3; i++ {
		h.clock.Advance(contract.MemoryPeriod)
		set(i*step, false)
		h.cycle()
		check(h.api.last().Sample, slack)
	}
	h.clock.Advance(contract.MemoryPeriod)
	set(4*step, true)
	h.cycle()
	check(h.api.last().Sample, slack-4*step)
	if r := h.api.last().Sample.Attempts[0]; r.Clean || len(r.Footprint) != 0 || r.HighWater["ram"] != 3*step {
		t.Fatalf("incomplete read claimed a current footprint or lost the previous peak: %+v", r)
	}
	gate, entered, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	h.prober.mu.Lock()
	h.prober.gate, h.prober.entered = gate, entered
	h.prober.mu.Unlock()
	go func() {
		h.w.observe(h.ctx, false)
		close(finished)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("memory reading never blocked")
	}
	h.clock.Advance(12700 * time.Millisecond)
	set(expected, false)
	h.w.cycle(h.ctx)
	if s := h.api.last().Sample; !s.MemoryStale {
		t.Fatal("blocked read advertised cached RAM for new starts")
	}
	select {
	case <-h.w.wake:
	default:
	}
	close(gate)
	<-finished
	select {
	case <-h.w.wake:
	default:
		t.Fatal("fresh RAM did not wake check-in after a stale report")
	}
	h.w.cycle(h.ctx)
	check(h.api.last().Sample, slack)
	if r := h.api.last().Sample.Attempts[0]; r.Clean || r.HighWater["ram"] != expected {
		t.Fatalf("completed reading after block: %+v", r)
	}
}

func TestShortRAMStopsOnlyOverExpected(t *testing.T) {
	for _, kind := range []string{"reserve", "xpu"} {
		t.Run(kind, func(t *testing.T) {
			h := newHarness(t)
			const expected, reserve = 84 * memoryGiB, 4 * memoryGiB
			over := uint64(8439 * memoryGiB / 100)
			h.prober.set(func(s *contract.Sample) {
				s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 121 * memoryGiB, FreeBytes: 117 * memoryGiB, ReserveBytes: reserve}}
			})
			inside := contract.AttemptRef{Job: "inside", Attempt: 1}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{
				start(ref1, func(l *contract.Launch) {
					l.Expected["ram"] = expected
					if kind == "xpu" {
						l.Variant.Target.Platform, l.Variant.Cards = "xpu", 1
						l.Devices = []string{"fake:0"}
					}
				}),
				start(inside),
			}})
			h.cycle()
			h.until(func() bool { return h.phase(ref1, contract.PhaseRunning)() && h.phase(inside, contract.PhaseRunning)() }, false)
			set := func(free uint64, pressure bool, incomplete bool) {
				h.prober.set(func(s *contract.Sample) {
					s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 121 * memoryGiB, FreeBytes: free, ReserveBytes: reserve, Pressure: pressure}}
					r := ramReading(ref1, over)
					r.Incomplete = incomplete
					s.Attempts = []contract.AttemptReading{r, ramReading(inside, memoryGiB)}
				})
			}
			a, b := h.runner.proc(0), h.runner.proc(1)
			if a.ref != ref1 {
				a, b = b, a
			}
			for _, reading := range []struct {
				free       uint64
				pressure   bool
				incomplete bool
			}{{reserve + 17*memoryGiB, false, false}, {reserve + 17*memoryGiB, true, false}, {reserve, false, true}} {
				set(reading.free, reading.pressure, reading.incomplete)
				h.cycle()
				if term, kill, _, _ := a.state(); term != 0 || kill != 0 {
					t.Fatalf("stopped on a roomy or incomplete reading: TERM=%d KILL=%d", term, kill)
				}
			}
			set(reserve, true, false)
			h.clock.Advance(contract.MemoryPeriod)
			h.w.observe(h.ctx, false)
			if kind != "xpu" {
				h.until(func() bool { _, kill, _, _ := a.state(); return kill == 1 }, false)
			}
			term, kill, _, _ := a.state()
			if kind == "xpu" {
				if term != 1 || kill != 0 {
					t.Fatalf("XPU memory stop: TERM=%d KILL=%d", term, kill)
				}
				h.clock.Advance(3 * h.w.currentPeriod())
				h.cycle()
				if term, kill, _, _ := a.state(); term != 1 || kill != 0 {
					t.Fatalf("XPU tree received another signal: TERM=%d KILL=%d", term, kill)
				}
				a.exit(contract.Exit{Code: 143, Signaled: true})
			} else if kill != 1 {
				t.Fatalf("over-E attempt kept running on short RAM: TERM=%d KILL=%d", term, kill)
			}
			if term, kill, _, _ := b.state(); term != 0 || kill != 0 {
				t.Fatalf("within-E attempt stopped: TERM=%d KILL=%d", term, kill)
			}
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			res, _ := h.api.result()
			if p := res.Peaks["ram"]; !p.OverE || p.Bytes != over || p.Expected != expected {
				t.Fatalf("wrong exit peak: %+v", p)
			}
			if res.StopKind != contract.StopMemory || res.MemoryAtStop == nil {
				t.Fatalf("result missing stop reading: %+v", res)
			}
			if p := res.MemoryAtStop.Pools["ram"]; p.FootprintBytes == nil || *p.FootprintBytes != over ||
				p.FreeBytes != reserve || p.ReserveBytes != reserve || !p.Pressure {
				t.Fatalf("wrong stop reading: %+v", p)
			}
			if res.Cause == nil || res.Cause.Code != contract.CauseMemoryOverExpected || !res.Cause.RAMAtReserve ||
				!strings.Contains(res.Cause.Reason, "footprint 84.39 GiB over its expected 84.00 GiB (free ") ||
				!strings.Contains(res.Cause.Reason, "reserve 4.00 GiB") {
				t.Fatalf("memory stop did not explain its reading: %+v", res.Cause)
			}
		})
	}
}

func TestMemoryStopWaitsForCommandStart(t *testing.T) {
	h := newHarness(t)
	h.runner.waiting = true
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * memoryGiB, FreeBytes: 4 * memoryGiB, ReserveBytes: 4 * memoryGiB}}
		s.Attempts = []contract.AttemptReading{ramReading(ref1, 60*memoryGiB)}
	})
	h.clock.Advance(contract.MemoryPeriod)
	h.w.observe(h.ctx, false)
	p := h.runner.proc(0)
	if term, kill, _, _ := p.state(); term != 0 || kill != 0 {
		t.Fatalf("stopped a launch whose command had not started: TERM=%d KILL=%d", term, kill)
	}
	p.mu.Lock()
	p.started = h.clock.Now()
	p.mu.Unlock()
	h.clock.Advance(contract.MemoryPeriod)
	h.w.observe(h.ctx, false)
	h.until(func() bool { _, kill, _, _ := p.state(); return kill == 1 }, false)
}

// Work of unknown size filled the machine, and the stop took every job that was
// over its size, also one of known size that had hardly moved. Now that work
// has a limit that leaves the others what they were given, and only one job
// under it goes: neither the largest, if that kept to its size, nor a neighbour.
func TestUnsizedWorkRunsOutAlone(t *testing.T) {
	h := makeHarness(t)
	h.runner.hasLid = true
	h.boot()
	ref := func(id string) contract.AttemptRef { return contract.AttemptRef{Job: id, Attempt: 1} }
	size := map[string]uint64{"known": 20, "production": 10, "large": 30, "grows": 2}
	var starts []contract.Directive
	for id, gib := range size {
		starts = append(starts, start(ref(id), func(l *contract.Launch) {
			l.Expected["ram"], l.Lid = gib*memoryGiB, id == "large" || id == "grows"
			if id == "production" {
				l.Class = id
			}
		}))
	}
	const reserve = 4
	set := func(free uint64, foot map[string]uint64) {
		h.prober.set(func(s *contract.Sample) {
			s.Pools, s.Attempts = []contract.Pool{{Name: "ram", CapacityBytes: 100 * memoryGiB, FreeBytes: free * memoryGiB, ReserveBytes: reserve * memoryGiB}}, nil
			for id, gib := range foot {
				s.Attempts = append(s.Attempts, ramReading(ref(id), gib*memoryGiB))
			}
		})
		h.clock.Advance(contract.MemoryPeriod)
		h.w.observe(h.ctx, false)
	}
	set(100, nil)
	for _, d := range starts {
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}})
		h.cycle()
		h.until(h.phase(d.Ref, contract.PhaseRunning), false)
	}
	proc := func(id string) *fakeProc {
		for i := range h.runner.count() {
			if p := h.runner.proc(i); p.ref == ref(id) {
				return p
			}
		}
		t.Fatalf("%s did not start", id)
		return nil
	}
	killed := func() (out []string) {
		for id := range size {
			if _, kill, _, _ := proc(id).state(); kill > 0 {
				out = append(out, id)
			}
		}
		return out
	}
	for _, c := range []struct {
		name string
		free uint64
		foot map[string]uint64
		want uint64 // the limit
	}{
		// What it uses and what is free, less the reserve, 15 for the known job and 6 for production.
		{"room for all", 47, map[string]uint64{"known": 5, "production": 4, "large": 25, "grows": 1}, 26 + 47 - 4 - 15 - 6},
		{"one grows, which takes nothing from the known job", 37, map[string]uint64{"known": 5, "production": 4, "large": 25, "grows": 11}, 36 + 37 - 4 - 15 - 6},
		// The known job still lacks 15, which are not there. It never gets them out of what others use.
		{"short for the known job", 14, map[string]uint64{"known": 5, "production": 10, "large": 28, "grows": 2}, 30},
		// Production lacks 6 of 2. It was let in because they were there.
		{"short for production", 6, map[string]uint64{"known": 20, "production": 4, "large": 28, "grows": 2}, 30 + 6 - 4 - 6},
	} {
		before := len(h.runner.limitsSet())
		set(c.free, c.foot)
		h.until(func() bool { l := h.runner.limitsSet(); return len(l) > 0 && l[len(l)-1] == c.want*memoryGiB }, false)
		if l := h.runner.limitsSet()[before:]; before > 0 && len(l) > 0 && slices.Max(l) > 48*memoryGiB {
			t.Fatalf("%s: the limit rose to %v", c.name, l)
		}
		if got := killed(); len(got) > 0 {
			t.Fatalf("%s: stopped %v", c.name, got)
		}
	}
	// It grew over its size to the end of the room, while the known job is a little over its own.
	set(reserve, map[string]uint64{"known": 21, "production": 10, "large": 30, "grows": 20})
	h.until(func() bool { return len(killed()) > 0 }, false)
	set(reserve, map[string]uint64{"known": 21, "production": 10, "large": 30, "grows": 20})
	if got := killed(); !slices.Equal(got, []string{"grows"}) {
		t.Fatalf("stopped %v, want the one that grew", got)
	}
}

// A job that kept to its size and went because others filled their common
// limit needs no more than before.
func TestAKillForANeighbourTeachesNothing(t *testing.T) {
	for peak, killed := range map[uint64]bool{memoryGiB / 2: false, 2 * memoryGiB: true} {
		h := newHarness(t)
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Lid = true })}})
		h.cycle()
		h.until(h.phase(ref1, contract.PhaseRunning), false)
		h.runner.proc(0).exit(contract.Exit{Code: 137, Signaled: true, OOM: true, RAMPeak: peak})
		h.until(func() bool { _, ok := h.api.result(); return ok }, false)
		if res, _ := h.api.result(); res.Peaks["ram"].Killed != killed || res.Outcome != contract.OutcomeHostFault {
			t.Errorf("peak %d of 1 GiB: %s, %+v, want it to count: %t", peak, res.Outcome, res.Peaks["ram"], killed)
		}
	}
}
