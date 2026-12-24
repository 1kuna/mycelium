package worker

import (
	"fmt"
	"math/rand/v2"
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

// At the reserve one job goes, the one furthest over its grant, and the next
// only once the memory it holds can't be enough.
func TestShortRAMStopsFurthestOverFirst(t *testing.T) {
	const reserve = 4 * memoryGiB
	stuck := make(chan struct{})
	defer close(stuck)
	type job struct {
		name    string
		expect  uint64 // GiB, as are the readings
		launch  func(*contract.Launch)
		waiting bool // its command has yet to start
	}
	unknown := func(l *contract.Launch) { l.UnknownRAM = true }
	class := func(c string) func(*contract.Launch) { return func(l *contract.Launch) { l.Class = c } }
	xpu := func(l *contract.Launch) {
		l.Variant.Target.Platform, l.Variant.Cards, l.Devices = "xpu", 1, []string{"fake:0"}
	}
	type reading struct {
		after time.Duration
		free  uint64
		held  []uint64
		told  string // jobs told to stop by then
	}
	const soon = 200 * time.Millisecond
	for _, c := range []struct {
		name     string
		jobs     []job
		readings []reading
	}{
		{"a job of known size a little over beside one of unknown size", []job{{"known", 10, nil, false}, {"grows", 1, unknown, false}},
			[]reading{{soon, 5, []uint64{13, 2}, ""}, {soon, 4, []uint64{13, 4}, "grows"}, {soon, 4, []uint64{13, 4}, "grows"}, {backWait, 4, []uint64{13, 4}, "grows known"}}},
		{"what the first gives back is not enough", []job{{"a", 1, nil, false}, {"b", 1, nil, false}, {"c", 1, nil, false}},
			[]reading{{soon, 5, []uint64{2, 1, 9}, ""}, {soon, 1, []uint64{4, 2, 10}, "c"}, {soon, 1, []uint64{16, 2, 10}, "c a"}}},
		{"one that has yet to start", []job{{"setup", 1, unknown, true}, {"known", 10, nil, false}},
			[]reading{{soon, 4, []uint64{40, 9}, ""}, {soon, 4, []uint64{40, 11}, "known"}}},
		{"an Intel GPU job", []job{{"xpu", 1, xpu, false}, {"next", 1, nil, false}},
			[]reading{{soon, 4, []uint64{9, 2}, "xpu"}, {soon, 3, []uint64{9, 3}, "xpu"}, {soon, 1, []uint64{9, 5}, "xpu next"}}},
		{"a stop that hangs while another grows", []job{{"stuck", 1, unknown, false}, {"grows", 1, unknown, false}},
			[]reading{{soon, 5, []uint64{49, 4}, ""}, {soon, 4, []uint64{50, 4}, "stuck"}, {soon, 3, []uint64{50, 5}, "stuck"}, {soon, 1, []uint64{50, 7}, "stuck grows"}}},
		{"the first reading after a restart", []job{{"far", 1, nil, false}, {"near", 1, nil, false}},
			[]reading{{soon, 4, []uint64{30, 20}, "far"}}},
		{"a live model that outgrew its size beside a job that didn't", []job{{"model", 5, class("interactive"), false}, {"batch", 5, nil, false}},
			[]reading{{soon, 4, []uint64{40, 5}, "model"}}},
		{"the lowest class first", []job{{"production", 1, class("production"), false}, {"model", 5, class("interactive"), false}, {"batch", 5, nil, false}},
			[]reading{{soon, 4, []uint64{9, 7, 6}, "batch"}, {backWait, 4, []uint64{9, 7, 6}, "batch model"}, {backWait, 4, []uint64{9, 7, 6}, "batch model production"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.runner.waiting = true
			procs := map[string]*fakeProc{}
			for i, j := range c.jobs {
				ref := contract.AttemptRef{Job: j.name, Attempt: 1}
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref, func(l *contract.Launch) {
					l.Expected["ram"], l.Cores = j.expect*memoryGiB, 1
					if j.launch != nil {
						j.launch(l)
					}
				})}})
				h.until(h.phase(ref, contract.PhaseRunning), false)
				p := h.runner.proc(i)
				p.mu.Lock()
				if procs[j.name], p.killHold = p, stuck; !j.waiting {
					p.started = h.clock.Now()
				}
				p.mu.Unlock()
			}
			var told []string
			for i, r := range c.readings {
				h.prober.set(func(s *contract.Sample) {
					s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * memoryGiB, FreeBytes: r.free * memoryGiB, ReserveBytes: reserve}}
					s.Attempts = nil
					for i, j := range c.jobs {
						s.Attempts = append(s.Attempts, ramReading(contract.AttemptRef{Job: j.name, Attempt: 1}, r.held[i]*memoryGiB))
					}
				})
				h.clock.Advance(r.after)
				h.w.observe(h.ctx, false)
				h.w.mu.Lock()
				for _, j := range c.jobs {
					if h.w.attempts[contract.AttemptRef{Job: j.name, Attempt: 1}].stop != nil && !slices.Contains(told, j.name) {
						told = append(told, j.name)
					}
				}
				h.w.mu.Unlock()
				if got := strings.Join(told, " "); got != r.told {
					t.Fatalf("after reading %d, %d GiB free: told %q to stop, want %q", i+1, r.free, got, r.told)
				}
			}
			for name, p := range procs {
				if term, kill, _, _ := p.state(); name == "xpu" && (term != 1 || kill != 0) {
					t.Fatalf("an Intel GPU job got TERM=%d KILL=%d", term, kill)
				}
			}
		})
	}
}

// Whatever processes the jobs consist of, the kernel takes production only
// where it would if every other job had the highest score, and a live model
// only where it would beside others at the same score.
func TestKernelOrderNeverCostsProductionOrAModel(t *testing.T) {
	const ram = 1000 << 20 // so a MiB is a thousandth
	r := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		w := &worker{inventory: contract.Inventory{RAMBytes: ram}, attempts: map[contract.AttemptRef]*attempt{}}
		type proc struct {
			a    *attempt
			held int
		}
		var procs []proc
		left := 1000
		for i := range 2 + r.IntN(5) {
			held := r.IntN(left + 1)
			left -= held
			class := []string{"production", "interactive", "batch", "experiment"}[r.IntN(4)]
			grant := held + r.IntN(200)
			if class != "production" && r.IntN(3) == 0 {
				grant = r.IntN(held + 1) // it outgrew it, and the worker has yet to see that
			}
			ref := contract.AttemptRef{Job: fmt.Sprint(i), Attempt: 1}
			a := &attempt{ref: ref, launch: contract.Launch{Ref: ref, Class: class, UnknownRAM: r.IntN(3) == 0, Expected: map[string]uint64{"ram": uint64(grant) << 20}}}
			w.attempts[ref] = a
			for n := 1 + r.IntN(40); n > 0; n-- {
				part := held / n
				held -= part
				procs = append(procs, proc{a, part})
			}
		}
		victim := func(score func(*attempt) int) string {
			best, class := -1, ""
			for _, p := range procs {
				if s := score(p.a) + p.held; s > best {
					best, class = s, p.a.launch.Class
				}
			}
			return class
		}
		now := victim(w.oomScoreLocked)
		flat := victim(func(a *attempt) int {
			if a.launch.Class == "production" {
				return 500
			}
			return 1000
		})
		if now != flat && (now == "production" || now == "interactive" && flat != "production") {
			t.Fatalf("the kernel takes %s, where equal scores give %s", now, flat)
		}
	}
}
