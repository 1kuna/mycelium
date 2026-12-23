package worker

import (
	"context"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
)

const memoryGiB = 1 << 30

func ramReading(ref contract.AttemptRef, bytes uint64) contract.AttemptReading {
	return contract.AttemptReading{Ref: ref, Footprint: map[string]uint64{"ram": bytes}, HighWater: map[string]uint64{"ram": bytes}, Clean: true}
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
		if p.ReserveBytes != reserve || p.OwnersPeakBytes != 0 || p.Ceiling() != capacity-reserve {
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

// easingHarness runs one attempt per ref and lets a test set the machine's
// memory reading.
func easingHarness(t *testing.T, launch func(*contract.Launch), refs ...contract.AttemptRef) (*harness, func(free uint64, foot ...uint64), map[contract.AttemptRef]*fakeProc) {
	t.Helper()
	h := newHarness(t)
	const capacity = 16 * memoryGiB
	set := func(free uint64, foot ...uint64) {
		h.prober.set(func(s *contract.Sample) {
			s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: capacity, FreeBytes: free, Short: free == 0}}
			s.Attempts = nil
			for i, b := range foot {
				if b > 0 { // 0: it has ended
					s.Attempts = append(s.Attempts, ramReading(refs[i], b))
				}
			}
		})
	}
	set(capacity)
	for i, ref := range refs {
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref, func(l *contract.Launch) {
			l.MemorySources = map[string]contract.MemorySource{"ram": contract.MemoryGuess}
			if launch != nil && i == len(refs)-1 {
				launch(l)
			}
		})}})
		h.cycle()
		h.until(h.phase(ref, contract.PhaseRunning), false)
	}
	procs := map[contract.AttemptRef]*fakeProc{}
	for i, ref := range refs {
		procs[ref] = h.runner.proc(i)
		began := h.clock.Now().Add(time.Duration(i-len(refs)) * time.Minute) // later refs are newer
		h.w.mu.Lock()
		h.w.attempts[ref].mainAt = &began
		h.w.mu.Unlock()
	}
	return h, set, procs
}

func (h *harness) readMemory() {
	h.clock.Advance(contract.MemoryPeriod)
	h.w.observe(h.ctx, false)
}

func isFrozen(p *fakeProc) func() bool {
	return func() bool { _, _, frozen, _ := p.state(); return frozen }
}

func TestShortMemoryHoldsTheNewestJobAndContinuesIt(t *testing.T) {
	old, young := ref1, contract.AttemptRef{Job: "young", Attempt: 1}
	h, set, procs := easingHarness(t, nil, old, young)
	set(0, 8*memoryGiB, 8*memoryGiB)
	h.readMemory()
	h.until(isFrozen(procs[young]), false)
	if isFrozen(procs[old])() {
		t.Fatal("the job with the most work done was held too")
	}
	h.w.mu.Lock()
	fill := h.w.sample.Attempts
	h.w.mu.Unlock()
	if len(fill) != 2 {
		t.Fatalf("attempts: %+v", fill)
	}
	// The older job ends; its memory comes back.
	procs[old].exit(contract.Exit{})
	set(8*memoryGiB, 0, 8*memoryGiB)
	for range 20 {
		h.readMemory()
		h.clock.Advance(h.w.currentPeriod())
	}
	h.until(func() bool { return !isFrozen(procs[young])() }, false)
	for ref, p := range procs {
		if term, kill, _, _ := p.state(); term != 0 || kill != 0 {
			t.Fatalf("%v was stopped: TERM=%d KILL=%d", ref, term, kill)
		}
	}
}

func TestLastingShortagePutsTheCheapestJobBackWithoutBlame(t *testing.T) {
	old, young := ref1, contract.AttemptRef{Job: "young", Attempt: 1}
	h, set, procs := easingHarness(t, nil, old, young)
	set(0, 8*memoryGiB, 8*memoryGiB)
	h.readMemory()
	h.until(isFrozen(procs[young]), false)
	for range 4 {
		h.clock.Advance(h.w.currentPeriod())
		h.readMemory()
	}
	h.until(func() bool { _, kill, _, _ := procs[young].state(); return kill == 1 }, false)
	if term, kill, _, _ := procs[old].state(); term != 0 || kill != 0 {
		t.Fatalf("the older job was stopped: TERM=%d KILL=%d", term, kill)
	}
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if res.Outcome != contract.OutcomePlanned || res.StopKind != contract.StopMemory || res.MemoryAtStop == nil {
		t.Fatalf("a job put back for its neighbours was blamed: %+v", res)
	}
}

func TestMemoryReliefLeavesIntelGPUAndProductionAlone(t *testing.T) {
	for kind, launch := range map[string]func(*contract.Launch){
		"xpu": func(l *contract.Launch) {
			l.Variant.Target.Platform, l.Variant.Cards, l.Devices = "xpu", 1, []string{"fake:0"}
		},
		"production": func(l *contract.Launch) { l.Class = "production" },
	} {
		t.Run(kind, func(t *testing.T) {
			old, young := ref1, contract.AttemptRef{Job: "young", Attempt: 1}
			h, set, procs := easingHarness(t, launch, old, young)
			set(0, 8*memoryGiB, 7*memoryGiB)
			h.readMemory()
			h.until(isFrozen(procs[old]), false) // the newest cannot be held, so the other is
			set(0, 0, 7*memoryGiB)
			for range 4 {
				h.clock.Advance(h.w.currentPeriod())
				h.readMemory()
			}
			if term, kill, frozen, _ := procs[young].state(); term != 0 || kill != 0 || frozen {
				t.Fatalf("TERM=%d KILL=%d frozen=%t", term, kill, frozen)
			}
		})
	}
}

func TestJobTooBigForTheMachineTeachesItsSize(t *testing.T) {
	h, set, procs := easingHarness(t, nil, ref1)
	for foot := uint64(12); foot <= 16; foot++ {
		set(16*memoryGiB-foot*memoryGiB, foot*memoryGiB)
		h.clock.Advance(h.w.currentPeriod())
		h.readMemory()
	}
	set(0, 17*memoryGiB) // still climbing into swap
	h.clock.Advance(h.w.currentPeriod())
	h.readMemory()
	h.until(func() bool { _, kill, _, _ := procs[ref1].state(); return kill == 1 }, false)
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if res.Cause == nil || res.Cause.Code != contract.CauseMemoryOverExpected || !strings.Contains(res.Cause.Reason, "alone on a machine with 16.00 GiB") {
		t.Fatalf("cause: %+v", res.Cause)
	}
}

func TestMemoryReliefWaitsForCommandStart(t *testing.T) {
	h := newHarness(t)
	h.runner.waiting = true
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * memoryGiB, Short: true}}
		s.Attempts = []contract.AttemptReading{ramReading(ref1, 60*memoryGiB)}
	})
	for range 4 {
		h.clock.Advance(h.w.currentPeriod())
		h.readMemory()
	}
	if term, kill, frozen, _ := h.runner.proc(0).state(); term != 0 || kill != 0 || frozen {
		t.Fatalf("touched a launch whose command had not started: TERM=%d KILL=%d frozen=%t", term, kill, frozen)
	}
}

func TestOwnersPeakUsesOnlyConsecutiveIdleReadings(t *testing.T) {
	h := newHarness(t)
	sample := func(used uint64) uint64 {
		h.prober.set(func(s *contract.Sample) {
			s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * memoryGiB, FreeBytes: 64*memoryGiB - used}}
		})
		h.clock.Advance(time.Second)
		h.cycle()
		return h.api.last().Sample.Pools[0].OwnersPeakBytes
	}
	sample(memoryGiB)
	// An ordinary host still samples owner memory while prewarming.
	ctx, cancel := context.WithCancelCause(h.ctx)
	defer cancel(nil)
	h.w.preparation = &preparation{key: "env", ctx: ctx, cancel: cancel, started: h.clock.Now()}
	sample(6 * memoryGiB)
	if p := sample(6 * memoryGiB); p != 6*memoryGiB {
		t.Fatalf("owners' peak %d; want 6 GiB", p)
	}
	h.w.preparation = nil
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	sample(40 * memoryGiB)
	h.runner.proc(0).exit(contract.Exit{})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
	h.until(h.gone(ref1), false)
	// RAM still reports the ended tree; the next idle reading drops it.
	sample(40 * memoryGiB)
	if p := sample(2 * memoryGiB); p != 6*memoryGiB {
		t.Fatalf("attempt memory changed the owners' peak to %d", p)
	}
	h.clock.Advance(24 * time.Hour)
	if p := sample(2 * memoryGiB); p != 2*memoryGiB {
		t.Fatalf("expired owners' peak %d; want 2 GiB", p)
	}
}
