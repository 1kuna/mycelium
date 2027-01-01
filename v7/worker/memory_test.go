package worker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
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
		m := contract.MachineView{ID: "node", Session: "s", Lending: true, Fresh: true, Sample: s, Inventory: contract.Inventory{
			LogicalCPUs: 8, RAMBytes: capacity, Kind: contract.MachineKind{Platforms: []string{"cpu"}, MemoryLayout: "unified"}},
			Running: []contract.RunningAttempt{{Ref: ref1, Cores: 2, Expected: map[string]uint64{"ram": expected}}}}
		for _, n := range []uint64{room, room + 1} {
			other := contract.JobView{ID: "other", Ready: true, State: contract.StateQueued, Class: "experiment",
				Variants: []contract.Variant{{Target: contract.ExecutionTarget{Platform: "cpu"}, CPUCores: 1, FirstRunHost: n}}}
			result := pour.New().Plan(contract.Snapshot{Now: h.clock.Now(), Machines: []contract.MachineView{m}, Jobs: []contract.JobView{other}})
			if len(result.Stops) > 0 || (len(result.Starts) > 0) != (n == room) {
				t.Fatalf("at %d bytes of room, n=%d starts=%v stops=%v", room, n, result.Starts, result.Stops)
			}
		}
		if term, kill, _ := h.runner.proc(0).state(); term != 0 || kill != 0 {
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
			var held uint64
			set := func(free uint64, pressure bool, incomplete bool) {
				h.prober.set(func(s *contract.Sample) {
					s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 121 * memoryGiB, FreeBytes: free, ReserveBytes: reserve, Pressure: pressure}}
					r := ramReading(ref1, over)
					r.ContainerUse = map[string]uint64{"ram": held}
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
				h.clock.Advance(10 * time.Second) // it goes slowly
				h.cycle()
				if term, kill, _ := a.state(); term != 0 || kill != 0 {
					t.Fatalf("stopped on a roomy or incomplete reading: TERM=%d KILL=%d", term, kill)
				}
			}
			held = memoryGiB
			set(reserve, false, false)
			h.clock.Advance(10 * time.Second)
			h.w.observe(h.ctx, false)
			if term, kill, _ := a.state(); term+kill != 0 {
				t.Fatal("stopped for memory the container keeps")
			}
			held = 0
			set(reserve, true, false)
			h.clock.Advance(contract.MemoryPeriod)
			h.w.observe(h.ctx, false)
			if kind != "xpu" {
				h.until(func() bool { _, kill, _ := a.state(); return kill == 1 }, false)
			}
			set(reserve+100*memoryGiB, false, true) // it gives that back
			term, kill, _ := a.state()
			if kind == "xpu" {
				if term != 1 || kill != 0 {
					t.Fatalf("XPU memory stop: TERM=%d KILL=%d", term, kill)
				}
				h.clock.Advance(3 * h.w.currentPeriod())
				h.cycle()
				if term, kill, _ := a.state(); term != 1 || kill != 0 {
					t.Fatalf("XPU tree received another signal: TERM=%d KILL=%d", term, kill)
				}
				a.exit(contract.Exit{Code: 143, Signaled: true})
			} else if kill != 1 {
				t.Fatalf("over-E attempt kept running on short RAM: TERM=%d KILL=%d", term, kill)
			}
			if term, kill, _ := b.state(); term != 0 || kill != 0 {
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

// A new job and a single late jump fit. When both level jobs jump
// together, the next worker reading must spare both services.
func TestLateGrowthStopsOrdinaryJobsBeforeServices(t *testing.T) {
	uses := []uint64{20 << 10, 6 << 10, 20, 20, 20} // MiB
	r := newRoomCase(t, uses, func(i int, l *contract.Launch) {
		if i < 2 {
			l.Class, l.Expected["ram"] = "interactive", uses[i]<<20
		} else {
			l.Expected["ram"] = 3 * memoryGiB / 10
		}
	})
	available := r.free
	read := func() {
		r.free = available
		for _, mib := range uses {
			r.free -= mib
		}
		r.read(contract.MemoryPeriod)
	}
	read()
	r.h.clock.Advance(4 * time.Minute)
	read()
	r.want("level")
	// Three jobs using 33 GiB together leave 1 GiB free, inside the 2 GiB reserve.
	// The largest overrun alone is enough to restore it.
	uses[2], uses[3], uses[4] = 12<<10, 11<<10, 10<<10
	read()
	r.want("simultaneous growth", 2)
	r.h.w.mu.Lock()
	defer r.h.w.mu.Unlock()
	for _, i := range []int{0, 1} {
		if a := r.h.w.attempts[roomRef(i)]; a == nil || a.phase != contract.PhaseRunning || a.stop != nil {
			t.Errorf("service %d did not keep running", i)
		}
	}
}

// The worker makes room by itself once RAM is at the reserve and work took more
// than it counts for, the OS is in trouble, or the rest is going fast: with the
// least important work, no more of it than it takes, and never with what someone
// waits on while that keeps to its grant.
func TestTheWorkerMakesRoomByItself(t *testing.T) {
	type job struct {
		class, priority string
		granted, uses   uint64 // GiB
		counted         uint64 // what the queue counts it for, where less
	}
	prod := job{class: "production", granted: 20, uses: 18}
	low, normal := job{"test", "low", 8, 4, 0}, job{"test", "", 8, 6, 0}
	grown := job{"test", "", 16, 10, 3}
	for _, c := range []struct {
		name    string
		jobs    []job
		free    uint64
		warning bool
		stops   []int // on the first reading
		then    []int // once those have gone and nothing has got better
	}{
		{"nothing is wrong yet", []job{prod, low, normal}, 2, false, nil, nil},
		{"there is room", []job{prod, low, grown}, 3, true, nil, nil},
		{"the OS is in trouble", []job{prod, normal, low}, 1, true, []int{2}, []int{1}},
		{"one took more than it counts for", []job{normal, grown}, 2, false, []int{1}, nil},
		{"less important work goes before it", []job{low, grown}, 1, false, []int{0}, []int{1}},
		{"but not for nothing", []job{{"test", "low", 1, 1, 0}, grown}, 0, false, []int{1}, []int{0}},
		{"production kept to its grant", []job{prod}, 0, true, nil, nil},
		{"production is past it", []job{{class: "production", granted: 20, uses: 25}, normal, low}, 1, false, []int{2}, []int{1}},
		{"and nothing else is left", []job{{class: "production", granted: 20, uses: 25}, prod}, 1, false, []int{0}, nil},
		{"someone talks to a model there", []job{{class: "interactive", granted: 20, uses: 18}, low}, 1, true, []int{1}, nil},
	} {
		run := func(t *testing.T) {
			h := newHarness(t)
			ram := func(free uint64, warning bool) contract.Pool {
				return contract.Pool{Name: "ram", CapacityBytes: 64 * memoryGiB, FreeBytes: free * memoryGiB, ReserveBytes: 2 * memoryGiB, OSWarning: warning}
			}
			h.prober.set(func(s *contract.Sample) { s.Pools = []contract.Pool{ram(64, false)} })
			var counts []contract.Sized
			var all []contract.AttemptReading
			ref := func(i int) contract.AttemptRef { return contract.AttemptRef{Job: string(rune('a' + i)), Attempt: 1} }
			for i, j := range c.jobs {
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref(i), func(l *contract.Launch) {
					l.Class, l.Priority, l.Expected = j.class, j.priority, map[string]uint64{"ram": j.granted * memoryGiB}
				})}})
				h.cycle()
				h.until(h.phase(ref(i), contract.PhaseRunning), false)
				if j.counted > 0 {
					counts = append(counts, contract.Sized{Ref: ref(i), Need: map[string]uint64{"ram": j.counted * memoryGiB}})
				}
				all = append(all, ramReading(ref(i), j.uses*memoryGiB))
			}
			h.api.push(contract.CheckinReply{Counts: counts})
			h.w.cycle(h.ctx)
			stopped := func() (out []int) {
				h.w.mu.Lock()
				defer h.w.mu.Unlock()
				for i := range c.jobs {
					if a := h.w.attempts[ref(i)]; a == nil || a.stop != nil {
						out = append(out, i)
					}
				}
				return out
			}
			for i, want := range [][]int{c.stops, append(slices.Clone(c.stops), c.then...)} {
				// The probe below reuses one reading throughout the round.
				// Keep the killed trees alive until we check that reading.
				hold := make(chan struct{})
				allowExit := sync.OnceFunc(func() { close(hold) })
				defer allowExit()
				for k := range c.jobs {
					p := h.runner.proc(k)
					p.mu.Lock()
					p.killHold = hold
					p.mu.Unlock()
				}
				left := all
				if i > 0 {
					left = nil
					for k, x := range all {
						if !slices.Contains(c.stops, k) {
							left = append(left, x)
						}
					}
				}
				h.prober.set(func(s *contract.Sample) {
					s.Pools, s.Attempts = []contract.Pool{ram(c.free, c.warning)}, left
				})
				h.clock.Advance(time.Minute) // it went slowly
				for range 3 {                // it asks for no more while what it stopped is on its way out
					h.clock.Advance(contract.MemoryPeriod)
					h.w.observe(h.ctx, false)
				}
				slices.Sort(want)
				if got := stopped(); !slices.Equal(got, want) {
					t.Fatalf("round %d: stopped %v, want %v", i+1, got, want)
				}
				allowExit()
				synctest.Wait()
			}
			for _, i := range stopped() {
				j := c.jobs[i]
				var got contract.Outcome
				h.until(func() bool {
					h.api.mu.Lock()
					defer h.api.mu.Unlock()
					for _, x := range h.api.results {
						if x.Ref == ref(i) {
							got = x.Outcome
						}
					}
					return got != ""
				}, false)
				want := contract.OutcomePlanned
				if j.uses > j.granted {
					want = contract.OutcomeJobFault
				}
				if got != want {
					t.Errorf("%s ended as %s, want %s", ref(i).Job, got, want)
				}
			}
		}
		t.Run(c.name, func(t *testing.T) { synctest.Test(t, run) })
	}
}

// roomCase is a machine with 2 GiB to keep free, whose jobs use what the test
// says.
type roomCase struct {
	h    *harness
	uses []uint64 // MiB by job
	free uint64   // MiB
	warn bool
}

func roomRef(i int) contract.AttemptRef {
	return contract.AttemptRef{Job: string(rune('a' + i)), Attempt: 1}
}

func newRoomCase(t *testing.T, uses []uint64, launch func(int, *contract.Launch)) *roomCase {
	r := &roomCase{h: newHarness(t), uses: uses, free: 60 << 10}
	r.h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * memoryGiB, FreeBytes: 60 * memoryGiB, ReserveBytes: 2 * memoryGiB}}
	})
	for i := range uses {
		r.h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(roomRef(i), func(l *contract.Launch) {
			l.Class, l.Expected = "test", map[string]uint64{"ram": 12 * memoryGiB}
			launch(i, l)
		})}})
		r.h.cycle()
		r.h.until(r.h.phase(roomRef(i), contract.PhaseRunning), false)
	}
	return r
}

// read takes a reading after a while. What has ended is not in it.
func (r *roomCase) read(after time.Duration) {
	r.h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * memoryGiB, FreeBytes: r.free << 20, ReserveBytes: 2 * memoryGiB, OSWarning: r.warn}}
		s.Attempts = nil
		for i, mib := range r.uses {
			if !r.gone(i) {
				s.Attempts = append(s.Attempts, ramReading(roomRef(i), mib<<20))
			}
		}
	})
	r.h.clock.Advance(after)
	r.h.w.observe(r.h.ctx, false)
}

func (r *roomCase) gone(i int) bool {
	r.h.w.mu.Lock()
	defer r.h.w.mu.Unlock()
	a := r.h.w.attempts[roomRef(i)]
	return a == nil || !a.live()
}

// killed lists the jobs told to end at once.
func (r *roomCase) killed() (out []int) {
	r.h.w.mu.Lock()
	defer r.h.w.mu.Unlock()
	for i := range r.uses {
		if a := r.h.w.attempts[roomRef(i)]; a == nil || a.stop != nil && a.stop.kill {
			out = append(out, i)
		}
	}
	return out
}

func (r *roomCase) want(what string, jobs ...int) {
	r.h.t.Helper()
	if got := r.killed(); !slices.Equal(got, jobs) {
		r.h.t.Fatalf("%s: stopped %v, want %v", what, got, jobs)
	}
}

// slow has every tree take until the returned function is called to end.
func (r *roomCase) slow() (end func()) {
	hold := make(chan struct{})
	r.h.runner.mu.Lock()
	defer r.h.runner.mu.Unlock()
	for _, p := range r.h.runner.procs {
		p.mu.Lock()
		p.killHold = hold
		p.mu.Unlock()
	}
	return sync.OnceFunc(func() { close(hold) })
}

// The memory of a job that ended is in no reading that began before. One such
// reading must cost no second job, least of all production, unless too little
// came back.
func TestAReadingFromBeforeAnExitStopsNobody(t *testing.T) {
	for _, c := range []struct {
		class string
		free  uint64 // MiB in that reading
		stops []int
	}{{"test", 1000, []int{0}}, {"production", 1000, []int{0}}, {"test", 100, []int{0, 1}}} {
		r := newRoomCase(t, []uint64{1500, 13 << 10}, func(i int, l *contract.Launch) {
			if l.Priority = "low"; i == 1 {
				l.Class, l.Priority = c.class, ""
			}
		})
		end := r.slow()
		r.free, r.warn = 1000, true
		r.read(time.Hour)
		r.want("1 GiB short", 0)
		r.free = c.free
		gate, entered, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		r.h.prober.mu.Lock()
		r.h.prober.gate, r.h.prober.entered = gate, entered
		r.h.prober.mu.Unlock()
		go func() { r.read(contract.MemoryPeriod); close(done) }()
		<-entered
		end()
		r.h.wait(func() bool { return r.gone(0) }, false, func() {})
		close(gate)
		<-done
		r.h.prober.mu.Lock()
		r.h.prober.gate, r.h.prober.entered = nil, nil
		r.h.prober.mu.Unlock()
		r.want(fmt.Sprintf("%s with %d MiB free, by a reading from before that one ended", c.class, c.free), c.stops...)
		r.free = 1000
		r.read(contract.MemoryPeriod)
		r.want(c.class+", still short after it ended", 0, 1)
	}
}

// Memory is on its way back only while its job is really going. An Intel job is
// never killed, so it can ignore its stop, and then others go in its place.
func TestOneThatWillNotLeaveHoldsUpNothing(t *testing.T) {
	jobs := func(xpu bool) func(int, *contract.Launch) {
		return func(i int, l *contract.Launch) {
			switch i {
			case 0:
				if l.Priority = "low"; xpu {
					l.Variant.Target.Platform, l.Variant.Cards, l.Devices = "xpu", 1, []string{"fake:0"}
				}
			case 2:
				l.Class = "production"
			}
		}
	}
	t.Run("it ignores its stop", func(t *testing.T) {
		r := newRoomCase(t, []uint64{12 << 10, 6 << 10, 10 << 10}, jobs(true))
		r.free, r.warn = 1<<10, true
		r.read(time.Minute)
		r.want("short", 0)
		r.read(yieldTime / 2)
		r.want("it may still go", 0)
		r.read(yieldTime / 2)
		r.want("it did not", 0, 1)
	})
	t.Run("it takes long but goes", func(t *testing.T) {
		r := newRoomCase(t, []uint64{12 << 10, 6 << 10, 10 << 10}, jobs(false))
		defer r.slow()()
		r.free, r.warn = 1<<10, true
		r.read(time.Minute)
		for range 8 { // four seconds for 12 GiB
			r.uses[0] -= 1 << 10
			r.read(yieldTime / 2)
		}
		r.want("it gives memory back all the time", 0)
		r.read(yieldTime)
		r.want("then no more", 0, 1)
	})
	t.Run("production past its grant waits for a killed one", func(t *testing.T) {
		for _, xpu := range []bool{false, true} { // which is only asked, so it may stay
			r := newRoomCase(t, []uint64{12 << 10, 13 << 10}, func(i int, l *contract.Launch) { jobs(xpu)(2*i, l) })
			end := r.slow()
			r.free, r.warn = 1<<10, true
			r.read(time.Hour)
			r.want("short", 0)
			r.read(yieldTime)
			if xpu {
				r.want("the Intel job stays", 0, 1)
			} else {
				r.want("the killed one is still there", 0)
				r.free = 100
				r.read(yieldTime)
				r.want("RAM is about to run out", 0, 1)
			}
			end()
		}
	})
	t.Run("it saves", func(t *testing.T) {
		r := newRoomCase(t, []uint64{12 << 10, 6 << 10, 10 << 10}, func(i int, l *contract.Launch) {
			jobs(false)(i, l)
			l.Resumable = i == 0
		})
		r.h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: roomRef(0), Action: contract.ActStop, Cause: contract.StopPreempt, Save: true, Grace: 5 * time.Minute}}})
		r.h.w.cycle(r.h.ctx)
		r.free, r.warn = 1<<10, true
		r.read(yieldTime / 2)
		r.want("it was just asked to")
		r.read(yieldTime / 2)
		r.want("the machine can't wait for minutes", 0)
	})
}

// Free memory wanders by some MiB. Between two readings a moment apart that is
// gigabytes a second, and still nothing is going fast.
func TestReadingsAMomentApartAreNoFall(t *testing.T) {
	r := newRoomCase(t, []uint64{10 << 10, 6 << 10}, func(int, *contract.Launch) {})
	for _, step := range []struct {
		after time.Duration
		free  uint64
		stops []int
	}{
		{time.Minute, 2058, nil},
		{contract.MemoryPeriod, 2058, nil},
		{5 * time.Millisecond, 2038, nil},
		{contract.MemoryPeriod, 2030, nil},
		{contract.MemoryPeriod, 1500, []int{0}}, // this is one
	} {
		r.free = step.free
		r.read(step.after)
		r.want(fmt.Sprintf("%d MiB free %s later", step.free, step.after), step.stops...)
	}
}

// Other programs took what is missing. Jobs that hold next to nothing can't
// bring it back.
func TestSmallJobsStayWhereTheyCannotHelp(t *testing.T) {
	r := newRoomCase(t, []uint64{50, 50, 50, 50}, func(int, *contract.Launch) {})
	r.free, r.warn = 300, true
	r.read(time.Hour) // it went slowly
	r.want("all four hold 200 MiB, and 1.7 GiB is missing")
	r.uses[2] = 2000
	r.read(time.Minute)
	r.want("one of them makes up for it", 2)
}

type failedMemory struct{ contract.Prober }

type blockedCUDAReading struct {
	*fakeProber
	ram contract.Pool
}

func (p *blockedCUDAReading) UnifiedRAM() (contract.Pool, error) {
	return p.ram, nil
}

func (*blockedCUDAReading) Memory(ctx context.Context, _ []contract.Process) (contract.Sample, error) {
	<-ctx.Done()
	return contract.Sample{}, ctx.Err()
}

func TestUnifiedCUDAOverageDuringBlockedDriverReading(t *testing.T) {
	// Values are available and immediately free GiB as the load progresses.
	grab := [][2]uint64{{115, 100}, {38, 22}, {26, 22}, {3, 1}}
	for _, tc := range []struct {
		name, class string
		source      contract.MemorySource
		trace       [][2]uint64
		resident    bool
		stops       bool
	}{
		{name: "sudden grab", source: contract.MemoryDeclared, trace: grab, stops: true},
		{name: "fills file cache", source: contract.MemoryDeclared, trace: [][2]uint64{{64, 9}, {64, 3}, {64, 2}}},
		{name: "fast model levels off", source: contract.MemoryLearned, trace: [][2]uint64{{54, 52}, {22, 20}, {8, 7}, {8, 7}}},
		{name: "production", class: "production", source: contract.MemoryDeclared, trace: grab},
		{name: "interactive", class: "interactive", source: contract.MemoryDeclared, trace: grab},
		{name: "resident", source: contract.MemoryDeclared, trace: grab, resident: true},
		{name: "guessed", source: contract.MemoryGuess, trace: grab},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRoomCase(t, []uint64{89 << 10, 12 << 10}, func(_ int, l *contract.Launch) {
					l.Expected["ram"] = 29 * memoryGiB
					l.RAMSource = tc.source
					l.Env = map[string]string{"XLA_PYTHON_CLIENT_MEM_FRACTION": "0.60"}
				})
				defer r.h.stop()
				if got := r.h.runner.spec(1).Env["XLA_PYTHON_CLIENT_MEM_FRACTION"]; got != "0.60" {
					t.Fatalf("command got memory fraction %q, want 0.60", got)
				}
				r.read(contract.MemoryPeriod)
				synctest.Wait()
				r.want("no pressure yet")
				prober := &blockedCUDAReading{fakeProber: r.h.prober}
				prober.hostGate = make(chan struct{}) // finish the initial memory read, then hold the full sample
				select {
				case <-r.h.w.sampleWake:
				default:
				}
				r.h.w.cfg.Prober = prober
				r.h.w.mu.Lock()
				r.h.w.inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Unified: true}}
				for i := range r.uses {
					r.h.w.attempts[roomRef(i)].launch.Devices = []string{"cuda:0"}
				}
				over := r.h.w.attempts[roomRef(0)]
				if tc.class != "" {
					over.launch.Class = tc.class
				}
				if tc.resident {
					over.launch.Pipeline = &contract.PipelineLaunch{}
				}
				r.h.w.mu.Unlock()
				go r.h.w.sampleLoop(r.h.ctx)
				synctest.Wait()
				for i, sample := range tc.trace {
					prober.ram = contract.Pool{Name: "ram", FreeBytes: sample[0] * memoryGiB,
						ReclaimableBytes: (sample[0] - sample[1]) * memoryGiB, ReserveBytes: 4 * memoryGiB}
					r.h.clock.Advance(contract.MemoryPeriod)
					synctest.Wait()
					if tc.stops && i == len(tc.trace)-1 {
						r.want("at the reserve with driver blocked", 0)
						result, ok := r.h.api.result()
						if !ok || result.Cause == nil || result.Cause.Code != contract.CauseUnifiedMemoryOverBooking ||
							!strings.Contains(result.Cause.Reason, "89.00 GiB of a 29.00 GiB booking") {
							t.Fatalf("overage result: %+v", result.Cause)
						}
					} else {
						r.want("observe the trace without a stop")
					}
				}
			})
		})
	}
}

func (failedMemory) Memory(context.Context, []contract.Process) (contract.Sample, error) {
	return contract.Sample{}, errors.New("no reading")
}

// One core fills several GiB between two readings a period apart, and then the
// kernel picks who goes.
func TestMemoryReadSoonerWhileRAMGoesFast(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	for _, c := range []struct {
		free uint64 // GiB, a period after the last
		want time.Duration
	}{
		{40, contract.MemoryPeriod},
		{36, contract.MemoryPeriod}, // enough for nine more such readings
		{12, contract.MemoryPeriod / 4},
		{12, contract.MemoryPeriod},
		{20, contract.MemoryPeriod},
	} {
		h.clock.Advance(contract.MemoryPeriod)
		h.prober.set(func(s *contract.Sample) {
			s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 64 * memoryGiB, FreeBytes: c.free * memoryGiB}}
		})
		h.w.observe(h.ctx, false)
		if wait, watching := h.w.nextMemory(); !watching || wait != c.want {
			t.Fatalf("%d GiB free: next reading in %s, want %s (watching %t)", c.free, wait, c.want, watching)
		}
	}
	h.w.mu.Lock()
	h.w.memoryWait = 0
	h.w.mu.Unlock()
	h.w.cfg.Prober = failedMemory{h.prober}
	h.w.observe(h.ctx, false)
	if wait, _ := h.w.nextMemory(); wait != contract.MemoryPeriod {
		t.Fatalf("after a failed reading the next comes in %s", wait)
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
	if term, kill, _ := p.state(); term != 0 || kill != 0 {
		t.Fatalf("stopped a launch whose command had not started: TERM=%d KILL=%d", term, kill)
	}
	p.mu.Lock()
	p.started = h.clock.Now()
	p.mu.Unlock()
	h.clock.Advance(contract.MemoryPeriod)
	h.w.observe(h.ctx, false)
	h.until(func() bool { _, kill, _ := p.state(); return kill == 1 }, false)
}

// A host read can omit RAM without failing the rest of the sample. An idle
// machine has no periodic memory-only readings to repair that report.
func TestMissingRAMAtCheckin(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		t.Run(fmt.Sprint("persistent=", persistent), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				defer h.stop()
				pools := h.prober.sample.Pools
				h.prober.sample.Pools = nil
				go h.w.sampleLoop(h.ctx)
				synctest.Wait()
				if !persistent {
					h.prober.sample.Pools = pools
				}
				h.w.cycle(h.ctx)
				synctest.Wait()
				if len(h.api.last().Sample.Pools) != 0 {
					t.Fatal("reported unmeasured RAM")
				}
				if h.prober.memoryReads != 1 {
					t.Fatalf("got %d immediate memory reads, want one", h.prober.memoryReads)
				}
				if persistent {
					if len(h.w.wake) != 0 {
						t.Fatal("missing RAM triggered another check-in")
					}
					return
				}
				select {
				case <-h.w.wake:
				default:
					t.Fatal("recovered RAM did not wake check-in")
				}
				h.w.cycle(h.ctx)
				synctest.Wait()
				if s := h.api.last().Sample; s.MemoryStale || !slices.Equal(s.Pools, pools) || h.prober.memoryReads != 1 || len(h.w.wake) != 0 {
					t.Fatalf("recovery: %+v", s)
				}
			})
		})
	}
}
