package probe

import (
	"context"
	goruntime "runtime"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type fakeProcess struct {
	contract.Process
	reading contract.AttemptReading
}

func (f fakeProcess) Reading() (contract.AttemptReading, error) { return f.reading, nil }

func TestFakeInventoryAndSample(t *testing.T) {
	p := Fake(8, 32, []FakeDevice{{MemoryGB: 24}, {Platform: "fake", MemoryGB: 16, Unified: true}})
	inv, err := p.Inventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if inv.LogicalCPUs != 8 || inv.RAMBytes != 32<<30 || len(inv.Devices) != 2 || inv.Devices[0].ID != "fake:0" || inv.Devices[0].MemoryBytes != 24<<30 {
		t.Fatalf("inventory %+v", inv)
	}
	if !slices.Equal(inv.Kind.Platforms, []string{"cpu", "fake"}) || inv.Kind.MemoryLayout != "unified" || inv.Fingerprint == "" {
		t.Fatalf("kind %+v", inv.Kind)
	}
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	attempt := fakeProcess{reading: contract.AttemptReading{Ref: ref, Footprint: map[string]uint64{"ram": 2 << 30, "fake:0": 4 << 30}}}
	s, err := p.Sample(context.Background(), []contract.Process{attempt})
	if err != nil {
		t.Fatal(err)
	}
	pools := map[string]contract.Pool{}
	for _, pl := range s.Pools {
		pools[pl.Name] = pl
	}
	if len(pools) != 2 || pools["ram"].FreeBytes != 30<<30 || pools["fake:0"].FreeBytes != 20<<30 {
		t.Fatalf("pools %+v", s.Pools)
	}
	if len(s.Attempts) != 1 || s.Attempts[0].Ref != ref || !s.Owner.LendingOn {
		t.Fatalf("sample %+v", s)
	}
	fp := p.(*FakeProber)
	go fp.Emit(contract.SignalOwnerReturned, contract.OwnerPresence{Personal: true, LendingOn: true, OwnerHere: true})
	if sig := <-p.Signals(); sig != contract.SignalOwnerReturned {
		t.Fatal(sig)
	}
	if s, _ := p.Sample(context.Background(), nil); !s.Owner.OwnerHere {
		t.Fatal("owner presence not reported")
	}
}

func TestFloor(t *testing.T) {
	for _, c := range []struct{ total, want uint64 }{
		{1 << 40, 40 << 30},   // large volume: 40 GiB
		{100 << 30, 25 << 30}, // total/4
		{512 << 20, 256 << 20},
		{8 << 40, 8 << 40 / 100}, // total/100 beats 40 GiB
	} {
		if got := Floor(c.total); got != c.want {
			t.Errorf("Floor(%d) = %d, want %d", c.total, got, c.want)
		}
	}
}

// Keep is the owner reserve or the measured burst of others' use, whichever
// is larger, plus the stop term on an uncontained pool.
func TestKeep(t *testing.T) {
	var h poolHistory
	at := time.Unix(1_000_000, 0)
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	sec := time.Second
	h.observe(at, 100<<30, map[contract.AttemptRef]uint64{ref: 1 << 30}, true)
	// Free falls 10 GiB while the attempt grew 4 GiB: 6 GiB is others' burst.
	h.observe(at.Add(sec), 90<<30, map[contract.AttemptRef]uint64{ref: 5 << 30}, true)
	if got := h.keep(0, true, sec); got != 6<<30 {
		t.Fatalf("contained keep %d", got>>30)
	}
	if got := h.keep(8<<30, true, sec); got != 8<<30 {
		t.Fatalf("reserve keep %d", got>>30)
	}
	// Uncontained: plus the fastest growth (4 GiB/s) times the stop time.
	if got := h.keep(0, false, 2*sec); got != 6<<30+8<<30 {
		t.Fatalf("uncontained keep %d", got>>30)
	}
	// A day later the burst has aged out.
	h.observe(at.Add(25*time.Hour), 90<<30, map[contract.AttemptRef]uint64{}, true)
	if got := h.keep(0, true, sec); got != 0 {
		t.Fatalf("aged keep %d", got)
	}
}

// An attempt's own memory is never others' burst. On a unified host a model
// load stalled the worker's sampling; the load then showed up between two
// samples as a new attempt's first footprint, as the growth of an attempt
// let go before its tree ended, or behind a device reading that failed.
// Each was charged to the owners, and the pool's ceiling fell by the load
// for a day (82 GiB of a 121 GiB pool).
func TestKeepIsOnlyOthersUse(t *testing.T) {
	var h poolHistory
	at := time.Unix(1_000_000, 0)
	a, b := contract.AttemptRef{Job: "a", Attempt: 1}, contract.AttemptRef{Job: "b", Attempt: 1}
	sec := time.Second
	h.observe(at, 100<<30, map[contract.AttemptRef]uint64{a: 1 << 30}, true)
	// b is first sampled after loading 80 GiB: the fall is b's own.
	h.observe(at.Add(sec), 20<<30, map[contract.AttemptRef]uint64{a: 1 << 30, b: 80 << 30}, true)
	if got := h.keep(0, true, sec); got != 0 {
		t.Fatalf("new attempt counted as others' burst: keep %d GiB", got>>30)
	}
	// a is let go and leaves the sample while its tree, still ending, grew.
	h.observe(at.Add(2*sec), 10<<30, map[contract.AttemptRef]uint64{b: 80 << 30}, true)
	// b's device memory couldn't be read: its footprint misses 10 GiB.
	h.observe(at.Add(3*sec), 0, map[contract.AttemptRef]uint64{b: 70 << 30}, false)
	if got := h.keep(0, true, sec); got != 0 {
		t.Fatalf("attempt's own change counted as others' burst: keep %d GiB", got>>30)
	}
	// With every footprint read at both ends, others' use counts again: free
	// falls 6 GiB while b grows 2 GiB and a new attempt holds 1 GiB.
	c := contract.AttemptRef{Job: "c", Attempt: 1}
	h.observe(at.Add(4*sec), 10<<30, map[contract.AttemptRef]uint64{b: 80 << 30}, true)
	h.observe(at.Add(5*sec), 4<<30, map[contract.AttemptRef]uint64{b: 82 << 30, c: 1 << 30}, true)
	if got := h.keep(0, true, sec); got != 3<<30 {
		t.Fatalf("others' burst keep %d GiB, want 3", got>>30)
	}
}

// Keep stays at the owners' use through an attempt's start, model load and
// exit, however often the worker happens to read. Live on a 121 GiB unified
// host (#2928): an attempt loaded 12.4 GiB within one 1 s busy-period
// sample, and once the queue's period went back to 5 s the stop term
// multiplied that rate by the 5 s gap: keep read 65.5 GiB while the owners
// used about 4.4 GiB.
func TestKeepThroughStartLoadAndExit(t *testing.T) {
	const gib = 1 << 30
	const capacity, reserve, others = 121 * gib, 4 * gib, 4.4 * gib
	const rate = 12.4 * gib       // model-load growth, bytes per second
	took := 30 * time.Millisecond // one nvidia-smi query
	stop := contract.MemoryPeriod + took
	// The stop term for this load: the most it can grow in one stop time.
	stopTerm := uint64(rate * stop.Seconds())
	for _, c := range []struct {
		name       string
		busy, idle time.Duration // reading gaps while the load runs and after
	}{
		{"check-in period", time.Second, 5 * time.Second},
		{"detection period", stop, 5 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := &local{pools: map[string]*poolHistory{}}
			at := time.Unix(1_000_000, 0)
			ref := contract.AttemptRef{Job: "j", Attempt: 1}
			var foot, held, burst float64 // attempt footprint, memory still held after exit, owners' burst
			var worst uint64
			reading := func(listed bool, want uint64) {
				t.Helper()
				var rs []contract.AttemptReading
				if listed {
					rs = append(rs, contract.AttemptReading{Ref: ref, Footprint: map[string]uint64{"ram": uint64(foot)}})
				}
				free := uint64(capacity - others - burst - foot - held)
				pool := p.pool("ram", at, capacity, free, reserve, false, rs, true, stop)
				worst = max(worst, pool.KeepBytes)
				if pool.KeepBytes > want {
					t.Fatalf("at %s keep %.2f GiB, want at most %.2f (owners' use %.1f GiB)", at.Format("15:04:05.000"), float64(pool.KeepBytes)/gib, float64(want)/gib, (others+burst)/gib)
				}
				at = at.Add(c.busy)
			}
			idle := func(listed bool, want uint64) {
				reading(listed, want)
				at = at.Add(c.idle - c.busy)
			}
			for range 3 { // nothing running
				idle(false, reserve)
			}
			reading(true, reserve) // started: CUDA context, nothing loaded yet
			for foot < 12.4*gib {  // the model load
				foot = min(12.4*gib, foot+rate*c.busy.Seconds())
				reading(true, reserve+stopTerm)
			}
			for range 12 { // loaded and running
				idle(true, reserve+stopTerm)
			}
			burst = 6 * gib // an owner's real burst counts
			idle(true, 6*gib+stopTerm)
			burst = 0
			// Exit: the attempt leaves the sample before the driver frees
			// its memory, then the memory comes back.
			held, foot = foot, 0
			idle(false, 6*gib+stopTerm)
			held = 0
			for range 12 {
				idle(false, 6*gib+stopTerm)
			}
			if worst < 6*gib {
				t.Fatalf("the owner's 6 GiB burst never counted: keep at most %.2f GiB", float64(worst)/gib)
			}
		})
	}
}

// A footprint read can block while a driver serves a large allocation.
// Live on the unified host (#2928, round 4): one reading took 12.7 s during
// an 84 GiB load. Dated at its start, the load landed in one detection
// period: growth read about 380 GiB/s and keep held 90 GiB of the 121 GiB
// pool afterwards. Dated when its footprints were read, the growth is the
// load over the time it took.
func TestKeepDatesReadingWhenFootprintsRead(t *testing.T) {
	const gib = 1 << 30
	at := time.Unix(1_000_000, 0)
	p := &local{pools: map[string]*poolHistory{}, inv: &contract.Inventory{Containment: "none"}, clock: func() time.Time { return at }}
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	foot, took := uint64(10*gib), time.Duration(0)
	attempt := steppedProcess{read: func() contract.AttemptReading {
		at = at.Add(took)
		return contract.AttemptReading{Ref: ref, Footprint: map[string]uint64{"ram": foot}, Clean: true}
	}}
	keep := func() uint64 {
		t.Helper()
		s, err := p.Memory(context.Background(), []contract.Process{attempt})
		if err != nil {
			t.Fatal(err)
		}
		at = at.Add(contract.MemoryPeriod)
		return s.Pools[0].KeepBytes
	}
	keep()
	foot, took = 84*gib, 12700*time.Millisecond // the blocked reading
	keep()
	took = 0
	// Steady at 84 GiB. The rate is 74 GiB over about 12.9 s, so the stop
	// term is about 1.1 GiB; the host's own memory moves a little between
	// readings, which the burst may hold.
	if got := keep(); got > 2*gib {
		t.Fatalf("keep %.1f GiB after a 74 GiB load read over 12.7 s", float64(got)/gib)
	}
}

// A discrete card keeps nothing: an allocation past it fails inside the job
// and the host is unaffected, and the driver's free counter can't separate
// another owner from a load. Live on the XPU host, a model load's own step
// left a keep of 26-29 GiB on each 32 GiB card, and a whole-card job's E
// fell to what was left.
func TestCardPoolKeepsNothing(t *testing.T) {
	const gib = 1 << 30
	at := time.Unix(1_000_000, 0)
	card := contract.Device{ID: "card:0", Platform: "fake", MemoryBytes: 32 * gib}
	p := &local{pools: map[string]*poolHistory{}, inv: &contract.Inventory{Containment: "cgroup-v2", Devices: []contract.Device{card}}, clock: func() time.Time { return at }}
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	for _, f := range []uint64{0, 24 * gib, 24 * gib} { // a 24 GiB step within one detection period
		attempt := fakeProcess{reading: contract.AttemptReading{Ref: ref, Footprint: map[string]uint64{"ram": gib, "card:0": f}, Clean: true}}
		s, err := p.Memory(context.Background(), []contract.Process{attempt})
		if err != nil {
			t.Fatal(err)
		}
		if pool := s.Pools[1]; pool.Name != "card:0" || pool.KeepBytes != 0 {
			t.Fatalf("card pool %+v after a %d GiB footprint", pool, f/gib)
		}
		at = at.Add(contract.MemoryPeriod)
	}
}

type steppedProcess struct {
	contract.Process
	read func() contract.AttemptReading
}

func (s steppedProcess) Reading() (contract.AttemptReading, error) { return s.read(), nil }

func TestUsualPause(t *testing.T) {
	var p pauses
	res := 250 * time.Millisecond
	for _, pause := range []time.Duration{2, 3, 4, 5, 6, 7, 8, 9, 10, 60} {
		for idle := time.Duration(0); idle <= pause*time.Second; idle += time.Second {
			p.observe(idle, res)
		}
		p.observe(0, res) // input resumes
	}
	if got := p.usual(); got != 60*time.Second {
		t.Fatalf("usual %v", got)
	}
	if (&pauses{}).usual() != 0 {
		t.Fatal("no history must give no pause")
	}
}

// The local prober reads this machine.
func TestLocalReadsThisMachine(t *testing.T) {
	root := t.TempDir()
	p := Local(contract.NodeConfig{StateRoot: root, CacheRoot: root})
	inv, err := p.Inventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if inv.RAMBytes == 0 || inv.LogicalCPUs == 0 || inv.Kind.OS != goruntime.GOOS || inv.Kind.Platforms[0] != "cpu" || inv.Fingerprint == "" {
		t.Fatalf("inventory %+v", inv)
	}
	if goruntime.GOOS == "darwin" && goruntime.GOARCH == "arm64" {
		if len(inv.Devices) != 1 || inv.Devices[0].Platform != "metal" || !inv.Devices[0].Unified || inv.Devices[0].MemoryBytes != inv.RAMBytes {
			t.Fatalf("metal devices %+v", inv.Devices)
		}
	}
	p.Sample(context.Background(), nil)
	base := p.(*local).cpu.base
	time.Sleep(50 * time.Millisecond)
	s, err := p.Sample(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	// The CPU counters measure a sub-second interval: the meter took a new
	// base instead of standing on the last reading.
	if got := p.(*local).cpu.base; got.total <= base.total {
		t.Fatalf("CPU counters did not advance in 50ms: %+v then %+v", base, got)
	}
	if len(s.Pools) == 0 || s.Pools[0].Name != "ram" || s.Pools[0].CapacityBytes != inv.RAMBytes || s.Pools[0].FreeBytes == 0 {
		t.Fatalf("pools %+v", s.Pools)
	}
	if len(s.Disk) != 1 || s.Disk[0].FreeBytes == 0 || len(s.Disk[0].Roots) != 2 {
		t.Fatalf("disk %+v", s.Disk)
	}
	if s.FreeCPUs < 0 || s.FreeCPUs > float64(inv.LogicalCPUs) { // a saturated host reports 0
		t.Fatalf("free CPUs %v", s.FreeCPUs)
	}
}

// Counters that haven't advanced measure nothing: the last reading stands
// and the next interval spans the gap, instead of reporting no free CPUs.
func TestCPUMeterKeepsLastReadingAcrossUnchangedCounters(t *testing.T) {
	m := cpuMeter{base: cpuTicks{busy: 100, total: 1000}}
	if got := m.idle(cpuTicks{busy: 150, total: 1100}); got != 0.5 {
		t.Fatalf("first interval %v", got)
	}
	if got := m.idle(cpuTicks{busy: 150, total: 1100}); got != 0.5 {
		t.Fatalf("unchanged counters gave %v, want the last reading", got)
	}
	if got := m.idle(cpuTicks{busy: 175, total: 1200}); got != 0.75 {
		t.Fatalf("next interval %v", got)
	}
	if got := m.idle(cpuTicks{busy: 5, total: 10}); got != 0.75 || m.base.total != 10 {
		t.Fatalf("reset: %v base %+v", got, m.base)
	}
}

// An interactive host reports its slice with its inventory, so the queue
// keeps the CPU cap the cutover imported once the worker checks in.
func TestInteractiveInventoryReportsItsSlice(t *testing.T) {
	inv, err := Local(contract.NodeConfig{Role: "interactive", SliceGB: 6, SliceCores: 3}).Inventory(context.Background())
	if err != nil || inv.Role != "interactive" || inv.SliceGB != 6 || inv.SliceCores != 3 {
		t.Fatalf("inventory role %q slice %v GB %v cores: %v", inv.Role, inv.SliceGB, inv.SliceCores, err)
	}
}
