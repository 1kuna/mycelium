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
	h.observe(at, 100<<30, map[contract.AttemptRef]uint64{ref: 1 << 30}, true, sec)
	// Free falls 10 GiB while the attempt grew 4 GiB: 6 GiB is others' burst.
	h.observe(at.Add(sec), 90<<30, map[contract.AttemptRef]uint64{ref: 5 << 30}, true, sec)
	if got := h.keep(0, true, sec); got != 6<<30 {
		t.Fatalf("contained keep %d", got>>30)
	}
	if got := h.keep(8<<30, true, sec); got != 8<<30 {
		t.Fatalf("reserve keep %d", got>>30)
	}
	// Uncontained: plus the fastest growth (4 GiB/s) times the interval.
	if got := h.keep(0, false, 2*sec); got != 6<<30+8<<30 {
		t.Fatalf("uncontained keep %d", got>>30)
	}
	// A day later the burst has aged out.
	h.observe(at.Add(25*time.Hour), 90<<30, map[contract.AttemptRef]uint64{}, true, sec)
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
	h.observe(at, 100<<30, map[contract.AttemptRef]uint64{a: 1 << 30}, true, sec)
	// b is first sampled after loading 80 GiB: the fall is b's own.
	h.observe(at.Add(sec), 20<<30, map[contract.AttemptRef]uint64{a: 1 << 30, b: 80 << 30}, true, sec)
	if got := h.keep(0, true, sec); got != 0 {
		t.Fatalf("new attempt counted as others' burst: keep %d GiB", got>>30)
	}
	// a is let go and leaves the sample while its tree, still ending, grew.
	h.observe(at.Add(2*sec), 10<<30, map[contract.AttemptRef]uint64{b: 80 << 30}, true, sec)
	// b's device memory couldn't be read: its footprint misses 10 GiB.
	h.observe(at.Add(3*sec), 0, map[contract.AttemptRef]uint64{b: 70 << 30}, false, sec)
	if got := h.keep(0, true, sec); got != 0 {
		t.Fatalf("attempt's own change counted as others' burst: keep %d GiB", got>>30)
	}
	// With every footprint read at both ends, others' use counts again: free
	// falls 6 GiB while b grows 2 GiB and a new attempt holds 1 GiB.
	c := contract.AttemptRef{Job: "c", Attempt: 1}
	h.observe(at.Add(4*sec), 10<<30, map[contract.AttemptRef]uint64{b: 80 << 30}, true, sec)
	h.observe(at.Add(5*sec), 4<<30, map[contract.AttemptRef]uint64{b: 82 << 30, c: 1 << 30}, true, sec)
	if got := h.keep(0, true, sec); got != 3<<30 {
		t.Fatalf("others' burst keep %d GiB, want 3", got>>30)
	}
}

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
