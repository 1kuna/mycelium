package probe

import (
	"context"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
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
	s, err := p.Sample(context.Background(), []contract.Process{attempt}, func(contract.Sample) {})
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
	if s, _ := p.Sample(context.Background(), nil, func(contract.Sample) {}); !s.Owner.OwnerHere {
		t.Fatal("owner presence not reported")
	}
}

func TestVolumeRoles(t *testing.T) {
	state, cache := t.TempDir(), t.TempDir()
	for _, tc := range []struct {
		state, cache         string
		wantState, wantCache bool
	}{
		{state, cache, true, true},
		{state, "", true, false},
		{"", cache, false, true},
	} {
		got := volumes(tc.state, tc.cache)
		if len(got) != 1 || got[0].StateRoot != tc.wantState || got[0].CacheRoot != tc.wantCache {
			t.Fatalf("volume roles %+v, want state=%t cache=%t", got, tc.wantState, tc.wantCache)
		}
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

// One Linux worker restarted on the same kernel, driver and cards, and read
// 4 kB less memory. Its new fingerprint voided every extension check.
func TestRestartKeepsTheFingerprint(t *testing.T) {
	root := t.TempDir()
	read := func(kb uint64, driver string, cards int) string {
		inv := contract.Inventory{LogicalCPUs: 16, RAMBytes: kb << 10, Chassis: "desktop"}
		for i := range cards {
			inv.Devices = append(inv.Devices, contract.Device{ID: "cuda:" + strconv.Itoa(i), Platform: "cuda", Identity: strconv.Itoa(i),
				Fingerprint: "gpu driver " + driver, MemoryBytes: kb << 10, Unified: true})
		}
		return keptFingerprint(root, inv, "7.0.0-44")
	}
	first := read(65702936, "1", 2)
	missing := read(65702932, "1", 1) // a card can come up after the worker
	updated := read(65702932, "2", 2)
	if missing == first || updated == first || updated == missing {
		t.Fatal("a missing card or a new driver kept the fingerprint")
	}
	if again := read(65702932, "1", 2); again != first {
		t.Fatalf("after a restart: %s, want %s", again, first)
	}
	if err := os.WriteFile(filepath.Join(root, fingerprintsFile), []byte("torn"), 0o600); err != nil {
		t.Fatal(err)
	}
	if torn := read(65702932, "1", 2); torn == "" || read(65702928, "1", 2) != torn {
		t.Fatal("an unreadable record was not replaced")
	}
}

func TestDamagedFingerprintReceiptDoesNotReusePartialData(t *testing.T) {
	root := t.TempDir()
	inv := contract.Inventory{LogicalCPUs: 4, RAMBytes: 8 << 30}
	want := fingerprint(inv, "test")
	keyInventory := inv
	keyInventory.RAMBytes = 0
	key := fingerprint(keyInventory, "test")
	path := filepath.Join(root, fingerprintsFile)
	receipt := `{"` + key + `":"0123456789abcdef","another-key":false}`
	if err := os.WriteFile(path, []byte(receipt), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := keptFingerprint(root, inv, "test"); got != want {
		t.Fatalf("fingerprint = %q, want %q", got, want)
	}
	inv.RAMBytes--
	if got := keptFingerprint(root, inv, "test"); got != want {
		t.Fatalf("recovered fingerprint = %q, want %q", got, want)
	}
}

// The local prober reads this machine.
func TestLocalReadsThisMachine(t *testing.T) {
	root := t.TempDir()
	p := Local(contract.NodeConfig{StateRoot: root, CacheRoot: root})
	t.Cleanup(p.Close)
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
	p.Sample(context.Background(), nil, func(contract.Sample) {})
	base := p.cpu.base
	time.Sleep(cpuInterval)
	s, err := p.Sample(context.Background(), nil, func(contract.Sample) {})
	if err != nil {
		t.Fatal(err)
	}
	// The CPU counters measure a full interval: the meter took a new
	// base instead of standing on the last reading.
	if got := p.cpu.base; got.total <= base.total {
		t.Fatalf("CPU counters did not advance in %v: %+v then %+v", cpuInterval, base, got)
	}
	if !s.CPUTo.Equal(s.At) {
		t.Fatalf("CPU interval must end at its sample timestamp: %v versus %v", s.CPUTo, s.At)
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

// Counters that haven't advanced, or only for a few milliseconds, measure
// nothing: the last reading stands and the next interval spans the gap. A
// grant asks for a report at once, and one tick of noise took it back.
func TestCPUMeterKeepsLastReadingUntilAnIntervalMeasures(t *testing.T) {
	at := time.Now()
	m := cpuMeter{base: cpuTicks{busy: 100, total: 1000}, at: at}
	for _, c := range []struct {
		name string
		now  cpuTicks
		at   time.Duration
		want float64
	}{
		{"first interval", cpuTicks{busy: 150, total: 1100}, time.Second, 0.5},
		{"unchanged counters", cpuTicks{busy: 150, total: 1100}, 2 * time.Second, 0.5},
		{"one tick, all of it busy", cpuTicks{busy: 151, total: 1101}, time.Second + 9*time.Millisecond, 0.5},
		{"next interval", cpuTicks{busy: 175, total: 1200}, 2 * time.Second, 0.75},
		{"reset", cpuTicks{busy: 5, total: 10}, 3 * time.Second, 0.75},
	} {
		if got := m.idle(c.now, at.Add(c.at)); got != c.want {
			t.Fatalf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	if m.from != at.Add(time.Second) || m.to != at.Add(2*time.Second) {
		t.Fatalf("the last measured interval is %v to %v", m.from.Sub(at), m.to.Sub(at))
	}
	if m.base.total != 10 {
		t.Fatalf("a reset kept its old base: %+v", m.base)
	}
}

// An interactive host reports its slice with its inventory, so the queue
// keeps the CPU cap the cutover imported once the worker checks in.
func TestInteractiveInventoryReportsItsSlice(t *testing.T) {
	probe := Local(contract.NodeConfig{Role: "interactive", SliceGB: 6, SliceCores: 3})
	t.Cleanup(probe.Close)
	inv, err := probe.Inventory(context.Background())
	if err != nil || inv.Role != "interactive" || inv.SliceGB != 6 || inv.SliceCores != 3 {
		t.Fatalf("inventory role %q slice %v GB %v cores: %v", inv.Role, inv.SliceGB, inv.SliceCores, err)
	}
	if inv.RetainsData(0) || !inv.KeepsEnvironments() {
		t.Fatalf("interactive host keeps job files %t, environments %t", inv.RetainsData(0), inv.KeepsEnvironments())
	}
	s, err := probe.Memory(t.Context(), nil)
	if err != nil || len(s.Pools) == 0 || s.Pools[0].CapacityBytes != inv.RAMBytes || s.Pools[0].SliceBytes != 6<<30 {
		t.Fatalf("physical pool and slice: %+v %v", s.Pools, err)
	}
}

func TestLocalProbeClosesSignalStream(t *testing.T) {
	p := Local(contract.NodeConfig{})
	closer, ok := any(p).(interface{ Close() })
	if !ok {
		t.Fatal("local probe has no way to stop its watcher")
	}
	closer.Close()
	closer.Close()
	for range p.Signals() {
		// Signals sent before close may still be buffered.
	}
}
