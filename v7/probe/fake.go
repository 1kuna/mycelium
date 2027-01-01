package probe

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

// FakeDevice is one fake card for myce dev.
type FakeDevice struct {
	Platform string
	MemoryGB float64
	Unified  bool
}

// FakeProber is the inventory myce dev uses on a laptop with no GPU: fake
// devices and memory, with the attempts' real readings, so the real runner
// and the real worker run real commands against it.
type FakeProber struct {
	inv     contract.Inventory
	signals chan contract.HostSignal

	mu    sync.Mutex
	owner contract.OwnerPresence
}

// Fake returns a FakeProber as a contract.Prober.
func Fake(cpus int, ramGB float64, devices []FakeDevice) contract.Prober {
	runtime.AwaitSandbox() // it is read only here
	inv := contract.Inventory{
		LogicalCPUs: cpus,
		RAMBytes:    uint64(ramGB * (1 << 30)),
		Chassis:     "server",
		Sandbox:     runtime.Sandboxes(),
		Containment: "none",
	}
	for i, d := range devices {
		platform := d.Platform
		if platform == "" {
			platform = "fake"
		}
		inv.Devices = append(inv.Devices, contract.Device{
			ID: platform + ":" + strconv.Itoa(i), Platform: platform, Selector: strconv.Itoa(i),
			Identity: fmt.Sprintf("fake-%d", i), Fingerprint: "fake", MemoryBytes: uint64(d.MemoryGB * (1 << 30)), Unified: d.Unified,
		})
	}
	inv.Kind = kind(inv.Devices)
	inv.Fingerprint = fingerprint(inv, "fake")
	return &FakeProber{inv: inv, signals: make(chan contract.HostSignal, 16), owner: contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true}}
}

func (f *FakeProber) Inventory(context.Context) (contract.Inventory, error) { return f.inv, nil }

func (f *FakeProber) Signals() <-chan contract.HostSignal { return f.signals }

func (f *FakeProber) AllowSleep() {}

func (f *FakeProber) DropCache(context.Context) error { return nil }

// Sample is Memory: the worker reads only its attempts and pools from it.
func (f *FakeProber) Sample(ctx context.Context, attempts []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	s, err := f.Memory(ctx, attempts)
	if err == nil {
		memory(s)
	}
	return s, err
}

// Memory reports the fake pools less the attempts' real footprints.
func (f *FakeProber) Memory(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	s := contract.Sample{At: time.Now(), FreeCPUs: float64(f.inv.LogicalCPUs)}
	used := map[string]uint64{}
	s.Attempts = runtime.Readings(ctx, attempts)
	for i, r := range s.Attempts {
		// Readings preserves attempt order. Before the command starts, its
		// grant covers supervisor RAM that cannot get footprint credit.
		ignoreRAM := false
		if r.Incomplete && r.Footprint["ram"] != 0 {
			_, started := attempts[i].Started()
			ignoreRAM = !started
		}
		for pool, b := range r.Footprint {
			if pool == "ram" && ignoreRAM {
				continue
			}
			used[pool] += b
		}
	}
	free := func(capacity uint64, pool string) uint64 { return capacity - min(capacity, used[pool]) }
	s.Pools = append(s.Pools, contract.Pool{Name: "ram", CapacityBytes: f.inv.RAMBytes, FreeBytes: free(f.inv.RAMBytes, "ram")})
	for _, d := range f.inv.Devices {
		if !d.Unified {
			s.Pools = append(s.Pools, contract.Pool{Name: d.ID, CapacityBytes: d.MemoryBytes, FreeBytes: free(d.MemoryBytes, d.ID)})
		}
	}
	const disk = 1 << 40
	s.Disk = []contract.DiskVolume{{ID: "fake", TotalBytes: disk, FreeBytes: disk, RoomBytes: disk, LentBytes: disk}}
	f.mu.Lock()
	s.Owner = f.owner
	f.mu.Unlock()
	return s, nil
}

// Emit sets the fake owner's presence and sends a host signal, for dev and
// scenario tests of owner return, sleep and pressure.
func (f *FakeProber) Emit(sig contract.HostSignal, owner contract.OwnerPresence) {
	f.mu.Lock()
	f.owner = owner
	f.mu.Unlock()
	f.signals <- sig
}
