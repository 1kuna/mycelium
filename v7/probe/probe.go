// Package probe reads the machine: its inventory, live samples (memory
// pools with keep, free CPUs, disk volumes and floors, owner presence and
// each attempt's reading) and host signals (owner return, sleep and wake,
// shared-host pressure). Fake is the inventory myce dev uses on a laptop.
package probe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	goruntime "runtime"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

// Local is the prober for this machine.
func Local(cfg contract.NodeConfig) contract.Prober {
	p := &local{cfg: cfg, signals: make(chan contract.HostSignal, 16), pools: map[string]*poolHistory{}, clock: time.Now}
	p.cpu.base.busy, p.cpu.base.total, _ = readCPU() // the first sample's base
	go p.watch()
	return p
}

type local struct {
	cfg     contract.NodeConfig
	signals chan contract.HostSignal
	clock   func() time.Time // time.Now; tests step it through a reading

	mu       sync.Mutex
	inv      *contract.Inventory
	pools    map[string]*poolHistory
	cpu      cpuMeter
	lastAt   time.Time
	owner    pauses
	here     bool
	pressure bool
}

func (p *local) Signals() <-chan contract.HostSignal { return p.signals }

func (p *local) AllowSleep() { allowSleep() }

func (p *local) emit(s contract.HostSignal) {
	select {
	case p.signals <- s:
	default: // the next sample carries the same state
	}
}

// Inventory reads the machine's hardware, devices, tools and isolation.
func (p *local) Inventory(ctx context.Context) (contract.Inventory, error) {
	devices, err := devices(ctx)
	if err != nil {
		return contract.Inventory{}, err
	}
	ram, err := totalRAM()
	if err != nil {
		return contract.Inventory{}, err
	}
	inv := contract.Inventory{
		LogicalCPUs: goruntime.NumCPU(),
		RAMBytes:    ram,
		Devices:     devices,
		Chassis:     chassis(),
		Sandbox:     runtime.Sandboxes(),
		Containment: containment(p.cfg.Slice),
		Role:        p.cfg.Role,
	}
	if p.cfg.Role == "interactive" {
		inv.SliceGB, inv.SliceCores = p.cfg.SliceGB, p.cfg.SliceCores
	}
	inv.Kind = kind(devices)
	inv.Fingerprint = fingerprint(inv, osVersion())
	p.mu.Lock()
	changed := p.inv != nil && p.inv.Fingerprint != inv.Fingerprint
	p.inv = &inv
	p.mu.Unlock()
	if changed {
		p.emit(contract.SignalInventory)
	}
	return inv, nil
}

func kind(devices []contract.Device) contract.MachineKind {
	k := contract.MachineKind{OS: goruntime.GOOS, Arch: goruntime.GOARCH, Platforms: []string{"cpu"}, MemoryLayout: "discrete"}
	for _, d := range devices {
		if !slices.Contains(k.Platforms, d.Platform) {
			k.Platforms = append(k.Platforms, d.Platform)
		}
		if d.Unified {
			k.MemoryLayout = "unified"
		}
	}
	return k
}

// fingerprint changes with hardware, drivers or the OS release; a change
// resets the machine's setup estimates.
func fingerprint(inv contract.Inventory, osVer string) string {
	h := sha256.New()
	fmt.Fprintln(h, goruntime.GOOS, goruntime.GOARCH, osVer, inv.LogicalCPUs, inv.RAMBytes, inv.Chassis)
	for _, d := range inv.Devices {
		fmt.Fprintln(h, d.ID, d.Platform, d.Identity, d.Fingerprint, d.MemoryBytes, d.Unified)
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// Sample takes one live reading of the machine and its attempts.
func (p *local) Sample(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	s, err := p.Memory(ctx, attempts)
	if err != nil {
		return s, err
	}
	busy, all, err := readCPU()
	if err != nil {
		return s, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	inv := *p.inv // Memory read it
	pres := presence(p.cfg, inv.Chassis)
	interval := s.At.Sub(p.lastAt)
	if p.lastAt.IsZero() {
		interval = 0
	}
	p.lastAt = s.At
	s.FreeCPUs = float64(inv.LogicalCPUs) * p.cpu.idle(cpuTicks{busy, all})
	s.Disk = volumes([]string{p.cfg.StateRoot, p.cfg.CacheRoot})

	o := ownerSignals()
	s.Owner = pres
	s.Owner.OnExternal, s.Owner.Cool = o.ac, o.cool
	if pres.Personal {
		s.Owner.OwnerHere = p.ownerHere(o.idle, interval)
		s.Owner.Pause = p.owner.usual()
	}
	if p.cfg.Role == "interactive" {
		s.Owner.Pressure = o.pressure
		if o.pressure && !p.pressure {
			p.emit(contract.SignalPressure)
		}
		p.pressure = o.pressure
	}
	return s, nil
}

// Memory reads each attempt's footprint and the pools with keep. The free
// readings follow the footprints in the same pass, so a load can't make
// them disagree. Keep's stop time is the detection period plus how long
// this reading took: growth after one reading is seen at the next.
//
// Keep's history takes the reading as of when the footprints were read, not
// when the reading began. A footprint read can block for seconds while a
// driver serves a large allocation (12.7 s on the unified host during an
// 84 GiB load): dated at its start, the whole load landed in one detection
// period, keep's growth read about 380 GiB/s, and keep held 90 GiB of a
// 121 GiB pool for a day.
func (p *local) Memory(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	p.mu.Lock()
	inv := p.inv
	p.mu.Unlock()
	if inv == nil {
		i, err := p.Inventory(ctx)
		if err != nil {
			return contract.Sample{}, err
		}
		inv = &i
	}
	began := p.clock()
	s := contract.Sample{At: began}
	read := true // every attempt's footprint read whole this sample
	for _, a := range attempts {
		r, err := a.Reading()
		if err != nil {
			r.Clean, read = false, false
		}
		s.Attempts = append(s.Attempts, r)
	}
	now := p.clock() // when the footprints were read
	total, avail, err := hostMemory()
	if err != nil {
		return s, err
	}
	// A card the driver can't read offers no room until the inventory,
	// re-read on this signal, names its fault.
	free, err := deviceFree(ctx, inv.Devices)
	if err != nil {
		p.emit(contract.SignalInventory)
	}
	stop := contract.MemoryPeriod + p.clock().Sub(began)

	p.mu.Lock()
	defer p.mu.Unlock()
	contained := inv.Containment == "cgroup-v2" && !slices.ContainsFunc(inv.Devices, func(d contract.Device) bool { return d.Unified && d.Platform == "cuda" })
	ramCap := total
	reserve := uint64(p.cfg.ReserveGB * (1 << 30))
	if p.cfg.Role == "interactive" && p.cfg.SliceGB > 0 {
		ramCap = uint64(p.cfg.SliceGB * (1 << 30))
	}
	s.Pools = append(s.Pools, p.pool("ram", now, ramCap, avail, reserve, contained, s.Attempts, read, stop))
	if p.cfg.Role == "interactive" && p.cfg.SliceGB > 0 {
		var used uint64
		for _, r := range s.Attempts {
			used += r.Footprint["ram"]
		}
		s.Pools[0].FreeBytes = min(s.Pools[0].FreeBytes, ramCap-min(ramCap, used))
	}
	for _, d := range inv.Devices {
		if !d.Unified {
			s.Pools = append(s.Pools, cardPool(d, free[d.ID]))
		}
	}
	return s, nil
}

// cardPool is a discrete card's pool: the driver's free memory, with no
// keep. A card has no owners' part for a keep to protect: an allocation past
// the card fails inside the program that made it, and the host is unaffected
// (memory v2 5.1; a card's E is the whole card until measured). Nor can a
// burst be measured on it: the driver's free counter and the attempts'
// per-client counters disagree during a load (memory v2 R5). On the XPU host
// a model load's own 17-24 GiB step read as growth and burst and left a keep
// of 26-29 GiB on each 32 GiB card, so a whole-card job's E fell to the rest
// (0 to 14 GiB) and the job was stopped over it while loading.
func cardPool(d contract.Device, free uint64) contract.Pool {
	return contract.Pool{Name: d.ID, CapacityBytes: d.MemoryBytes, FreeBytes: min(free, d.MemoryBytes)}
}

// presence is the machine's kind and the owner's switch (MY-65, MY-72). A
// personal machine's switch is its worker itself: the menu-bar app's On
// starts the worker's launch agent and Off runs myce leave --now, so a
// running worker is a machine switched On, which lends fully.
func presence(cfg contract.NodeConfig, chassis string) contract.OwnerPresence {
	return contract.OwnerPresence{Personal: cfg.Personal || chassis == "laptop", LendingOn: true}
}

type cpuTicks struct{ busy, total uint64 }

// cpuMeter turns cumulative tick counters into the idle fraction of the
// latest measured interval.
type cpuMeter struct {
	base cpuTicks // the reading the next interval is measured from
	last float64  // idle fraction of the last measured interval
}

// idle folds in a reading. Counters that haven't advanced since the base
// measured no interval: the base stays, so the next reading spans the whole
// gap, and the last measured fraction stands. Counters that went backwards
// (a reset) start a new base.
func (m *cpuMeter) idle(now cpuTicks) float64 {
	switch {
	case m.base.total == 0 || now.total < m.base.total || now.busy < m.base.busy:
		m.base = now
	case now.total > m.base.total:
		m.last = 1 - float64(now.busy-m.base.busy)/float64(now.total-m.base.total)
		m.base = now
	}
	return m.last
}

// watch is the probe's own loop for what must not wait for the worker's
// next sample: the owner's return on a personal machine (MY-65 freezes
// within a second) and the machine waking. Sleep notices arrive from the
// platform as they happen.
func (p *local) watch() {
	sleepSoon := sleepNotices()
	awake, asleep := clocks()
	period := watchPeriod
	for {
		select {
		case <-sleepSoon:
			p.emit(contract.SignalSleepSoon)
		case <-time.After(period):
		}
		a, s := clocks()
		if (s-asleep)-(a-awake) > period {
			p.emit(contract.SignalWoke)
		}
		awake, asleep = a, s
		p.mu.Lock()
		inv := p.inv
		p.mu.Unlock()
		if inv == nil || !presence(p.cfg, inv.Chassis).Personal {
			continue
		}
		o := ownerSignals()
		p.mu.Lock()
		was := p.here
		here := p.ownerHere(o.idle, period)
		p.mu.Unlock()
		if here && !was {
			p.emit(contract.SignalOwnerReturned)
		} else if !here && was {
			p.emit(contract.SignalOwnerAway)
		}
	}
}

// watchPeriod is how often the owner's input and the clocks are read: under
// MY-65's one second to freeze, with input idle time cheap to read.
const watchPeriod = 250 * time.Millisecond

// ownerHere decides presence from input idle time against the owner's usual
// pause. Callers hold mu.
func (p *local) ownerHere(idle time.Duration, resolution time.Duration) bool {
	if idle < 0 {
		return p.here // unknown reading: no change
	}
	p.owner.observe(idle, resolution)
	p.here = idle < max(resolution, p.owner.usual())
	return p.here
}
