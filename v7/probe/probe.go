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
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

// Local is the prober for this machine.
func Local(cfg contract.NodeConfig) contract.Prober {
	p := &local{cfg: cfg, signals: make(chan contract.HostSignal, 16), pools: map[string]*poolHistory{}}
	p.cpu.busy, p.cpu.total, _ = readCPU() // the first sample's base
	go p.watch()
	return p
}

type local struct {
	cfg     contract.NodeConfig
	signals chan contract.HostSignal

	mu       sync.Mutex
	inv      *contract.Inventory
	pools    map[string]*poolHistory
	cpu      cpuTicks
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
		Tools:       pathTools(os.Getenv("PATH")),
		Sandbox:     runtime.Sandboxes(),
		Containment: containment(p.cfg.Slice),
		Role:        p.cfg.Role,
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

// pathTools lists the executables on PATH, for needs.tools.
func pathTools(path string) []string {
	var tools []string
	for _, dir := range filepath.SplitList(path) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if info, err := e.Info(); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 || e.Type()&os.ModeSymlink != 0 {
				tools = append(tools, e.Name())
			}
		}
	}
	slices.Sort(tools)
	return slices.Compact(tools)
}

// Sample takes one live reading of the machine and its attempts.
func (p *local) Sample(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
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
	now := time.Now()
	s := contract.Sample{At: now}
	for _, a := range attempts {
		r, err := a.Reading()
		if err != nil {
			r.Clean = false
		}
		s.Attempts = append(s.Attempts, r)
	}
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
	busy, all, err := readCPU()
	if err != nil {
		return s, err
	}
	pres := presence(p.cfg, inv.Chassis)

	p.mu.Lock()
	defer p.mu.Unlock()
	interval := now.Sub(p.lastAt)
	if p.lastAt.IsZero() {
		interval = 0
	}
	p.lastAt = now
	if d := (cpuTicks{busy, all}).since(p.cpu); d >= 0 {
		s.FreeCPUs = float64(inv.LogicalCPUs) * d
	}
	p.cpu = cpuTicks{busy, all}

	contained := inv.Containment == "cgroup-v2" && !slices.ContainsFunc(inv.Devices, func(d contract.Device) bool { return d.Unified && d.Platform == "cuda" })
	ramCap := total
	reserve := uint64(p.cfg.ReserveGB * (1 << 30))
	if p.cfg.Role == "interactive" && p.cfg.SliceGB > 0 {
		ramCap = uint64(p.cfg.SliceGB * (1 << 30))
	}
	s.Pools = append(s.Pools, p.pool("ram", ramCap, avail, reserve, contained, s.Attempts, interval))
	if p.cfg.Role == "interactive" && p.cfg.SliceGB > 0 {
		var used uint64
		for _, r := range s.Attempts {
			used += r.Footprint["ram"]
		}
		s.Pools[0].FreeBytes = min(s.Pools[0].FreeBytes, ramCap-min(ramCap, used))
	}
	for _, d := range inv.Devices {
		if d.Unified {
			continue
		}
		s.Pools = append(s.Pools, p.pool(d.ID, d.MemoryBytes, free[d.ID], 0, false, s.Attempts, interval))
	}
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

// presence is the owner's switch and the machine's kind (MY-65, MY-72).
func presence(cfg contract.NodeConfig, chassis string) contract.OwnerPresence {
	personal := cfg.Personal || chassis == "laptop"
	return contract.OwnerPresence{Personal: personal, LendingOn: !personal || lendingOn(cfg.StateRoot)}
}

// LendingFile is the owner's switch for a personal machine, in the state
// root: "on" lends, anything else (or no file) does not. The menu-bar app
// sets it through myce.
const LendingFile = "lending"

func lendingOn(stateRoot string) bool {
	data, err := os.ReadFile(filepath.Join(stateRoot, LendingFile))
	return err == nil && strings.TrimSpace(string(data)) == "on"
}

type cpuTicks struct{ busy, total uint64 }

// since is the idle fraction between two readings, or -1 without a base.
func (c cpuTicks) since(prev cpuTicks) float64 {
	if prev.total == 0 || c.total <= prev.total {
		return -1
	}
	return 1 - float64(c.busy-prev.busy)/float64(c.total-prev.total)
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
