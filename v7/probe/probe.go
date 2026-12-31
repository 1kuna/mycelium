// Package probe reads the machine: its inventory, live samples (memory
// pools, free CPUs, disk volumes and floors, owner presence and
// each attempt's reading) and host signals (owner return, sleep and wake,
// shared-host pressure). Fake is the inventory myce dev uses on a laptop.
package probe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"sync"
	"time"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/runtime"
)

// Local is the prober for this machine. The caller closes it when done.
func Local(cfg contract.NodeConfig) *local {
	ctx, stop := context.WithCancel(context.Background())
	p := &local{cfg: cfg, signals: make(chan contract.HostSignal, 16), pressure: openPressure(),
		stop: stop, done: make(chan struct{})}
	if source, err := localCPU(cfg.Slice); err == nil {
		p.cpu.source = source
		p.cpu.base.busy, p.cpu.base.total, _ = source.ticks() // the first sample's base
	}
	go p.watch(ctx)
	return p
}

type local struct {
	cfg     contract.NodeConfig
	signals chan contract.HostSignal
	stop    context.CancelFunc
	done    chan struct{}

	mu       sync.Mutex
	closed   bool
	inv      *contract.Inventory
	cpu      cpuMeter
	lastAt   time.Time
	owner    pauses
	here     bool
	pressure pressureReading
}

func (p *local) Signals() <-chan contract.HostSignal { return p.signals }

func (p *local) AllowSleep() { allowSleep() }

// Close stops this probe's watcher and releases its pressure reader.
func (p *local) Close() {
	p.stop()
	<-p.done
}

func (p *local) emit(s contract.HostSignal) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	select {
	case p.signals <- s:
	default: // the next sample carries the same state
	}
}

// CurrentInventory takes one local reading without starting a watcher.
// stateRoot is the installed worker's, whose fingerprint it reports.
func CurrentInventory(ctx context.Context, stateRoot string) (contract.Inventory, error) {
	return InventoryFor(ctx, contract.NodeConfig{StateRoot: stateRoot})
}

// InventoryFor takes one reading using the supplied worker configuration.
func InventoryFor(ctx context.Context, cfg contract.NodeConfig) (contract.Inventory, error) {
	return (&local{cfg: cfg}).Inventory(ctx)
}

// Inventory reads the machine's hardware, devices, tools and isolation.
func (p *local) Inventory(ctx context.Context) (contract.Inventory, error) {
	ram, err := jobRAM(p.cfg.Slice)
	if err != nil {
		return contract.Inventory{}, err
	}
	cpu, err := localCPU(p.cfg.Slice)
	if err != nil {
		return contract.Inventory{}, err
	}
	devices, err := devices(ctx, ram)
	if err != nil {
		return contract.Inventory{}, err
	}
	inv := contract.Inventory{
		LogicalCPUs: cpu.cores,
		RAMBytes:    ram,
		Devices:     devices,
		Chassis:     chassis(),
		Personal:    p.cfg.Personal,
		Sandbox:     runtime.Sandboxes(),
		Containment: containment(p.cfg.Slice),
		Role:        p.cfg.Role,
		StorageRole: p.cfg.StorageRole,
		OOMD:        OOMD(ctx),
	}
	if p.cfg.Role == "interactive" {
		if inv.StorageRole == contract.StorageMachine {
			inv.StorageRole = "" // it keeps no files
		}
		inv.SliceGB, inv.SliceCores = p.cfg.SliceGB, p.cfg.SliceCores
	}
	inv.Kind = kind(devices)
	if inv.Kind.OS == "darwin" && inv.Kind.Arch == "arm64" && slices.Contains(inv.Kind.Platforms, "metal") {
		inv.Forms, inv.FormVersion = []string{contract.FormCUDAOnMetal}, anygpu.Version()
	}
	inv.Fingerprint = keptFingerprint(p.cfg.StateRoot, inv, osVersion())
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

const fingerprintsFile = "fingerprints.json"

// keptFingerprint is the fingerprint this machine first got with its present
// processor, cards, drivers and OS release. Linux reports the memory its
// kernel left over at boot, so a restart alone can change the reading by a
// few kB. That must not void the machine's extension checks, serving
// qualifications and setup estimates.
func keptFingerprint(stateRoot string, inv contract.Inventory, osVer string) string {
	now := fingerprint(inv, osVer)
	if stateRoot == "" {
		return now
	}
	inv.RAMBytes, inv.Devices = 0, slices.Clone(inv.Devices)
	for i := range inv.Devices {
		inv.Devices[i].MemoryBytes = 0 // unified memory is the same reading
	}
	same := fingerprint(inv, osVer)
	path := filepath.Join(stateRoot, fingerprintsFile)
	kept := map[string]string{}
	if b, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(b, &kept); err != nil {
			log.Printf("probe: decode %s: %v", path, err)
			kept = nil
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		log.Printf("probe: read %s: %v", path, err)
		return now
	}
	if first := kept[same]; first != "" {
		return first
	}
	if kept == nil {
		kept = map[string]string{}
	}
	kept[same] = now
	b, _ := json.Marshal(kept)
	if err := localfs.WriteDurable(path, b); err != nil {
		log.Printf("probe: keep this machine's fingerprint: %v", err)
	}
	return now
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
func (p *local) Sample(ctx context.Context, attempts []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	source, err := localCPU(p.cfg.Slice)
	if err != nil {
		return contract.Sample{}, err
	}
	return p.sample(ctx, attempts, memory, source, source.ticks)
}

func (p *local) sample(ctx context.Context, attempts []contract.Process, memory func(contract.Sample), source cpuSource, cpu func() (uint64, uint64, error)) (contract.Sample, error) {
	s, err := p.Memory(ctx, attempts)
	if err != nil {
		return s, err
	}
	memory(s)
	busy, all, cpuErr := cpu()
	if cpuErr != nil {
		log.Printf("probe: CPU reading: %v", cpuErr)
	}
	p.mu.Lock()
	inv := *p.inv // Memory read it
	p.mu.Unlock()
	if source.cores != 0 && source.cores != inv.LogicalCPUs {
		p.emit(contract.SignalInventory)
	}
	pres := presence(p.cfg, inv.Chassis)
	if pres.Personal {
		s.LocalProcesses = ownerProcesses(ctx, attempts)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	interval := s.At.Sub(p.lastAt)
	if p.lastAt.IsZero() {
		interval = 0
	}
	p.lastAt = s.At
	if source != p.cpu.source {
		p.cpu = cpuMeter{source: source}
	}
	idle := p.cpu.last
	if cpuErr == nil {
		idle = p.cpu.idle(cpuTicks{busy, all}, s.At)
	}
	cores := inv.LogicalCPUs
	if source.cores > 0 {
		cores = min(cores, source.cores)
	}
	s.FreeCPUs = source.room(cores) * idle
	s.CPUFrom, s.CPUTo = p.cpu.from, p.cpu.to
	if !s.CPUTo.IsZero() {
		s.CPU = &contract.CPUReading{At: s.CPUTo, Idle: s.FreeCPUs}
	}
	s.DiskBytes = diskBytes()
	s.Disk = volumes(p.cfg.StateRoot, p.cfg.CacheRoot)
	state, cache := false, false
	for _, v := range s.Disk {
		state = state || v.StateRoot
		cache = cache || v.CacheRoot
	}
	s.DiskStale = p.cfg.StateRoot != "" && !state || p.cfg.CacheRoot != "" && !cache

	o := ownerSignals(ctx)
	s.Owner = pres
	s.Owner.OnExternal, s.Owner.Cool = o.ac, o.cool
	if pres.Personal {
		s.Owner.OwnerHere = p.ownerHere(o.idle, interval)
		s.Owner.Pause = p.owner.usual()
	}
	return s, nil
}

const exitCPUInterval = 200 * time.Millisecond

// CPUAfterExit reads only CPU counters. Its baseline is taken after the
// exit, so disk, memory and older busy intervals cannot delay this reading.

func (p *local) CPUAfterExit(ctx context.Context) (contract.CPUInterval, error) {
	source, err := localCPU(p.cfg.Slice)
	if err != nil {
		return contract.CPUInterval{}, err
	}
	reading, err := cpuAfterExit(ctx, source.ticks, contract.SystemClock{}, source.group != "")
	if err != nil || reading.At.IsZero() {
		return reading, err
	}
	if now, err := localCPU(p.cfg.Slice); err != nil || source != now {
		return contract.CPUInterval{}, nil // the interval straddled a capacity change
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inv != nil && p.inv.LogicalCPUs > 0 {
		cores := p.inv.LogicalCPUs
		reading.IdleFraction *= source.room(min(cores, source.cores)) / float64(cores)
	}
	return reading, err
}

func cpuAfterExit(ctx context.Context, read func() (uint64, uint64, error), clock contract.Clock, scoped bool) (contract.CPUInterval, error) {
	busy, total, err := read()
	if err != nil {
		return contract.CPUInterval{}, err
	}
	select {
	case <-ctx.Done():
		return contract.CPUInterval{}, ctx.Err()
	case <-clock.After(exitCPUInterval):
	}
	nextBusy, nextTotal, err := read()
	if err != nil {
		return contract.CPUInterval{}, err
	}
	if nextTotal <= total || nextBusy < busy || !scoped && nextBusy-busy > nextTotal-total {
		return contract.CPUInterval{}, nil
	}
	return contract.CPUInterval{At: clock.Now(), IdleFraction: 1 - float64(min(nextBusy-busy, nextTotal-total))/float64(nextTotal-total)}, nil
}

// Memory reads the attempts' paired footprints and the raw pool readings.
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
	s := contract.Sample{At: time.Now(), Attempts: runtime.Readings(ctx, attempts)}
	s.At = time.Now() // no later than the reading, which what ended before it must show in
	if ram, scope, err := scopedMemory(p.cfg.Slice); err == nil {
		if (ram.CapacityBytes != 0 || scope != "") && ram.CapacityBytes != inv.RAMBytes {
			p.emit(contract.SignalInventory)
		}
		ram.Name = "ram"
		ram.ReserveBytes = uint64(p.cfg.ReserveGB * (1 << 30))
		if p.cfg.Role == "interactive" && p.cfg.SliceGB > 0 {
			ram.SliceBytes = uint64(p.cfg.SliceGB * (1 << 30))
		}
		unifiedCUDA := slices.ContainsFunc(inv.Devices, contract.Device.UnifiedCUDA)
		if !unifiedCUDA {
			ram.ReclaimableBytes, ram.ReleasableBytes, ram.CacheAdvice = 0, 0, ""
		}
		p.mu.Lock()
		p.pressure.use(scope)
		ram.OSWarning = p.pressure.read(s.At)
		p.mu.Unlock()
		// A Linux stall means a task waited for memory, often to reclaim file
		// cache while most RAM stays available, or that one cgroup is at its
		// own limit, so it says nothing about room. A macOS warning is a
		// sustained level.
		ram.Pressure = ram.OSWarning && goruntime.GOOS != "linux"
		// Installed memory does not change while the worker runs. When this
		// reading lost the total, the inventory's still applies, so measured
		// low memory keeps protecting the machine.
		if ram.CapacityBytes == 0 && scope == "" {
			ram.CapacityBytes = inv.RAMBytes
		}
		s.Pools = append(s.Pools, ram)
	}
	// A missing reading is different from a measured zero. Omit the pool
	// until the driver answers or a refreshed inventory marks its fault.
	free, err := deviceFree(ctx, inv.Devices)
	if err != nil {
		p.emit(contract.SignalInventory)
	}
	for _, d := range inv.Devices {
		if bytes, ok := free[d.ID]; ok && !d.Unified && d.Fault == "" {
			s.Pools = append(s.Pools, contract.Pool{Name: d.ID, CapacityBytes: d.MemoryBytes, FreeBytes: bytes})
		}
	}
	return s, nil
}

// presence is the machine's kind and the owner's switch. A
// personal machine's switch is its worker itself: the menu-bar app's On
// starts the worker's launch agent and Off runs myce leave --now, so a
// running worker is a machine switched On, which lends fully.
func presence(cfg contract.NodeConfig, chassis string) contract.OwnerPresence {
	return contract.OwnerPresence{Personal: cfg.Personal || chassis == "laptop", LendingOn: true}
}

type cpuSource struct {
	cores     int
	group     string
	cpus      string
	bandwidth float64
}

func (s cpuSource) room(cores int) float64 {
	if s.bandwidth > 0 {
		return min(float64(cores), s.bandwidth)
	}
	return float64(cores)
}

type cpuTicks struct{ busy, total uint64 }

// cpuInterval is the shortest stretch a reading of the processors may cover.
// Counters move once every 10 ms on each core, and a queue that has just
// granted work asks for a report at once. A reading over those few
// milliseconds is chance: on a steady machine it swung by half its cores, and
// each swing took the grant back and asked again, over a thousand times for
// one job. Half a second is fifty ticks of every core, and short enough that
// each of a busy worker's reports, one a second, brings a new reading.
const cpuInterval = 500 * time.Millisecond

// cpuMeter turns cumulative tick counters into the idle fraction of the
// latest measured interval.
type cpuMeter struct {
	source cpuSource
	base   cpuTicks  // the reading the next interval is measured from
	at     time.Time // when base was read
	last   float64   // idle fraction of the last measured interval

	from, to time.Time // that interval
}

// idle folds in a reading. Until an interval is long enough to measure, the
// base stays, so the next reading spans the whole gap, and the last measured
// fraction stands. Counters that went backwards (a reset) start a new base.
func (m *cpuMeter) idle(now cpuTicks, at time.Time) float64 {
	switch {
	case m.base.total == 0 || now.total < m.base.total || now.busy < m.base.busy:
		m.base, m.at = now, at
	case now.total > m.base.total && (at.Sub(m.at) >= cpuInterval || at.Before(m.at)):
		m.last = 1 - float64(now.busy-m.base.busy)/float64(now.total-m.base.total)
		if m.source.group != "" {
			m.last = max(0, m.last) // a group can spend several periods' quota early
		}
		m.from, m.to = m.at, at
		m.base, m.at = now, at
	}
	return m.last
}

// watch is the probe's own loop for what must not wait for the worker's
// next sample: the owner's return on a personal machine (work freezes
// within a second) and the machine waking. Sleep notices arrive from the
// platform as they happen.
func (p *local) watch(ctx context.Context) {
	defer close(p.done)
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.pressure.close()
		p.closed = true
		close(p.signals)
	}()
	sleepSoon := sleepNotices()
	awake, asleep := clocks()
	period := watchPeriod
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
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
		o := ownerSignals(ctx)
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
// one second to freeze, with input idle time cheap to read.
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

// pauses learns the owner's usual pause between bursts of input: each time
// input resumes, the idle time it ended is one pause. The usual pause is the
// 90th percentile of the last 64.
type pauses struct {
	lastIdle time.Duration
	seen     []time.Duration
}

const pauseWindow = 64

func (p *pauses) observe(idle, resolution time.Duration) {
	if idle < p.lastIdle && p.lastIdle > resolution {
		p.seen = append(p.seen, p.lastIdle)
		if len(p.seen) > pauseWindow {
			p.seen = p.seen[1:]
		}
	}
	p.lastIdle = idle
}

func (p *pauses) usual() time.Duration {
	if len(p.seen) == 0 {
		return 0
	}
	s := slices.Clone(p.seen)
	slices.Sort(s)
	return s[len(s)*9/10]
}

// FreeRAM is memory no program holds, and the machine's memory in all.
func FreeRAM() (free, total uint64, err error) {
	p, err := hostMemory()
	if err == nil && p.CapacityBytes == 0 {
		return 0, 0, errors.New("probe: total RAM unavailable")
	}
	return p.FreeBytes, p.CapacityBytes, err
}
