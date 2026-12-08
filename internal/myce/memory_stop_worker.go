package myce

import (
	"context"
	"math"
	"runtime"
	"slices"
	"time"
)

// A measured stop: the fastest growth on a kind of pool times the worker's
// time from detection to memory freed. A pool the kernel doesn't contain
// keeps that much free so growth during a stop can't reach its owners.
// Only measured kinds have one (probe 0b-2); the rest keep nothing extra.
type memoryStopProbe struct {
	fastestGBPerSecond    float64
	detection, killToFree time.Duration
}

func (p memoryStopProbe) keepGB() float64 {
	return p.fastestGBPerSecond * (p.detection + p.killToFree).Seconds()
}

// #2468 measured an exact owned Xe stop at a synchronized boundary. Card
// memory recovered in 55.320 ms. The entire fixture took 0.20 s and recovered
// host RAM as well. Growth rates are from real attempts on the same kind.
var xpuRAMStopProbe = memoryStopProbe{
	fastestGBPerSecond: 1.062778,
	detection:          deviceMemorySamplePeriod + attemptMemorySamplePeriod,
	killToFree:         210 * time.Millisecond,
}

// ramStopKeep is the host RAM stop term on a Linux host with a measured
// discrete XPU, the only accelerator host with a measured stop. The macOS
// offer carries its per-host reserve (darwinStopKeep).
func ramStopKeep(m *Machine, goos string) float64 {
	if goos == "linux" && !hostHasUnifiedCUDA(m) && hasMeasuredXPU(m) &&
		slices.ContainsFunc(m.Devices, func(d MachineDevice) bool { return d.Platform == "xpu" && !d.UnifiedMemory }) {
		return xpuRAMStopProbe.keepGB()
	}
	return 0
}

// The p95 of completed attempts' peak footprint increments divided by the
// 200 ms native sampling period. The deliberate stop probe (#2468) bounded
// detection and measured 918 ms from detection to physical recovery.
func darwinStopKeep(m *Machine) float64 {
	if m.CapabilityProfile == nil {
		return 0
	}
	rate := map[uint64]float64{16: 5.40, 24: 4.10, 64: 11.61}[m.CapabilityProfile.SystemMemoryBytes>>30]
	if m.CapabilityProfile.SystemMemoryBytes%(1<<30) != 0 {
		return 0
	}
	return memoryStopProbe{fastestGBPerSecond: rate, detection: attemptMemorySamplePeriod, killToFree: 918 * time.Millisecond}.keepGB()
}

func linuxCPUStopKeep(m *Machine) float64 {
	// #2468 retained 8.66 GiB/s as a worker-session maximum on Linux
	// amd64 and 3.89 GiB/s as the p95 of retained CPU attempts on arm64.
	// The 918 ms macOS stop-to-recovery measurement is an interim bound.
	rate := 8.66
	if m.CapabilityProfile != nil && m.CapabilityProfile.Arch == "arm64" {
		rate = 3.89
	}
	return (memoryStopProbe{fastestGBPerSecond: rate, detection: attemptMemorySamplePeriod, killToFree: 918 * time.Millisecond}).keepGB()
}

// xpuCardStopKeep is the XPU card's stop term, the only measured card stop.
func xpuCardStopKeep() float64 {
	// #2468: p95 of each real attempt's largest increase between
	// five-second card readings (377 attempts). Keep the whole step.
	// The session's largest average slope covers sampler handoff and
	// the 55.320 ms recovery, rounded up to 60 ms, after that reading.
	const stepGB, slope = 6.138561, 1.779656
	return stepGB + slope*(attemptMemorySamplePeriod+60*time.Millisecond).Seconds()
}

// An attempt's own sampler checks only its fresh footprint and fresh physical
// free memory. The result uses the same durable receipt and exact process
// identity checks as the explicit kill limit.
type immediateMemoryStop struct {
	pool           string
	keep, expected float64
	free           MemorySource
	protectCold    bool
}

func (s immediateMemoryStop) sample(ctx context.Context, clock Clock, attempt *process, reading shadowMemoryReading) bool {
	if s.free == nil || !(validRate(s.expected) || s.protectCold && s.expected == 0) ||
		!reading.fresh(clock.Now(), s.samplePeriod()) || reading.GB <= s.expected {
		return false
	}
	roots := attempt.rssRoots()
	if len(roots) == 0 {
		return false
	}
	free, err := s.free(ctx)
	if err != nil || !validMemoryValue(free) || free >= s.keep || ctx.Err() != nil ||
		!reading.fresh(clock.Now(), s.samplePeriod()) {
		return false
	}
	const gib = 1 << 30
	if reading.GB >= float64(math.MaxInt64)/gib {
		return false
	}
	e := &RSSLimitEvidence{ObservedBytes: uint64(reading.GB * gib), LimitBytes: int64(s.expected * gib), Quality: s.pool + poolFootprintLimitSuffix}
	return attempt.stopRSS(clock.Now(), roots, e)
}

func (s immediateMemoryStop) samplePeriod() time.Duration {
	if s.pool == "card" {
		return deviceMemorySamplePeriod
	}
	if runtime.GOOS == "darwin" {
		return processMemorySamplePeriod
	}
	return attemptMemorySamplePeriod
}

func (w Worker) immediateRAMStop(j Job) immediateMemoryStop {
	term := ramStopKeep(&w.Machine, runtime.GOOS)
	measured := pooledMemory(&j) && memoryPools(&j).MeasuredRAM
	switch {
	case runtime.GOOS == "linux" && j.Spec.Needs.cpuOnly():
		if !measured {
			return immediateMemoryStop{}
		}
		term = linuxCPUStopKeep(&w.Machine)
	case runtime.GOOS == "linux" && w.Machine.GPU == "xpu" && measured:
		term = xpuRAMStopProbe.keepGB()
	case runtime.GOOS == "darwin" && measured:
		term = darwinStopKeep(&w.Machine)
	}
	if term == 0 || !w.supportsMemoryStops() {
		return immediateMemoryStop{}
	}
	keep := w.HostMemoryReserveGB
	if w.Machine.SharedHost != nil {
		keep = max(keep, w.Machine.SharedHost.InteractiveReserveGB)
	}
	keep = max(keep, term, memoryPools(&j).KeepGB)
	return immediateMemoryStop{pool: "ram", keep: keep, expected: stopExpectedRAM(j, &w.Machine), free: w.hostRawMemorySource}
}

func (w Worker) immediateCardStop(j Job, d MachineDevice) immediateMemoryStop {
	// Only the XPU card has a measured stop.
	if d.Platform != "xpu" || d.UnifiedMemory || !validRate(d.TotalMemoryGB) || !w.supportsMemoryStops() ||
		!pooledMemory(&j) || !measuredCardOffer(memoryPools(&j), d.Platform) {
		return immediateMemoryStop{}
	}
	term := xpuCardStopKeep()
	free, err := NewDeviceMemorySource(d.Platform, d.Selector, 0, 0, "dedicated")
	if d.pciAddress != "" {
		xe := workerMachineProbe().XeFreeMemory
		if xe == nil {
			return immediateMemoryStop{}
		}
		free, err = func(ctx context.Context) (float64, error) {
			return xe(ctx, d.pciAddress)
		}, nil
	}
	if err != nil {
		return immediateMemoryStop{}
	}
	// A measured physical reserve crossing still protects a cold XPU.
	return immediateMemoryStop{pool: "card", keep: d.ReserveMemoryGB + term, expected: stopExpectedCard(j, d.Platform, d.TotalMemoryGB),
		free: free, protectCold: true}
}

// A detached custodian stops only the pools its launching worker armed.
func (w Worker) supportsMemoryStops() bool {
	return w.Custodian == "" || w.custodianMemoryStop
}
