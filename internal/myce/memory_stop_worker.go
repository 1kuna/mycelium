package myce

import (
	"context"
	"math"
	"runtime"
	"time"
)

// A record is added only after probe 0b-2 passes on this platform and pool.
// Detection includes the slowest footprint/free counter and its read time.
type memoryStopProbe struct {
	fastestGBPerSecond    float64
	detection, killToFree time.Duration
}

func (p memoryStopProbe) keepGB() float64 {
	if !validRate(p.fastestGBPerSecond) || p.detection <= 0 || p.killToFree <= 0 {
		return 0
	}
	return p.fastestGBPerSecond * (p.detection + p.killToFree).Seconds()
}

// #2468 measured an exact owned Xe stop at a synchronized boundary. Card
// memory recovered in 55.320 ms. The entire fixture took 0.20 s and recovered
// host RAM as well. Growth rates are from real attempts on the same kind.
var memoryStopProbes = map[string]memoryStopProbe{
	shadowLinuxDiscrete + "/xpu/ram": {
		fastestGBPerSecond: 1.062778,
		detection:          deviceMemorySamplePeriod + attemptMemorySamplePeriod,
		killToFree:         210 * time.Millisecond,
	},
}

func qualifiedStopKeep(pool string, cadence time.Duration) float64 {
	p := memoryStopProbes[pool]
	// Probe with the shipping sampler. A faster probe sampler cannot qualify a
	// slower production sampler.
	if p.detection < cadence {
		return 0
	}
	return p.keepGB()
}

func ramStopKeep(m *Machine, goos string) float64 {
	if goos == "darwin" {
		return 0 // The macOS offer carries the qualified per-host reserve.
	}
	if goos != "linux" {
		return 0
	}
	if hostHasUnifiedCUDA(m) {
		probe := unifiedCUDAStopProbe()
		if m.MemoryShadow != nil {
			rate := m.MemoryShadow.FastestGrowth[shadowLinuxUnified+"/ram"]
			if validRate(rate) {
				probe.fastestGBPerSecond = max(probe.fastestGBPerSecond, rate)
			}
		}
		return probe.keepGB()
	}
	keep := 0.0
	for _, d := range m.Devices {
		if !d.UnifiedMemory && (d.Platform != "xpu" || hasMeasuredXPU(m)) {
			keep = max(keep, qualifiedStopKeep(shadowLinuxDiscrete+"/"+d.Platform+"/ram", deviceMemorySamplePeriod+attemptMemorySamplePeriod))
		}
	}
	if m.Devices == nil && m.GPU != "cpu" && m.GPU != "xpu" && !m.UnifiedMemory {
		keep = qualifiedStopKeep(shadowLinuxDiscrete+"/"+m.GPU+"/ram", deviceMemorySamplePeriod+attemptMemorySamplePeriod)
	}
	return keep
}

func unifiedCUDAStopProbe() memoryStopProbe {
	probe := memoryStopProbes[shadowLinuxUnified+"/ram"]
	if !unifiedStopAttributionQualified || probe.detection < deviceMemorySamplePeriod+attemptMemorySamplePeriod {
		return memoryStopProbe{}
	}
	return probe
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
	probe := memoryStopProbe{fastestGBPerSecond: rate, detection: attemptMemorySamplePeriod, killToFree: 918 * time.Millisecond}
	return probe.keepGB()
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

func cardStopKeep(platform string) float64 {
	if platform == "xpu" {
		// #2468: p95 of each real attempt's largest increase between
		// five-second card readings (377 attempts). Keep the whole step.
		// The session's largest average slope covers sampler handoff and
		// the 55.320 ms recovery, rounded up to 60 ms, after that reading.
		const stepGB, slope = 6.138561, 1.779656
		return stepGB + slope*(attemptMemorySamplePeriod+60*time.Millisecond).Seconds()
	}
	return qualifiedStopKeep(shadowLinuxDiscrete+"/"+platform+"/card", deviceMemorySamplePeriod+attemptMemorySamplePeriod)
}

// An attempt's own sampler checks only its fresh footprint and fresh physical
// free memory. The result uses the same durable receipt and exact process
// identity checks as the explicit kill limit.
type immediateMemoryStop struct {
	pool                     string
	keep, expected, reaction float64
	free                     MemorySource
	protectCold              bool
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
	if err != nil || !validMemoryValue(free) || free >= max(s.keep, reading.Fastest*s.reaction) || ctx.Err() != nil ||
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
	var reaction float64
	measured := pooledMemory(&j) && memoryPools(&j).MeasuredRAM
	switch {
	case runtime.GOOS == "linux" && j.Spec.Needs.cpuOnly():
		if !measured {
			return immediateMemoryStop{}
		}
		term = linuxCPUStopKeep(&w.Machine)
	case runtime.GOOS == "linux" && w.Machine.GPU == "xpu" && measured:
		term = qualifiedStopKeep(shadowLinuxDiscrete+"/xpu/ram", deviceMemorySamplePeriod+attemptMemorySamplePeriod)
	case runtime.GOOS == "darwin" && measured:
		term = darwinStopKeep(&w.Machine)
	case runtime.GOOS == "linux" && unifiedCUDA(&w.Machine):
		probe := unifiedCUDAStopProbe()
		reaction = (probe.detection + probe.killToFree).Seconds()
	}
	if term == 0 || !w.supportsMemoryStops() {
		return immediateMemoryStop{}
	}
	keep := w.HostMemoryReserveGB
	if w.Machine.SharedHost != nil {
		keep = max(keep, w.Machine.SharedHost.InteractiveReserveGB)
	}
	keep = max(keep, term, memoryPools(&j).KeepGB)
	return immediateMemoryStop{pool: "ram", keep: keep, expected: stopExpectedRAM(j, &w.Machine), reaction: reaction, free: w.hostRawMemorySource}
}

func (w Worker) cardStopReserve(d MachineDevice) float64 {
	if !d.UnifiedMemory && d.Platform != "xpu" && w.supportsMemoryStops() {
		return cardStopKeep(d.Platform)
	}
	return 0
}

func (w Worker) immediateCardStop(j Job, d MachineDevice) immediateMemoryStop {
	if d.UnifiedMemory || !validRate(d.TotalMemoryGB) {
		return immediateMemoryStop{}
	}
	if d.Platform == "xpu" && (!pooledMemory(&j) || !measuredCardOffer(memoryPools(&j), d.Platform)) {
		return immediateMemoryStop{}
	}
	term := cardStopKeep(d.Platform)
	if term == 0 || !w.supportsMemoryStops() {
		return immediateMemoryStop{}
	}
	free, err := NewDeviceMemorySource(d.Platform, d.Selector, 0, 0, "dedicated")
	if d.Platform == "xpu" && d.pciAddress != "" {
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
		free: free, protectCold: d.Platform == "xpu"}
}

// A detached custodian stops only the pools its launching worker armed.
func (w Worker) supportsMemoryStops() bool {
	return w.Custodian == "" || w.custodianMemoryStop
}
