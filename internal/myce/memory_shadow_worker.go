package myce

import (
	"cmp"
	"maps"
	"runtime"
	"slices"
	"sync/atomic"
	"time"
)

type shadowFootprintSampler struct {
	platform   string
	state      atomic.Pointer[shadowAttemptReading]
	ramMissing bool
	deviceAt   time.Time // owned by the RAM sampler
	pairedRAM  shadowMemoryReading
}

// This sampler borrows raw readings from the existing attempt observers and
// publishes immutable snapshots. Neither the admission ledger nor RSS guard
// consumes its output.
func (s *shadowFootprintSampler) observe(at time.Time, host *float64, device *hostMemorySample, hostPeriod time.Duration) {
	current := shadowAttemptReading{}
	if previous := s.state.Load(); previous != nil {
		current = *previous
	}
	if host == nil || !validMemoryValue(*host) || !current.RAM.At.IsZero() && at.Sub(current.RAM.At) >= 2*hostPeriod {
		s.ramMissing = true
	}
	counters := shadowMemoryCounters{host: host}
	period := hostPeriod
	if s.platform == shadowLinuxUnified || s.platform == shadowLinuxDiscrete {
		period = deviceMemorySamplePeriod
		if device != nil && !at.Before(device.at) && at.Sub(device.at) < deviceMemorySampleFreshFor {
			counters.device = &device.gb
			if device.pinnedKnown {
				counters.driverSystem = &device.pinnedGB
			}
			ram, card := shadowFootprint(s.platform, counters)
			if device.at.After(s.deviceAt) {
				s.ramMissing = s.ramMissing || ram == nil
				current.Card = current.Card.observe(device.at, card, period)
				if len(device.cardGB) != 0 {
					byCard := make(map[string]shadowMemoryReading, len(device.cardGB))
					for id, gb := range device.cardGB {
						byCard[id] = current.Cards[id].observe(device.at, &gb, period)
					}
					current.Cards = byCard
				}
				s.pairedRAM = s.pairedRAM.observe(at, ram, period)
				s.deviceAt = device.at
			}
			// Use the fast RAM reading with the last valid device counter for
			// footprint. Only distinct device reads establish a combined rate.
			current.RAM = current.RAM.observe(at, ram, hostPeriod)
			current.RAM.Rate, current.RAM.Fastest = s.pairedRAM.Rate, s.pairedRAM.Fastest
			if ram == nil {
				s.pairedRAM = s.pairedRAM.observe(at, nil, period)
			}
			s.state.Store(&current)
			return
		}
		s.pairedRAM = s.pairedRAM.observe(at, nil, period)
	}
	ram, card := shadowFootprint(s.platform, counters)
	current.RAM = current.RAM.observe(at, ram, period)
	current.Card = current.Card.observe(at, card, period)
	s.state.Store(&current)
}

func shadowPlatform(w Worker, j Job, cgroup bool) string {
	if w.devEnvironmentSizing && !cgroup && runtime.GOOS != "darwin" {
		return shadowSynthetic
	}
	if !cgroup {
		if runtime.GOOS == "darwin" {
			return shadowDarwin
		}
		return ""
	}
	if j.Spec.Needs.cpuOnly() {
		return shadowLinuxCPU
	}
	if unifiedCUDA(&w.Machine) {
		return shadowLinuxUnified
	}
	if !w.Machine.UnifiedMemory {
		return shadowLinuxDiscrete
	}
	return ""
}

func (p *process) shadowMemoryReading() *shadowAttemptReading {
	if p.custodian != nil {
		return p.custodian.snapshot().MemoryShadow
	}
	return p.shadowMemory.state.Load()
}

type workerMemoryShadow struct {
	at            time.Time
	previous      *MemoryShadowReport
	fastest       map[string]float64
	keepGB        float64 // Most recent effective keep delivered by the queue.
	reactionGrace time.Duration
}

func (s *workerMemoryShadow) sample(w Worker, m *Machine, raw float64, jobs []Job, reports []AttemptReport, at time.Time) *MemoryShadowReport {
	reaction := (checkinPeriod(w.Interval) + s.reactionGrace).Seconds()
	report := &MemoryShadowReport{ReactionSeconds: reaction, sampledAt: at}
	ram := MemoryShadowPool{Name: "ram", KeepGB: max(w.HostMemoryReserveGB, s.keepGB), CapacityGB: m.HostMemoryBudgetGB}
	measuredLinux := measuredLinuxRAM(m)
	if m.SharedHost != nil {
		ram.KeepGB = max(ram.KeepGB, m.SharedHost.InteractiveReserveGB)
	}
	if w.supportsMemoryStops() {
		ram.KeepGB = max(ram.KeepGB, ramStopKeep(m, runtime.GOOS))
		if measuredLinux {
			ram.KeepGB = max(ram.KeepGB, linuxCPUStopKeep(m))
		}
	}
	if ram.CapacityGB == 0 && !m.HostMemoryBudgetMeasured {
		total := 0.0
		if m.MemoryObservation != nil {
			total = m.MemoryObservation.TotalGB
		} else if m.CapabilityProfile != nil {
			total = float64(m.CapabilityProfile.SystemMemoryBytes) / (1 << 30)
		}
		ram.CapacityGB = max(0, total-ram.KeepGB)
	}
	if m.HostMemoryMeasured && m.HostMemoryError == "" && validMemoryValue(raw) {
		free := raw - ram.KeepGB
		ram.FreeGB = &free
	}
	if runtime.GOOS == "darwin" && m.HostHealth != nil && len(m.HostHealth.History) > 0 {
		last := m.HostHealth.History[len(m.HostHealth.History)-1]
		ram.PressureWarning = last.Error == "" && last.Pressure > 1
	}
	report.Pools = append(report.Pools, ram)
	cards := map[string]int{}
	for _, card := range m.Devices {
		if card.UnifiedMemory {
			continue
		}
		pool := MemoryShadowPool{Name: "card/" + card.ID, CapacityGB: card.TotalMemoryGB}
		target := card.machine(*m)
		measured := measuredXPUCard(&target)
		if card.Reason == "" && card.TotalMemoryGB > 0 {
			if !measured {
				pool.FreeGB = card.rawFreeGB
			}
			if deviceTelemetryFresh(card.Telemetry, at) && card.Telemetry.rawFreeGB != nil {
				pool.FreeGB = card.Telemetry.rawFreeGB
			}
		}
		if card.Platform == "fake" && card.Reason == "" {
			free := card.FreeMemoryGB
			pool.FreeGB = &free
		}
		pool.KeepGB = card.ReserveMemoryGB
		if w.supportsMemoryStops() && (card.Platform != "xpu" || measured) {
			pool.KeepGB += cardStopKeep(card.Platform)
		}
		if pool.FreeGB != nil {
			free := *pool.FreeGB - pool.KeepGB
			pool.FreeGB = &free
		}
		cards[card.ID] = len(report.Pools)
		report.Pools = append(report.Pools, pool)
	}
	byAttempt := make(map[attemptKey]AttemptReport, len(reports))
	for _, r := range reports {
		byAttempt[attemptKey{r.ID, r.Attempt, r.Session}] = r
	}
	for _, j := range jobs {
		if measuredLinux && j.ReleaseConfirmed {
			continue
		}
		r := byAttempt[jobKey(j)]
		var readings shadowAttemptReading
		if r.memoryShadow != nil {
			readings = *r.memoryShadow
		}
		local := localJobMachine(w, j)
		platform := shadowLinuxCPU
		switch {
		case w.devEnvironmentSizing && runtime.GOOS != "darwin":
			platform = shadowSynthetic
		case runtime.GOOS == "darwin":
			platform = shadowDarwin
		case !j.Spec.Needs.cpuOnly() && unifiedCUDA(&local):
			platform = shadowLinuxUnified
		case !j.Spec.Needs.cpuOnly():
			platform = shadowLinuxDiscrete
		}
		period := attemptMemorySamplePeriod
		switch platform {
		case shadowDarwin, shadowSynthetic:
			period = processMemorySamplePeriod
		case shadowLinuxDiscrete, shadowLinuxUnified:
			period = deviceMemorySamplePeriod
		}
		if s.fastest == nil {
			s.fastest = map[string]float64{}
		}
		label := platform
		if platform == shadowLinuxDiscrete {
			label += "/" + local.GPU
		}
		if !readings.RAM.At.IsZero() || readings.RAM.Fastest > 0 {
			s.fastest[label+"/ram"] = max(s.fastest[label+"/ram"], readings.RAM.Fastest)
		}
		expected := stopExpectedRAM(j, &local)
		a := shadowAttempt(j, expected, readings.RAM, at, period)
		ram := &report.Pools[0]
		if measuredLinux {
			sample := w.hostMemorySamples[jobKey(j)]
			commitment, hold := measuredRAMCommitment(&j, &local, sample, at)
			a.CommitmentGB, a.HoldGB = &commitment, &hold
			ram.CommitmentGB += commitment
			ram.HeldGB += hold
			ram.FootprintGB += commitment - hold
		} else {
			a.Lent = shadowRAMLendable(m, j.Memory, platform, a, at.Sub(readings.RAM.LastGrowth).Seconds(), reaction)
		}
		ram.Attempts = append(ram.Attempts, a)
		if j.Spec.Needs.cpuOnly() {
			continue
		}
		for _, id := range attemptCards(j, local) {
			if index, ok := cards[id]; ok {
				// A per-attempt total is not evidence for any one of several cards.
				card := readings.Card
				if len(j.AllocatedDevices) > 1 {
					card = readings.Cards[id]
				}
				p := &report.Pools[index]
				p.Attempts = append(p.Attempts, shadowAttempt(j, stopExpectedCard(j, local.GPU, p.CapacityGB), card, at, deviceMemorySamplePeriod))
				if !card.At.IsZero() || card.Fastest > 0 {
					s.fastest[label+"/card"] = max(s.fastest[label+"/card"], card.Fastest)
				}
			}
		}
	}
	report.FastestGrowth = maps.Clone(s.fastest)
	for i := range report.Pools {
		p := &report.Pools[i]
		slices.SortFunc(p.Attempts, func(a, b MemoryShadowAttempt) int {
			if n := cmp.Compare(a.ID, b.ID); n != 0 {
				return n
			}
			return cmp.Compare(a.Attempt, b.Attempt)
		})
		if p.Name == "ram" && measuredLinux {
			if p.FreeGB != nil {
				p.setSlack()
			}
		} else {
			p.sum()
		}
		if p.SlackGB == nil {
			continue
		}
		if p.Name == "ram" {
			// Keep cancels out of the inferred RAM owners' slope.
			total := p.CapacityGB
			if m.MemoryObservation != nil {
				total = m.MemoryObservation.TotalGB
			}
			p.OwnersGB = max(0, total-(*p.FreeGB+p.KeepGB)-p.FootprintGB)
		}
		if s.previous != nil && at.Sub(s.at) < 2*checkinPeriod(w.Interval) {
			for _, prior := range s.previous.Pools {
				if p.Name == prior.Name && p.KeepGB == prior.KeepGB {
					// Dev runs alongside independent local workloads. Keep its
					// physical pressure checks and attempt growth forecast, but
					// do not project unrelated host activity into a dev stop.
					p.forecast(&prior, at.Sub(s.at).Seconds(), reaction, !w.sharedCPUDev)
					break
				}
			}
		}
	}
	s.previous, s.at = report, at
	return report
}

// The shadow projection credits only unused growth backed by a clean peak
// for this work. Keep hint-based, raised, and exclusive reservations intact,
// along with any explicit minimum.
func shadowRAMLendable(m *Machine, pools *MemoryPools, platform string, a MemoryShadowAttempt, quiet, reaction float64) bool {
	if platform != shadowLinuxCPU || m.GPU != "cpu" || len(m.Devices) != 0 ||
		m.MemoryContainment == nil || m.MemoryContainment.State != "available" ||
		m.HostMemoryBudgetGB <= 0 || pools == nil || a.FootprintGB == nil || quiet < reaction {
		return false
	}
	ram := pools.RAM
	peak := max(a.HighWaterGB, *a.FootprintGB)
	return ram.Learned && ram.Evidence.Level == "exact" && ram.Evidence.Runs > 0 &&
		pools.MinimumGB <= peak && peak < ram.TypicalGB
}

func stopExpectedRAM(j Job, local *Machine) float64 {
	if pooledMemory(&j) && memoryPools(&j).RAM.TypicalGB > 0 {
		return memoryPools(&j).RAM.TypicalGB
	}
	return hostNeed(local, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB)
}

func shadowAttempt(j Job, expected float64, reading shadowMemoryReading, at time.Time, period time.Duration) MemoryShadowAttempt {
	a := MemoryShadowAttempt{ID: j.ID, Attempt: j.Attempt, ExpectedGB: expected, HighWaterGB: reading.PeakGB}
	if reading.fresh(at, period) {
		a.FootprintGB, a.Growth = &reading.GB, reading.Rate
	}
	return a
}

// stopExpectedCard is the card E a stop compares with. It comes from a
// measured peak, a raise or a declared floor, and is never the cold admission
// floor. An unmeasured XPU's E is unknown (0): only a measured physical
// reserve crossing stops it (#2643). Another unmeasured card's E is the whole
// card, so it holds the card until a run measures it.
func stopExpectedCard(j Job, platform string, capacity float64) float64 {
	if platform == "xpu" {
		floor := max(j.Spec.Needs.MinDeviceMemoryGB, j.DeviceMemoryFloorGB) / float64(max(1, len(j.AllocatedDevices)))
		if j.Memory != nil && j.Memory.Card != nil {
			card := j.Memory.Card
			floor = max(floor, card.PriorPeakGB)
			if card.Learned && (card.Evidence.Runs > 0 || card.Evidence.Level == "raised") {
				floor = max(floor, card.TypicalGB)
			}
		}
		if floor <= minimumHostMemoryGB {
			return 0
		}
		return floor
	}
	if pooledMemory(&j) {
		if card := memoryPools(&j).Card; card != nil && card.Learned &&
			(card.Evidence.Level != "unknown" || card.RetryFloorGB > 0 || card.ChargeGB > minimumHostMemoryGB) {
			return card.ChargeGB
		}
	}
	return capacity
}

func (s *shadowFootprintSampler) finishPeak(peak *AttemptMemoryPeak, end time.Time, period time.Duration) *AttemptMemoryPeak {
	r := s.state.Load()
	if peak == nil || r == nil {
		return peak
	}
	out := *peak
	device := peak.DeviceSampling
	completeDevice := device != nil && device.Complete
	ram := memoryRunPool{PeakGB: r.RAM.PeakGB, Complete: r.RAM.fresh(end, period) && !s.ramMissing}
	card := memoryRunPool{PeakGB: r.Card.PeakGB}
	if s.platform == shadowLinuxUnified || s.platform == shadowLinuxDiscrete {
		ram.Complete = ram.Complete && completeDevice && !s.pairedRAM.At.IsZero()
	}
	if s.platform == shadowLinuxDiscrete && completeDevice {
		// The card footprint is the device counter. Its terminal coverage
		// already checks the end gap using the original sampler timestamps.
		card = memoryRunPool{PeakGB: device.MaxGB, Complete: true}
	}
	out.Learned = &memoryRunPeaks{RAM: ram, Card: card}
	return &out
}
