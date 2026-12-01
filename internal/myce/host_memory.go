package myce

import (
	"strings"
	"sync/atomic"
	"time"

	"mycelium/internal/planner"
)

func hostID(m *Machine) string {
	if m.HostID != "" {
		return m.HostID
	}
	return m.ID
}

// Reserve at least 64 KiB for declared host memory: a sub-page cgroup limit
// needs one page. Use the largest supported worker page (4/64 KiB), rather
// than the queue host's page size, so enforced <= reserved across hosts.
const minimumHostMemoryGB = 65536.0 / (1 << 30)

// CPU allocations are additional to GPU allocations on unified machines.
// Unenforced laptop workers support explicit admission-only operation.
func hostNeed(m *Machine, gpu, host float64) float64 {
	need := host
	if m.UnifiedMemory && m.HostMemoryMeasured {
		need += gpu
	}
	if host > 0 {
		return max(need, minimumHostMemoryGB)
	}
	return need
}
func hostFits(m *Machine, gpu, host float64) bool {
	return hostFitFailure(m, gpu, host) == ""
}

func hostFitFailure(m *Machine, gpu, host float64) string {
	if host == 0 {
		if strings.HasPrefix(m.MemoryEnforcement, "memory ceilings enforced") || m.HostMemoryBudgetGB != 0 || m.EffectiveHostMemoryBudgetGB != 0 || m.HostMemoryDerivation != nil || m.HostMemoryBudgetMeasured {
			return "host memory declaration is 0 GiB; allowance or enforced ceilings require a positive declaration"
		}
		if !unifiedCUDA(m) || gpu == 0 {
			return ""
		}
	}
	if !m.HostMemoryMeasured || m.HostMemoryError != "" {
		return "host memory capacity unavailable"
	}
	if !hostMemoryAvailableFits(m, gpu, host, m.FreeHostMemoryGB) {
		return "host memory"
	}
	return ""
}
func (q *Queue) refreshHostMemory() {
	// Only committed scheduling passes grow durable reservations; detached
	// observation views compute the same charge without mutating source jobs.
	if q.records != nil && q.records.updating {
		for machine := range q.s.Machines {
			q.retainHostMemoryCharges(machine, q.clock.Now())
		}
	}
	q.refreshHostCPU()
	q.memoryLedgerGeneration++
	q.hostMemoryLedgers = make(map[string]*HostMemoryLedger, len(q.s.Machines))
	charges := map[string]*HostMemoryLedger{}
	idleBursts := map[string]float64{}
	for _, m := range q.s.Machines {
		host := hostID(m)
		burst, cached := idleBursts[host]
		if !cached {
			policy := q.s.HostMaintenance[host]
			if history := q.s.ExternalMemory[host]; history != nil && policy.SharedHost == nil {
				idle := history.quiescentRing()
				burst = idleMemoryBurst(idle.window(q.clock.Now(), 7*24*time.Hour), policy.role())
			}
			idleBursts[host] = burst
		}
		m.hostMemoryIdleBurstGB = burst
		q.resolveHostAllowance(m)
		if usesMeasuredRAM(m) {
			q.applyMeasuredRAMRoom(m)
			continue
		}
		owners := charges[host]
		if owners == nil {
			owners = q.hostMemoryLedger(m)
			charges[host] = owners
		}
		// Sibling targets share immutable owner facts; each target retains its
		// own physical/unified-memory admission calculation below.
		copy := *owners
		ledger := &copy
		reserved, growth := ledger.ReservedGB, ledger.GrowthGB
		m.HostMemoryInUseGB = reserved
		// Full charges consume the allowance; only unused growth consumes live RAM.
		live := q.hostLiveCapacity(m)
		room := q.hostMemoryRoom(m, live.capacity, reserved, growth)
		ownersHold, ownersPeak, source := q.ramOwnersDeduction(m, room, reserved)
		room -= ownersHold
		m.hostReservationDebtGB = max(0, -room)
		m.FreeHostMemoryGB = max(0, room)
		ledger.AvailableGB, ledger.CapacityGB, ledger.AllowanceGB = live.available, live.capacity, m.EffectiveHostMemoryBudgetGB
		ledger.PhysicalGB, ledger.RawAvailableGB, ledger.MarginGB = live.physical, live.raw, live.margin
		ledger.OwnersHoldGB, ledger.OwnersPeakGB = ownersHold, ownersPeak
		ledger.OwnersWindow = q.ramOwnersStatus(m, source)
		ledger.ObservedAt, ledger.AvailableKnown = live.at, live.known
		ledger.SignedRoomGB, ledger.DebtGB, ledger.FreeGB = room, m.hostReservationDebtGB, m.FreeHostMemoryGB
		q.hostMemoryLedgers[m.ID] = ledger
		m.HostMemory = q.hostMemoryTerms(m)
	}
}

// Plan releases first. Never credit stopping/draining work as free until its
// acknowledgement arrives. GPU releases are local; RAM releases may be on any
// card on the same physical host. Pins and failed unloads remain protected.
func (q *Queue) hostReleases(m *Machine, gpu, host float64, priority string, identity ...Spec) ([]*Job, []*ModelSlot, bool) {
	demand := priorityDemand(priority, identity)
	return q.hostReleasesWithVictims(m, gpu, host, demand, nil, nil, false, nil, func(j *Job) bool { return q.batchPreemptible(j, demand) })
}

// hostReleasesWithVictims plans the releases that make room for a demand on
// m's host: RAM through hostRoomAfter, cores through cpuAfterReleases. The
// caller's already planned releases are credited the same way, once.
func (q *Queue) hostReleasesWithVictims(m *Machine, gpu, host float64, demand Spec, releasedJobs map[*Job]bool, releasedSlots map[*ModelSlot]bool, releasePreparation bool, pooledReclaim *placementPlan, canStop func(*Job) bool) ([]*Job, []*ModelSlot, bool) {
	// Preserve the worker's admission facts. The planner may project release
	// capacity but can't authorize an offer until the exact release arrives.
	if host == 0 && (strings.HasPrefix(m.MemoryEnforcement, "memory ceilings enforced") || m.HostMemoryBudgetGB > 0 || m.EffectiveHostMemoryBudgetGB > 0) {
		return nil, nil, false
	}
	if host > 0 && (!m.HostMemoryMeasured || m.HostMemoryError != "") {
		return nil, nil, false
	}
	cores := demand.Needs.cores()
	if !m.cpuLedger && !cpuAllocationFits(m, cores) ||
		m.cpuLedger && (m.CapabilityProfile == nil || m.CapabilityProfile.LogicalCPUs <= 0 || m.CPUCapacityReason != "" || cores > m.EffectiveCPUCores) {
		return nil, nil, false
	}
	room := m.FreeHostMemoryGB - m.hostReservationDebtGB
	h := planner.HostRelease{FreeGB: room, RAMCapacityGB: m.HostAvailableMemoryGB, CoreCapacity: m.EffectiveCPUCores,
		AlreadyReleasing: len(releasedJobs)+len(releasedSlots) > 0}
	if m.cpuLedger {
		h.CoreDeficit = max(0, m.CPUInUseCores+cores-m.EffectiveCPUCores)
	}
	if m.EffectiveHostMemoryBudgetGB > 0 {
		h.RAMCapacityGB = min(h.RAMCapacityGB, m.EffectiveHostMemoryBudgetGB)
	}
	if host > 0 {
		h.NeedGB = hostNeed(m, gpu, host)
	}
	for j := range releasedJobs {
		h.FreeGB += q.jobRelease(m, j)
	}
	for s := range releasedSlots {
		h.FreeGB += q.slotRelease(m, s)
	}
	if (host == 0 || h.FreeGB >= h.NeedGB) && h.CoreDeficit == 0 {
		return nil, nil, true
	}
	h.PoolReclaim = pooledReclaim != nil && h.FreeGB < h.NeedGB

	// A legacy preparation inherits one core once its last co-located
	// execution leaves. Independently charged preparations keep their cores.
	h.BuildHandBack = make(map[string]int)
	for _, p := range q.s.PreparationPlans {
		if owner := q.s.Machines[p.Machine]; p.Started && p.CPUCores == 0 && !(releasePreparation && p.Machine == m.ID) && owner != nil && hostID(owner) == hostID(m) {
			h.BuildHandBack[p.Machine] = 0
		}
	}
	jobs, slots := make(map[string]*Job), make(map[string]*ModelSlot)
	for _, j := range q.liveJobs() {
		owner := q.planningAllocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
		if releasedJobs[j] || j.ReleaseConfirmed || owner == nil || hostID(owner) != hostID(m) || j.State != "running" && j.State != "stopping" {
			continue
		}
		if count, tracked := h.BuildHandBack[j.Machine]; tracked {
			h.BuildHandBack[j.Machine] = count + 1
		}
		if owner.Gone || !canStop(j) {
			continue
		}
		v := planner.HostReleaseCandidate{ID: "job/" + j.ID, Machine: j.Machine, Tier: planner.Tier(-q.priorityMatch(j.Spec).Index),
			RAM: q.jobRelease(m, j), Cores: jobCPUCharge(j, m), Stopping: j.State == "stopping", Resumable: j.Spec.Resumable}
		if h.PoolReclaim {
			v.Overage = q.poolReleaseOverage(j)
			if j.StartedAt != nil {
				v.Started = *j.StartedAt
			}
		}
		h.Candidates = append(h.Candidates, v)
		jobs[v.ID] = j
	}
	for _, s := range q.s.ModelSlots {
		owner := slotMachine(q.s.Machines[s.Machine], s)
		if releasedSlots[s] || !slotReservesMemory(s) || owner == nil || hostID(owner) != hostID(m) {
			continue
		}
		if count, tracked := h.BuildHandBack[s.Machine]; tracked {
			h.BuildHandBack[s.Machine] = count + 1
		}
		if owner.Gone || !q.slotReclaimableFor(s, demand) {
			continue
		}
		v := planner.HostReleaseCandidate{ID: "slot/" + slotKey(s.Machine, s.Model, s.Device), Machine: s.Machine,
			Tier: planner.Tier(-q.priorityMatch(q.slotSpec(s)).Index), RAM: q.slotRelease(m, s), Cores: 1, Calls: s.InFlight, Engine: true,
			Stopping: s.State == "draining" || s.State == "unloading"}
		h.Candidates = append(h.Candidates, v)
		slots[v.ID] = s
	}
	if h.PoolReclaim {
		if ledger := q.hostMemoryLedgers[m.ID]; ledger != nil && ledger.AvailableKnown {
			reclaimable := h.FreeGB - room
			for _, v := range h.Candidates {
				reclaimable += v.RAM
			}
			remaining := max(0, ledger.ReservedGB-reclaimable)
			h.PoolAllowsRelease = q.sharedHostRoom(m, q.poolAllowance(m)-remaining, remaining) >= h.NeedGB
		}
	}
	result := planner.Place(planner.Snapshot{HostRelease: &h}, q.clock).HostRelease
	if result == nil {
		return nil, nil, false
	}
	if h.PoolReclaim {
		pooledReclaim.poolReclaim, pooledReclaim.poolRecheck = true, result.Recheck
	}
	var chosenJobs []*Job
	var chosenSlots []*ModelSlot
	for _, id := range result.Stops {
		if j := jobs[id]; j != nil {
			chosenJobs = append(chosenJobs, j)
		} else {
			chosenSlots = append(chosenSlots, slots[id])
		}
	}
	return chosenJobs, chosenSlots, true
}

func (q *Queue) reclaimableGPUMemory(m *Machine, priority string, identity ...Spec) float64 {
	demand := priorityDemand(priority, identity)
	room := m.FreeMemoryGB
	for _, s := range q.s.ModelSlots {
		if slotOnTarget(s, m) && q.slotReclaimableFor(s, demand) {
			model, _ := q.model(s.Model)
			room += model.MemoryGB
		}
	}
	for _, j := range q.liveJobs() {
		if batchOnTarget(j, m) && q.batchPreemptible(j, demand) {
			room += deviceShareGB(j)
		}
	}
	return room
}

// Dispatch and the worker launch recheck compare measured headroom with the
// same declared need/slack. The queue separately accounts for reservations.
func hostMemoryAvailableFits(m *Machine, gpu, host, available float64) bool {
	return validMemoryValue(available) && available >= hostNeed(m, gpu, host)
}

// CurrentHostMemory reports uniquely charged host RAM and an optional direct
// single-process device lower bound. Peaks, RSS and summed device counters
// cannot safely grant physical resident credit.
type CurrentHostMemory struct {
	// Stable worker-local observation identity, not a queue-clock timestamp.
	// Negotiated independently; cached/delayed deliveries cannot renew credit.
	SampleID int64 `json:"sample_id,omitempty"`
	// True only after two timed samples. An older worker's zero growth is
	// unknown and cannot release a cold probe's physical-headroom reservation.
	GrowthObserved bool `json:"growth_observed,omitempty"`
	// Maximum measured positive GiB/second. Extend the sampling allowance
	// through the observation's age instead of assuming growth stopped.
	GrowthRateGB float64 `json:"growth_rate_gb,omitempty"`
	// Complete cgroup anon/kernel/shmem/dirty/unevictable footprint. Separate
	// from anonymous-only credit; nil cannot establish a probe's live charge.
	FootprintGB *float64 `json:"footprint_gb,omitempty"`
	// Projection over this sensor's observed sampling horizon. Older workers
	// still protect their full unconsumed reservation, without this forecast.
	GrowthGB           float64 `json:"growth_gb,omitempty"`
	DeviceGrowthRateGB float64 `json:"device_growth_rate_gb,omitempty"`
	DeviceGrowthGB     float64 `json:"device_growth_gb,omitempty"`
	NonreclaimableGB   float64 `json:"nonreclaimable_gb"`
	AgeSeconds         float64 `json:"age_seconds"`
	sampledAt          time.Time
	// The latest device counter or labelled conservative unified-RAM estimate.
	// Exclusive marks uncertain ownership and forbids co-tenancy. Neither RSS
	// nor this estimate grants nonreclaimable host-memory credit.
	DeviceSource    string   `json:"device_source,omitempty"`
	DeviceExclusive bool     `json:"device_exclusive,omitempty"`
	DeviceGB        *float64 `json:"device_gb,omitempty"`
	// Largest direct process counter, never the sum across the attempt tree.
	// Absent on older workers or when device attribution is incomplete.
	DeviceResidentGB *float64 `json:"device_resident_gb,omitempty"`
	DeviceAgeSeconds float64  `json:"device_age_seconds,omitempty"`
	deviceSampledAt  time.Time
	deviceSample     *atomic.Pointer[hostMemorySample]
	deviceResidentGB float64 // Worker-local mirror of the direct single-process bound.
}

// Refresh device telemetry independently of the actor snapshot. Log/result I/O
// can delay the actor while its device sampler continues to make progress.
// This is an atomic read only: no process inventory or driver I/O on check-in.
func (s *CurrentHostMemory) aged(now time.Time) *CurrentHostMemory {
	if s == nil {
		return nil
	}
	sample := *s
	if !sample.sampledAt.IsZero() {
		sample.SampleID = sample.sampledAt.UnixNano()
	}
	if s.deviceSample != nil {
		if device := s.deviceSample.Load(); device != nil {
			gb := device.gb
			sample.DeviceGB, sample.deviceSampledAt, sample.DeviceGrowthGB = &gb, device.at, device.growthGB
			sample.DeviceSource, sample.DeviceExclusive, sample.DeviceGrowthRateGB = device.source, device.exclusive, device.rateGB
			sample.deviceResidentGB = device.residentGB
			if device.source == "" && !device.exclusive && device.residentGB > 0 {
				resident := device.residentGB
				sample.DeviceResidentGB = &resident
			} else {
				sample.DeviceResidentGB = nil
			}
		}
	}
	sample.AgeSeconds = now.Sub(sample.sampledAt).Seconds()
	if sample.DeviceGB != nil {
		sample.DeviceAgeSeconds = now.Sub(sample.deviceSampledAt).Seconds()
	}
	return &sample
}

// Legacy bootstrap credit window until this exact attempt has a measured
// delivery interval. Losing resident credit never reduces its reservation.
const hostMemorySampleFreshFor = 5 * time.Second

// Device samples arrive every period; one missed sample makes them stale.
const deviceMemorySamplePeriod = 5 * time.Second
const deviceMemorySampleFreshFor = 2 * deviceMemorySamplePeriod

type hostMemorySample struct {
	id                       int64
	receivedAt               time.Time
	period                   time.Duration
	retainedGB               float64
	peakGB                   float64
	growthObserved           bool
	started                  bool // Exact attempt's report, including worker-local main execution.
	footprintGB              float64
	source                   string
	exclusive                bool
	gb, deviceGB             float64
	devicePeakGB             float64 // Attempt high water of fresh device samples.
	residentGB               float64
	pinnedGB                 float64
	pinnedKnown              bool
	cardGB                   map[string]float64
	cardReadings             map[string]shadowMemoryReading
	growthGB, deviceGrowthGB float64
	rateGB, deviceRateGB     float64
	at, deviceAt             time.Time
}

func (s hostMemorySample) hostGrowth(now time.Time) (float64, bool) {
	if s.at.IsZero() || now.Before(s.at) || now.Sub(s.at) >= s.freshFor() || !validMemoryValue(s.gb) {
		return 0, false
	}
	growth := s.growthGB + s.rateGB*now.Sub(s.at).Seconds()
	return growth, validMemoryValue(growth)
}

func updateHostMemorySamples(reports []AttemptReport, now time.Time, previous map[attemptKey]hostMemorySample) map[attemptKey]hostMemorySample {
	samples := map[attemptKey]hostMemorySample{}
	for _, r := range reports {
		key := attemptKey{r.ID, r.Attempt, r.Session}
		old := previous[key]
		sample, s := r.CurrentHostMemory, hostMemorySample{started: r.Started}
		if r.memoryShadow != nil {
			s.cardReadings = r.memoryShadow.Cards
		}
		// Native helpers acquire physical custody before main Starts. Their
		// exact-attempt memory is occupancy evidence, never main-start evidence.
		if sample == nil || !validMemoryValue(sample.GrowthGB) || !validMemoryValue(sample.GrowthRateGB) || !validMemoryValue(sample.DeviceGrowthGB) || !validMemoryValue(sample.DeviceGrowthRateGB) {
			// A missing reading keeps the forecast the last one supported.
			samples[key] = hostMemorySample{id: old.id, at: old.at, receivedAt: old.receivedAt, period: old.period, peakGB: old.peakGB, devicePeakGB: old.devicePeakGB, retainedGB: old.retainedGB,
				cardReadings: s.cardReadings}
			continue
		}
		if validMemoryValue(sample.NonreclaimableGB) && validMemoryValue(sample.AgeSeconds) {
			s.gb, s.at = sample.NonreclaimableGB, now.Add(-time.Duration(sample.AgeSeconds*float64(time.Second)))
			s.id = sample.SampleID
			if s.id == 0 && !sample.sampledAt.IsZero() {
				s.id = sample.sampledAt.UnixNano()
			}
			s.growthGB = sample.GrowthGB
			if sample.FootprintGB != nil && validMemoryValue(*sample.FootprintGB) {
				// Helper occupancy can reduce pending physical growth, but cannot
				// release a CPU probe's whole future main-execution reservation.
				// Growth with no current rate is a job that grew and stopped.
				s.growthObserved = r.Started && sample.GrowthObserved
				s.footprintGB, s.rateGB = *sample.FootprintGB, sample.GrowthRateGB
			}
		}
		if d := sample.DeviceGB; d != nil && validMemoryValue(*d) && validMemoryValue(sample.DeviceAgeSeconds) && sample.DeviceAgeSeconds < deviceMemorySampleFreshFor.Seconds() {
			s.deviceGB, s.deviceAt = *d, now.Add(-time.Duration(sample.DeviceAgeSeconds*float64(time.Second)))
			s.deviceGrowthGB = sample.DeviceGrowthGB
			s.source, s.exclusive, s.deviceRateGB = sample.DeviceSource, sample.DeviceExclusive, sample.DeviceGrowthRateGB
			s.residentGB = sample.deviceResidentGB
			if sample.DeviceResidentGB != nil && validMemoryValue(*sample.DeviceResidentGB) && *sample.DeviceResidentGB <= *d {
				s.residentGB = *sample.DeviceResidentGB
			}
		}
		s.peakGB = max(old.peakGB, s.gb, s.footprintGB)
		s.devicePeakGB = max(old.devicePeakGB, s.deviceGB)
		s.period, s.receivedAt = old.period, now
		if !old.at.IsZero() {
			if s.id > 0 && old.id == 0 {
				// Anchor the first negotiated identity. It might name the same
				// cached observation as the unidentified bootstrap, so retain its
				// expiry until a distinct identity arrives. A local sampler's
				// timestamp can independently prove a newer observation.
				if sample.sampledAt.IsZero() || !sample.sampledAt.After(old.at) {
					s.at, s.gb = old.at, min(s.gb, old.gb)
				}
			} else if s.id > 0 && old.id > 0 && s.id > old.id {
				// Learn delivery cadence only from proven distinct observations.
				s.period = max(s.period, now.Sub(old.receivedAt))
			} else {
				// Unknown identity, cached or out-of-order: retain the original
				// expiry and credit, while still retaining larger usage below.
				s.at, s.receivedAt, s.id = old.at, old.receivedAt, old.id
				s.gb = min(s.gb, old.gb)
				// A cached/unknown observation cannot replace the slope while
				// borrowing an earlier observation's identity and validity.
				s.growthGB, s.rateGB = old.growthGB, old.rateGB
				s.growthObserved = old.growthObserved
			}
		}
		// Only fresh identified observations can revise a prediction. Keep an
		// accepted prediction through missing/stale data, but let a distinct
		// observation replace it; measured peaks are retained independently.
		forecast, fresh := s.identifiedHostForecast(now)
		s.retainedGB = max(old.retainedGB, forecast)
		if fresh && (old.id == 0 || s.id > old.id) {
			s.retainedGB = forecast
		}
		if !s.at.IsZero() || !s.deviceAt.IsZero() || s.retainedGB > 0 {
			samples[key] = s
		}
	}
	return samples
}

// Two observed delivery intervals allow one missed delivery. Until an interval
// is measured, preserve the legacy credit window. Receipt of the same cached
// sample cannot extend validity. Device attribution keeps its separate fence.
func (s hostMemorySample) freshFor() time.Duration {
	if s.period > 0 {
		return 2 * s.period
	}
	return hostMemorySampleFreshFor
}

func (s hostMemorySample) hostForecast(now time.Time) float64 {
	if s.at.IsZero() || now.Before(s.at) {
		return 0
	}
	return max(s.gb, s.footprintGB) + s.growthGB + s.rateGB*now.Sub(s.at).Seconds()
}

func (s hostMemorySample) identifiedHostForecast(now time.Time) (float64, bool) {
	if s.id <= 0 || !s.growthObserved {
		return 0, false
	}
	if _, fresh := s.hostGrowth(now); !fresh {
		return 0, false
	}
	return s.hostForecast(now), true
}

// Durable exact-attempt demand and replaceable forecast survive restart without
// preserving resident credit. Nil ObservedGB means a pre-provenance opaque floor:
// it cannot safely be attributed to forecast, so it remains conservative.
type AttemptHostMemoryCharge struct {
	Execution
	Session    string   `json:"session"`
	GiB        float64  `json:"gib"`
	ObservedGB *float64 `json:"observed_gb,omitempty"`
	SampleID   int64    `json:"sample_id,omitempty"`
}

func retainedHostCharge(j *Job) float64 {
	if c := j.HostMemoryCharge; c != nil && c.ID == j.ID && c.Attempt == j.Attempt && c.Session == j.Session {
		return c.GiB
	}
	return 0
}

func (q *Queue) retainHostMemoryCharges(machine string, now time.Time) {
	m := q.s.Machines[machine]
	if measuredDarwinMemory(m) {
		return
	}
	for _, j := range q.liveJobs() {
		if j.Machine != machine || !batchReservesCapacity(j) || j.Memory == nil || j.Memory.MeasuredRAM {
			continue
		}
		sample := q.hostMemorySamples[machine][jobKey(*j)]
		host := max(sample.peakGB, pooledFootprint(sample, unifiedCUDA(m)))
		if host > j.Memory.RAM.PeakGB || j.Memory.Card != nil && sample.devicePeakGB > j.Memory.Card.PeakGB {
			q.touchJob(j.ID)
			retainPoolPeaks(j, host, sample.devicePeakGB)
		}
	}
}

// hostJobCharge is the ledger's one charge for a live attempt; growth is its
// pending physical headroom from the same footprint.
func (q *Queue) hostJobCharge(j *Job) float64 {
	charge, _ := q.hostJobChargeGrowth(j)
	return charge
}

func (q *Queue) hostJobChargeGrowth(j *Job) (charge, growth float64) {
	m := q.planningAllocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
	sample, now := q.hostMemorySamples[j.Machine][jobKey(*j)], q.clock.Now()
	return attemptRAMCommitment(j, m, sample, now, hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB))
}
func (q *Queue) poolReleaseOverage(j *Job) float64 {
	sample := q.hostMemorySamples[j.Machine][jobKey(*j)]
	m := q.planningAllocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
	if m == nil || !sample.freshAt(q.clock.Now()) {
		return 0
	}
	return max(0, pooledFootprint(sample, unifiedCUDA(m))-hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB))
}
