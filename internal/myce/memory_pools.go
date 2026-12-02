package myce

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

const pooledMemoryCapability = "pooled_memory_v1"
const sampledMemoryCapability = "sampled_memory_pool_v1"

// MemoryPools is the resolved memory contract for one assignment. A unified
// machine accounts for accelerator allocations in RAM and has no Card pool.
type MemoryPools struct {
	RAM         memoryPoolEstimate  `json:"ram"`
	Card        *memoryPoolEstimate `json:"card,omitempty"`
	Platform    string              `json:"platform,omitempty"`
	KeepGB      float64             `json:"keep_gb"`
	LimitGB     float64             `json:"limit_gb,omitempty"`
	MinimumGB   float64             `json:"minimum_gb,omitempty"`
	MeasuredRAM bool                `json:"measured_ram,omitempty"`
}

func (p MemoryPools) capacityWait() bool {
	return p.RAM.CapacityWait || p.Card != nil && p.Card.CapacityWait
}

func (p MemoryPools) launchRAMGB() float64 {
	if p.MeasuredRAM {
		return p.RAM.TypicalGB
	}
	if p.RAM.Learned && p.RAM.Evidence.Level == "unknown" {
		// R6 reserves the entire sampled reach for the first run. With no
		// measured or typed demand, the hand-off only needs startup room
		// above keep and pending growth. The ledger still holds the reach.
		return max(p.MinimumGB, p.RAM.PriorPeakGB, min(p.RAM.TypicalGB, minimumHostMemoryGB))
	}
	return p.RAM.TypicalGB
}

func pooledMemory(j *Job) bool {
	return j.Memory != nil || j.MemoryEnvelope != nil && j.MemoryEnvelope.Basis == pooledMemoryCapability
}

func memoryPools(j *Job) MemoryPools {
	if j.Memory != nil {
		return *j.Memory
	}
	// The adjacent queue preserves the envelope if it rewrites a job carrying
	// new fields. A new worker can still honor that attempt's containment.
	return MemoryPools{RAM: memoryPoolEstimate{TypicalGB: j.MemoryEnvelope.HostGB, ChargeGB: j.MemoryEnvelope.HostGB}, LimitGB: j.MemoryEnvelope.LimitHostGB}
}

func (j *Job) restorePoolCustody(copy Copy) {
	if copy.Memory == nil {
		return
	}
	j.Memory = copy.Memory
	host := max(j.Memory.RAM.ChargeGB, minimumHostMemoryGB)
	device := 0.0
	if j.Memory.Card != nil {
		device = j.Memory.Card.ChargeGB * float64(max(1, len(copy.AllocatedDevices)))
	}
	j.Spec.Needs.HostMemoryGB, j.Spec.Needs.MemoryGB = host, device
	j.MemoryEnvelope = &JobMemoryEnvelope{Machine: copy.Machine, Source: "memory pool estimate", Basis: pooledMemoryCapability,
		HostGB: j.Memory.RAM.ChargeGB, DeviceGB: device, LimitHostGB: j.Memory.LimitGB}
}

const memoryWaitReason = "memory_wait"

func workerUsesMemoryPools(m *Machine) bool {
	return m != nil && slices.Contains(m.Capabilities, pooledMemoryCapability)
}

const (
	workerMemoryReleaseReason     = "worker_release_floor"
	workerMemoryContainmentReason = "memory_containment_unavailable"
)

func workerMemoryHold(m *Machine) *Hold {
	// In-process planner fixtures and synthetic targets lack a release report.
	if m.Release == nil {
		return nil
	}
	if !workerUsesMemoryPools(m) {
		return newHold(workerMemoryReleaseReason, "worker must upgrade before receiving new work")
	}
	if slices.Contains(m.Capabilities, sampledMemoryCapability) {
		return nil
	}
	// A dedicated worker can confirm delegation and the parent slice's
	// uncapped state. The live RAM gate and per-attempt cgroups still apply.
	liveRAM := m.HostMemoryBudgetGB == 0 && !m.HostMemoryBudgetMeasured &&
		m.SharedHost == nil && !m.hostMemoryAllowanceActive &&
		slices.Contains(m.Capabilities, jointMemoryCapability)
	if m.MemoryContainment != nil && m.MemoryContainment.State == "available" && (m.HostMemoryBudgetGB > 0 || liveRAM) {
		return nil
	}
	return newHold(workerMemoryContainmentReason, "worker must confirm its memory slice policy before receiving new work")
}

// The r6.35 queue supplies an envelope. Keep its figures as estimates for
// newly offered work. Existing worker stores keep the cgroups they started in.
func (w Worker) acceptMemoryOffer(j *Job) {
	if j.Memory != nil {
		return
	}
	if pooledMemory(j) {
		pools := memoryPools(j)
		j.Memory = &pools
		return
	}
	m := localJobMachine(w, *j)
	n := j.Spec.Needs
	host, device := hostNeed(&m, n.MemoryGB, n.HostMemoryGB), n.MemoryGB
	if e := j.MemoryEnvelope; e != nil {
		host, device = max(host, e.HostGB), max(device, e.DeviceGB)
	}
	pools := MemoryPools{RAM: memoryPoolEstimate{TypicalGB: host, ChargeGB: host}, KeepGB: w.HostMemoryReserveGB}
	if j.Spec.MemoryLimitGB != nil {
		pools.LimitGB = *j.Spec.MemoryLimitGB
	}
	if !n.cpuOnly() && !m.UnifiedMemory {
		perCard := device / float64(max(1, len(j.AllocatedDevices)))
		card := memoryPoolEstimate{TypicalGB: perCard, ChargeGB: perCard}
		pools.Card = &card
	}
	j.Memory = &pools
}

func pooledEvidenceKey(j *Job, m *Machine) memoryEvidenceKey {
	key, _ := pooledEvidenceReference(j, m)
	return key
}

func pooledEvidenceReference(j *Job, m *Machine) (memoryEvidenceKey, WorkReference) {
	var extension *Extension
	if j.Spec.extensionJob() {
		extension = qualifiedExtension(j, m)
	}
	return pooledEvidenceKeyForExtension(j, m, extension)
}

func pooledEvidenceKeyForExtension(j *Job, m *Machine, extension *Extension) (memoryEvidenceKey, WorkReference) {
	target := machineTarget(m)
	if j.Spec.Needs.cpuOnly() {
		target.Platform = "cpu"
	}
	configuration := memoryConfiguration(j.Spec.Needs, j.Spec.Args, j.Spec.Program)
	key := ObservationKey{Concurrency: 1, BatchSize: 1}
	identity := *j
	if j.Spec.extensionJob() {
		if e := extension; e != nil {
			identity.Extension = &ExtensionSelection{Digest: e.Digest}
			key.ExtensionDigest = e.Digest
			if variant := e.variant(target); variant != nil {
				key.Reference = variant.References[j.Spec.workType()]
			}
		}
		key.Work = j.Spec.workType()
		key.Check = j.Spec.ExtensionCheck != nil
	} else {
		key.Work = profileMemoryIdentityForConfiguration(j, configuration)
	}
	if len(m.groupMembers) > 1 || len(j.AllocatedDevices) > 1 {
		key.Concurrency = max(len(m.groupMembers), len(j.AllocatedDevices))
	}
	return memoryEvidenceKey{Platform: memoryPlatform(target, m.UnifiedMemory), Pool: "ram", Family: memoryFamily(&identity), Exact: memoryEvidenceExact(key, configuration)}, key.Reference
}

type pooledSizeKey struct {
	job     *Job
	target  *Machine
	variant int
}

type pooledCandidateSize struct {
	pools   MemoryPools
	card    memoryPoolEstimate
	cardGB  float64
	hasCard bool
}

func (q *Queue) pooledSize(source, candidate *Job, m *Machine, variant int) pooledCandidateSize {
	cache := q.memoryPlanning
	// The qualified variants of a stored job are stable within the pass.
	// Hypothetical jobs and fan-out pieces can have different needs under
	// the same job ID and have no shared sizing entry.
	if cache == nil || q.s.Jobs[source.ID] != source {
		return q.resolvePooledSize(candidate, m)
	}
	key := pooledSizeKey{job: source, target: m, variant: variant}
	if size, ok := cache.pooledSizes[key]; ok {
		return size
	}
	size := q.resolvePooledSize(candidate, m)
	if cache.pooledSizes == nil {
		cache.pooledSizes = map[pooledSizeKey]pooledCandidateSize{}
	}
	cache.pooledSizes[key] = size
	return size
}

func (q *Queue) resolvePooledSize(j *Job, m *Machine) pooledCandidateSize {
	n := j.Spec.Needs
	// Deferred probes persisted by an older queue still reserve the RAM
	// used by the rollout's capacity check.
	if n.MinHostMemoryGB < fleetStartProbeRAM && q.fleetStartReservation(j) != nil {
		n.MinHostMemoryGB = fleetStartProbeRAM
	}
	var extension *Extension
	if j.Spec.extensionJob() {
		extension = qualifiedExtension(j, m)
	}
	key, ref := pooledEvidenceKeyForExtension(j, m, extension)
	hostHint, deviceHint := admissionMemoryHints(j)
	if !n.cpuOnly() && m.UnifiedMemory {
		hostHint += deviceHint
	}
	evidence := q.currentMemoryEvidence()
	ramReach, _, ramKnown := q.memoryReach(m, "ram")
	pools := MemoryPools{Platform: key.Platform, KeepGB: q.pooledKeep(m), MinimumGB: n.MinHostMemoryGB, MeasuredRAM: measuredRAMOffer(m, n)}
	if extension != nil {
		if v := extension.variant(machineTarget(m)); v != nil {
			// The worker lowers this frozen variant against the resolved
			// reservation. Its biggest member cap must fit that envelope.
			pools.MinimumGB = max(pools.MinimumGB, v.Execution.Main.MemoryGB)
			for _, sidecar := range v.Execution.Sidecars {
				pools.MinimumGB = max(pools.MinimumGB, sidecar.MemoryGB)
			}
		}
	}
	if m.UnifiedMemory {
		pools.MinimumGB += n.MinDeviceMemoryGB
	}
	unified := !n.cpuOnly() && unifiedCUDA(m)
	guardedProbe := unified && q.freshMemoryPools(m, q.clock.Now()) && ramStopKeep(m, "linux") > 0
	learn := m.MemoryShadow != nil && m.MemoryShadow.stopForecast
	if pools.MeasuredRAM {
		reach, known := q.raiseReach(j, m, key, ramReach, ramKnown)
		pools.RAM = evidence.expected(key, 0, reach, known, false)
		switch pools.RAM.Evidence.Level {
		case "unknown", "platform":
			pools.RAM = memoryPoolEstimate{TypicalGB: minimumHostMemoryGB, ChargeGB: minimumHostMemoryGB, Learned: true,
				Evidence: memoryEstimateEvidence{Level: "unknown"}}
		}
	} else if learn && learnsExpectedRAM(key) {
		reach, known := q.raiseReach(j, m, key, ramReach, ramKnown)
		// A cold start without a platform sample holds live room. Keep a
		// smaller estimate when there is no sample to replace it, but never
		// make the declaration a prerequisite for starting exploration.
		cold := reach
		if ramKnown && m.HostMemoryMeasured && m.HostMemoryError == "" {
			cold = min(cold, m.FreeHostMemoryGB)
		}
		seed := 0.0
		if hostHint <= cold && len(evidence.first[key.v2().platformKey()]) == 0 {
			seed = hostHint
		}
		for _, c := range j.Copies {
			stop := c.PriorityStop
			if c.Attempt == j.Attempt && c.Machine == m.ID && stop != nil && stop.MemoryPool != nil &&
				stop.MemorySample != nil && stop.MemorySample.PeakGB <= stop.MemorySample.ExpectedGB {
				// A within-estimate stop measured the other owners on this
				// host. Recomputing a smaller cold charge would undo that hold.
				seed = max(seed, stop.MemorySample.ExpectedGB)
			}
		}
		if evidence.exact[key.v2()].Raise != nil {
			seed = 0
		}
		pools.RAM = evidence.expected(key, seed, reach, known, xpuAutoRAM(j, key, max(1, len(m.groupMembers))))
		if guardedProbe && (pools.RAM.Evidence.Level == "unknown" || pools.RAM.Evidence.Level == "platform") {
			// A worker with a qualified local pressure stop can learn beside
			// other attempts. Their remaining growth and the measured reserve
			// still have to fit at assignment and at the worker's final gate.
			pools.RAM.TypicalGB, pools.RAM.ChargeGB = minimumHostMemoryGB, minimumHostMemoryGB
		} else if pools.RAM.Evidence.Level == "unknown" {
			pools.RAM.TypicalGB, pools.RAM.ChargeGB = cold, cold
		}
		pools.RAM.Alone = legacyPoolPressureRetry(j, m)
	} else {
		seed := max(hostHint, pools.MinimumGB)
		if m.HostMemoryMeasured && m.HostMemoryError == "" && seed > m.FreeHostMemoryGB {
			seed = pools.MinimumGB
		}
		pools.RAM = q.legacyRAMSize(j, m, evidence, key, seed)
		if seed == 0 && hostHint > 0 && pools.RAM.Evidence.Level == "unknown" {
			// Unsampled workers use the existing cold custody path. Reserve
			// the measured room while probing instead of installing a cap
			// based on a guess that was already above it.
			room := max(0, m.FreeHostMemoryGB)
			pools.RAM.TypicalGB = max(pools.RAM.TypicalGB, room)
			pools.RAM.ChargeGB = max(pools.RAM.ChargeGB, room)
		}
	}
	pools.RAM.PriorPeakGB = q.priorAttemptPoolPeak(j, key)
	pools.RAM.applyMinimum(pools.RAM.PriorPeakGB)
	completedFloor := 0.0
	if unifiedCUDAProduction(j, m) {
		completedFloor = evidence.completedRAMFloor(key)
		pools.RAM.applyMinimum(completedFloor)
	}
	if j.Spec.MemoryLimitGB != nil {
		pools.LimitGB = *j.Spec.MemoryLimitGB
		if !pools.RAM.Learned || n.cpuOnly() && strings.HasPrefix(key.Platform, "linux/") {
			pools.RAM.TypicalGB = min(pools.RAM.TypicalGB, pools.LimitGB)
			pools.RAM.ChargeGB = min(pools.RAM.ChargeGB, pools.LimitGB)
			pools.RAM.PriorPeakGB = min(pools.RAM.PriorPeakGB, pools.LimitGB)
		}
	}
	if gb := j.HostMemoryOverrideGB; gb > 0 {
		pools.LimitGB = gb
		pools.RAM = memoryPoolEstimate{TypicalGB: gb, ChargeGB: gb, Learned: pools.RAM.Learned}
	}
	pools.RAM.applyMinimum(pools.MinimumGB)
	if measuredDarwinMemory(m) && darwinFloorRAM(&pools) {
		pools.RAM.Alone = true
	}
	if unified && (learn || m.Release != nil) && !guardedProbe && pools.RAM.PriorPeakGB == 0 && completedFloor == 0 {
		// Without a qualified stop, only evidence from this job or a
		// comparable workload can size a shared offer.
		switch pools.RAM.Evidence.Level {
		case "exact", "family":
		default:
			pools.RAM.Alone = true
		}
	}
	pools.RAM.capacityAt(ramReach, ramKnown)
	size := pooledCandidateSize{pools: pools}
	if !n.cpuOnly() && !m.UnifiedMemory {
		key.Pool = "card"
		count := max(1, len(m.groupMembers))
		reach, known := q.cardMemoryReach(m)
		var card memoryPoolEstimate
		switch {
		case !learn || count > 1 && !pools.MeasuredRAM:
			seed := deviceHint / float64(count)
			if known && seed > min(reach, m.FreeMemoryGB/float64(count)) {
				seed = min(reach, m.FreeMemoryGB/float64(count))
			}
			card = evidence.estimate(key, max(seed, n.MinDeviceMemoryGB/float64(count)), evidence.confidence())
			fitPoolCharge(&card, m.TotalMemoryGB/float64(count), evidence.exact[key].Lower)
		default:
			raiseReach, raiseKnown := q.raiseReach(j, m, key, reach, known)
			if needsXPUCardInputEvidence(j, key) {
				card = evidence.expectedXPUCard(j, key, ref, reach, raiseReach, raiseKnown)
			} else {
				card = evidence.expected(key, 0, raiseReach, raiseKnown, false)
			}
		}
		if pools.MeasuredRAM && card.Evidence.Level == "unknown" && card.RetryFloorGB == 0 {
			// Start a cold card attempt at its floor while it owns the card.
			card.TypicalGB, card.ChargeGB = minimumHostMemoryGB, minimumHostMemoryGB
		}
		card.applyMinimum(n.MinDeviceMemoryGB / float64(count))
		if key.Platform == "linux/xpu/discrete" && count == 1 {
			card.PriorPeakGB = q.priorAttemptPoolPeak(j, key)
		}
		card.capacityAt(reach, known)
		size.card, size.cardGB, size.hasCard = card, card.ChargeGB*float64(count), true
	}
	return size
}

// Adjacent releases froze exclusive custody even for this job's own measured
// peak. Keep its full charge and the live capacity fence when it shares.
func exclusiveRAM(p MemoryPools) bool {
	return p.RAM.Alone && !(p.Platform == "linux/cuda/unified" && p.RAM.PriorPeakGB > 0)
}

func unifiedCUDAProduction(j *Job, m *Machine) bool {
	return j.Spec.Priority == "production" && !j.Spec.Needs.cpuOnly() && unifiedCUDA(m)
}

// An interrupted or partially sampled attempt can establish what this job
// already used. It cannot train the comparable-workload estimator or qualify
// another job for shared custody.
func (q *Queue) priorAttemptPoolPeak(j *Job, key memoryEvidenceKey) float64 {
	var peak float64
	for _, c := range j.Copies {
		if c.StartedAt == nil || c.Memory == nil {
			continue
		}
		pool := &c.Memory.RAM
		if key.Pool == "card" {
			if len(c.AllocatedDevices) > 1 {
				continue // A group total cannot size one card.
			}
			pool = c.Memory.Card
		}
		if pool == nil || !validRate(pool.PeakGB) {
			continue
		}
		observedPlatform := c.Memory.Platform
		if observedPlatform == "" {
			// Older copies retain the allocated devices and their RAM peak.
			// Resolve only when the original allocation is still identifiable.
			owner := q.s.Machines[c.Machine]
			if owner == nil {
				continue
			}
			m := q.planningAllocationMachine(owner, c.AllocatedDevices)
			target := machineTarget(m)
			if j.Spec.Needs.cpuOnly() || len(c.AllocatedDevices) == 0 && owner.Devices != nil {
				target.Platform = "cpu"
			} else if len(c.AllocatedDevices) > 0 && m == owner && owner.Devices != nil {
				continue
			}
			observedPlatform = memoryPlatform(target, m.UnifiedMemory)
		}
		if observedPlatform == key.Platform {
			peak = max(peak, pool.PeakGB)
		}
	}
	return peak
}

func admissionMemoryHints(j *Job) (host, device float64) {
	n := j.Spec.Needs
	host, device = n.HostMemoryGB, n.MemoryGB
	if j.Memory != nil && j.MemoryFallback != nil {
		host, device = j.MemoryFallback.HostMemoryGB, j.MemoryFallback.MemoryGB
	}
	host = max(host, j.Spec.SizeHint.HostMemoryGB)
	device = max(device, j.Spec.SizeHint.MemoryGB)
	if n.cpuOnly() {
		return max(host, device), 0
	}
	return host, device
}

func memoryHintApplies(p memoryPoolEstimate) bool {
	switch p.Evidence.Level {
	case "hint", "unknown", "platform":
		return true
	}
	return false
}

func memoryHintsFit(j *Job, m *Machine) bool {
	host, device := admissionMemoryHints(j)
	if !pooledMemory(j) || host == 0 && device == 0 {
		return true
	}
	p := memoryPools(j)
	if !p.MeasuredRAM && memoryHintApplies(p.RAM) {
		if m.UnifiedMemory {
			host += device
		}
		if host > 0 && (!m.HostMemoryMeasured || m.HostMemoryError != "" || host > m.FreeHostMemoryGB) {
			return false
		}
	}
	return p.Card == nil || measuredCardOffer(p, m.GPU) || !memoryHintApplies(*p.Card) || device <= m.FreeMemoryGB
}

// Preserve legacy sizing and its retry floor for assignments without
// negotiated memory v2 sampling.
func (q *Queue) legacyRAMSize(j *Job, m *Machine, e *memoryEvidence, key memoryEvidenceKey, hint float64) memoryPoolEstimate {
	p := e.estimate(key, hint, e.confidence())
	if !j.Spec.Needs.cpuOnly() && p.Alone {
		prior := e.first[key.platformKey()]
		if len(prior) == 0 {
			prior = e.first[memoryEvidenceKey{Platform: memoryPlatform(ExecutionTarget{OS: machineTarget(m).OS, Platform: "cpu"}, false), Pool: "ram"}]
		}
		if p.TypicalGB == 0 && len(prior) > 0 {
			p = memoryPoolEstimate{TypicalGB: memoryMedian(prior), ChargeGB: slices.Max(prior),
				Evidence: memoryEstimateEvidence{Level: "platform", Runs: len(prior)}}
		}
		p.Alone = false
		p.TypicalGB = max(p.TypicalGB, minimumHostMemoryGB)
		p.ChargeGB = max(p.ChargeGB, p.TypicalGB)
	}
	p.Alone = p.Alone || pressureStoppedBefore(j, j.Attempt+1)
	fitPoolCharge(&p, q.poolAllowance(m), e.exact[key].Lower)
	return p
}

func (q *Queue) applyPooledSize(j *Job, m *Machine, size pooledCandidateSize) *Job {
	n, pools := j.Spec.Needs, size.pools
	if j.MemoryFallback == nil {
		j.MemoryFallback = &SizeHint{HostMemoryGB: n.HostMemoryGB, MemoryGB: n.MemoryGB}
	}
	if size.hasCard {
		pools.Card = &size.card
	}
	// The adjacent planner carries a positive scalar RAM declaration. Pool
	// accounting and the worker's cgroup use the resolved contract above.
	n.HostMemoryGB, n.MemoryGB = max(pools.RAM.ChargeGB, minimumHostMemoryGB), size.cardGB
	j.Memory, j.Spec.Needs = &pools, n
	j.MemoryEnvelope = &JobMemoryEnvelope{Machine: m.ID, Device: m.Device, Basis: pooledMemoryCapability,
		Source: "memory pool estimate", HostGB: pools.RAM.ChargeGB, DeviceGB: n.MemoryGB, LimitHostGB: pools.LimitGB}
	j.CPUDemand = q.cpuDemandFor(j, m)
	if !pools.MeasuredRAM {
		q.observeMemoryAdmission(j, m)
	}
	return j
}

// A cautious estimate above the entire pool would strand work even after all
// holders release. Use the typical estimate on that target, preserving the
// retry floor from measured shortages and the ordinary live-room check.
func fitPoolCharge(estimate *memoryPoolEstimate, allowance, lower float64) {
	floor := max(estimate.TypicalGB, 2*lower)
	if allowance > 0 && estimate.ChargeGB > allowance && floor <= allowance {
		estimate.ChargeGB = floor
	}
}

func (q *Queue) pooledBaseKeep(m *Machine) float64 {
	keep := m.hostMemoryIdleBurstGB
	if o := m.MemoryObservation; o != nil {
		keep = max(keep, o.ReserveGB)
	}
	if d := m.HostMemoryDerivation; d != nil {
		keep = max(keep, d.ReserveGB)
	}
	if p := q.s.HostMaintenance[hostID(m)].SharedHost; p != nil {
		keep = max(keep, p.InteractiveReserveGB)
	}
	return keep
}

func (q *Queue) pooledKeep(m *Machine) float64 {
	keep := q.pooledBaseKeep(m)
	if measuredDarwinMemory(m) {
		if q.dedicatedDarwinMemory(m) {
			// Dedicated nodes keep one margin (MY-63). The measured
			// recovery term covers the node when it exceeds idle variation.
			return max(keep, darwinStopKeep(m))
		}
		return max(keep, darwinStopKeep(m)+m.hostMemoryIdleBurstGB)
	}
	if measuredLinuxRAM(m) {
		keep = max(keep, max(linuxCPUStopKeep(m), ramStopKeep(m, "linux"))+m.hostMemoryIdleBurstGB)
	}
	if m.CapabilityProfile != nil && usesAttemptStopForecast(m, "ram") {
		keep = max(keep, ramStopKeep(m, m.CapabilityProfile.OS))
	}
	return keep
}

// poolAllowance is an upper bound for qualification and release planning.
// The physical-total fallback does not constrain the live admission ledger.
func (q *Queue) poolAllowance(m *Machine) float64 {
	if m.hostMemoryAllowanceActive || m.HostMemoryDerivation != nil || m.EffectiveHostMemoryBudgetGB > 0 {
		return m.EffectiveHostMemoryBudgetGB
	}
	if m.HostMemoryBudgetGB > 0 {
		return m.HostMemoryBudgetGB
	}
	if m.CapabilityProfile == nil {
		return 0
	}
	return max(0, float64(m.CapabilityProfile.SystemMemoryBytes)/(1<<30)-q.pooledKeep(m))
}

func (q *Queue) addPoolBackfillHeads(scan *placementScan, demands []*Job, live map[string]bool) {
	byHost := map[string][]*hostBackfillDemand{}
	ready := map[string]string{}
	for _, m := range scan.machines {
		host := hostID(m)
		existing := scan.hostBackfill[host]
		cpuDrain := existing != nil && existing.drain && existing.startProbe == nil && existing.job.Spec.Needs.cpuOnly()
		if workerMemoryHold(m) != nil || !live[m.ID] || existing != nil && (!cpuDrain || m.GPU == "cpu") || q.preparationActive(m) || q.preparationStopping(m) {
			continue
		}
		capacity := q.qualificationCapacity(m)
		// Project room after holders finish, while keeping today's device eligibility.
		capacity.InventoryProbe, capacity.MemoryError = m.InventoryProbe, m.MemoryError
		capacity.FreeHostMemoryGB = q.sharedHostRoom(&capacity, q.poolAllowance(m), 0)
		if terms := q.hostMemoryTerms(m); terms != nil && !hostHasUnifiedCUDA(m) {
			// The ledger already credits the measured part of current charges.
			// A larger configured allowance cannot free other physical RAM.
			capacity.FreeHostMemoryGB = min(capacity.FreeHostMemoryGB, terms.CapacityGB)
		}
		for _, j := range demands {
			if !q.placementAllowed(j, m) || !q.preemptionPlacementAllows(j, m) || q.preemptionReleasesPending(j) || !q.checkpointReady(j, m) || q.environmentFailureBlocked(j, m) {
				continue
			}
			for _, candidate := range q.memoryCandidates(j, m) {
				if !pooledMemory(candidate) || !environmentReady(candidate, m) || q.capReasonFor(candidate, m) != "" ||
					!q.poolBackfillHeadFits(candidate, &capacity) {
					continue
				}
				if cpuDrain {
					// A CPU resume must preserve a card-ready accelerator's turn,
					// including the pull on which its last required core frees.
					// Keep all the live gates except current CPU occupancy.
					room := *m
					room.FreeCPUCores = m.EffectiveCPUCores
					if candidate.Spec.Needs.cpuOnly() || !q.hostBackfillBefore(candidate, existing.job, m) ||
						q.variantParityHold(candidate, m) != nil || !q.immediateProjectionFits(candidate, &room, scan) || !q.poolCustodyAllows(candidate, m) {
						continue
					}
				}
				if !cpuDrain && q.immediateProjectionFits(candidate, m, scan) && q.poolCustodyAllows(candidate, m) {
					if first, ok := ready[j.ID]; !ok {
						ready[j.ID] = host
					} else if first != host {
						ready[j.ID] = ""
					}
					if !candidate.Spec.Needs.cpuOnly() || hostHasUnifiedCUDA(m) {
						byHost[host] = append(byHost[host], &hostBackfillDemand{job: candidate, machine: m, pooled: true, readyCard: true})
					}
					continue
				}
				byHost[host] = append(byHost[host], &hostBackfillDemand{job: candidate, machine: m, pooled: true, cpuDrain: existing})
			}
		}
	}
	for host, choices := range byHost {
		var stages []*hostBackfillDemand
		choices = slices.DeleteFunc(choices, func(c *hostBackfillDemand) bool {
			first, available := ready[c.job.ID]
			return available && (!c.readyCard || first != host)
		})
		for _, c := range choices {
			if c.job.Spec.After != nil {
				stages = append(stages, c)
			}
		}
		var head *hostBackfillDemand
		for _, c := range choices {
			if head == nil || q.hostBackfillBefore(c.job, head.job, c.machine) {
				head = c
			}
		}
		if head == nil {
			continue
		}
		root := head
		if freshPipelineRoot(root.job) {
			for _, c := range stages {
				if q.pipelineStagePrecedes(c.job, root.job) && (head == root || q.plannerPrecedes(c.job, head.job, c.machine)) {
					head = c
				}
			}
		}
		if head != root {
			head.fairHead = root
		}
		scan.hostBackfill[host] = head
	}
}

func (q *Queue) poolBackfillHeadFits(j *Job, capacity *Machine) bool {
	if hostHasUnifiedCUDA(capacity) {
		// The live RAM shortage may be the reason this job needs a turn.
		// Keep the learned floor and structural checks in this projection.
		copy, pools := *j, memoryPools(j)
		pools.RAM.capacityAt(capacity.FreeHostMemoryGB, true)
		copy.Memory = &pools
		j = &copy
	}
	return q.fits(j, capacity, capacity.FreeMemoryGB)
}

func (q *Queue) poolBackfillFits(j *Job, m *Machine, head *hostBackfillDemand) bool {
	headPools := memoryPools(head.job)
	pool := headPools.RAM
	if exclusiveRAM(headPools) {
		return false
	}
	need := hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB)
	if pooledMemory(j) {
		pools := memoryPools(j)
		if exclusiveRAM(pools) {
			return false
		}
		need = pools.RAM.ChargeGB
	}
	if jobCPUCharge(j, m) > max(0, m.FreeCPUCores-jobCPUCharge(head.job, head.machine)) {
		return q.finishesBeforePoolStart(j, m, head)
	}
	if measuredLinuxRAM(m) {
		// The worker's commitments are the only RAM accounting on this
		// route. Use the measured release forecast for smaller backfill.
		return q.finishesBeforePoolStart(j, m, head)
	}
	capacity := *m
	allowance := q.poolAllowance(head.machine)
	surplus := allowance - pool.ChargeGB
	budget := q.sharedHostRoom(&capacity, q.poolAllowance(m), 0) - pool.ChargeGB
	ledger := q.hostMemoryLedgers[m.ID]
	if ledger == nil {
		return false
	}
	projected := ledger.SignedRoomGB - pool.ChargeGB
	lateOversized := false
	for _, holder := range ledger.Owners {
		if holder.Execution != nil {
			running := q.s.Jobs[holder.Execution.ID]
			if running != nil && running.AssignedAt != nil && running.Attempt == holder.Execution.Attempt &&
				running.Machine == holder.Machine && running.Session == holder.Session {
				// A holder whose admission charge alone exceeds the head's
				// surplus must release even if it started after the head queued.
				// Use the frozen charge so growth by a backfiller never earns
				// a fresh budget for the next backfiller.
				beforeHead := running.AssignedAt.Before(head.job.WaitingSince)
				oversized := !beforeHead && holder.Kind == "attempt" && ledger.AvailableKnown && allowance > 0 &&
					pooledMemory(running) && memoryPools(running).RAM.ChargeGB > surplus
				if beforeHead || oversized {
					lateOversized = lateOversized || oversized
					projected += holder.ChargeGB
					continue
				}
			}
		}
		budget -= holder.ChargeGB
	}
	if lateOversized {
		budget = min(budget, surplus, projected)
	}
	return need <= budget || q.finishesBeforePoolStart(j, m, head)
}

func (q *Queue) finishesBeforePoolStart(j *Job, m *Machine, head *hostBackfillDemand) bool {
	if len(q.s.WorkObservations) == 0 || !backfillFiniteExecution(j) || j.Spec.Resumable && j.Attempt > 0 {
		return false
	}
	now := q.clock.Now()
	if !head.poolStartChecked {
		head.poolStart = q.poolRAMStart(head, now)
		head.poolStartChecked = true
	}
	if !head.poolStart.After(now) {
		return false
	}
	// Key the estimate on the resolved candidate and its actual target, like
	// beginWorkTiming. A different variant or card cannot lend its duration.
	candidate := *j
	candidate.Machine, candidate.Session = m.ID, m.Session
	candidate.AllocatedDevices = nil
	if !j.Spec.Needs.cpuOnly() && m.Devices != nil {
		candidate.AllocatedDevices = targetDevices(m)
	}
	key, reason := q.workObservationKey(&candidate)
	if key == nil || reason != "" {
		return false
	}
	seconds, known := q.lastAcceptedSeconds(key)
	return known && seconds <= head.poolStart.Sub(now).Seconds() &&
		q.fits(j, m, m.FreeMemoryGB) && q.batchSlotFree(m, j) && q.poolCustodyAllows(j, m)
}

// Forecast when the head's RAM can fit from signed live room. Other
// admission gates still decide whether it can actually start at that time.
func (q *Queue) poolRAMStart(head *hostBackfillDemand, now time.Time) time.Time {
	type release struct {
		at time.Time
		gb float64
	}
	var releases []release
	m := head.machine
	room := m.FreeHostMemoryGB - m.hostReservationDebtGB
	add := func(e Execution, machine, session string, gb float64) bool {
		j := q.s.Jobs[e.ID]
		if j == nil || j.Attempt != e.Attempt || j.Machine != machine || j.Session != session || j.AssignedAt == nil {
			// A retained release without a matching assignment could be a
			// backfill. Its unknown age cannot establish a later window.
			return false
		}
		if measuredLinuxRAM(m) {
			gb = q.jobRelease(m, j)
		}
		if !j.AssignedAt.Before(head.job.WaitingSince) {
			// Measure the original window with later admissions removed.
			// An overrun must not make room for another timed backfill.
			room += gb
		} else if end := q.poolHolderEnd(j, now); !end.IsZero() {
			releases = append(releases, release{end, gb})
		}
		return true
	}
	if measuredLinuxRAM(m) {
		if m.HostMemory == nil {
			return time.Time{}
		}
		for _, o := range q.hostObligations(hostID(m)) {
			r := o.Result
			if !o.Preparation && o.Launch == nil && !add(r.Execution, r.Machine, r.Session, 0) {
				return time.Time{}
			}
		}
	} else {
		ledger := q.hostMemoryLedgers[m.ID]
		if ledger == nil || !ledger.AvailableKnown {
			return time.Time{}
		}
		room = ledger.SignedRoomGB
		for _, holder := range ledger.Owners {
			if holder.Execution != nil && !add(*holder.Execution, holder.Machine, holder.Session, holder.ChargeGB) {
				return time.Time{}
			}
		}
	}
	need := head.job.Spec.Needs.HostMemoryGB
	if room >= need {
		return now
	}
	slices.SortFunc(releases, func(a, b release) int { return a.at.Compare(b.at) })
	for _, r := range releases {
		room += r.gb
		if room >= need {
			if r.at.Before(now) {
				return now
			}
			return r.at
		}
	}
	return time.Time{}
}

// Credit only a started, current attempt's recorded duration. Invalidation
// of its observation or loss of its owning session leaves the charge held.
func (q *Queue) poolHolderEnd(j *Job, now time.Time) time.Time {
	t := j.Timing
	if j.State != "running" || cancelled(j) || j.ReleaseConfirmed || j.StartedAt == nil || now.Before(*j.StartedAt) ||
		t == nil || t.Reason != "" || t.Key == nil || t.LastAcceptedSeconds == nil || !validRate(*t.LastAcceptedSeconds) ||
		t.Execution != (Execution{ID: j.ID, Attempt: j.Attempt}) || t.Machine != j.Machine || t.Session != j.Session ||
		!q.workerFresh(q.s.Machines[j.Machine], now) {
		return time.Time{}
	}
	key, reason := q.workObservationKey(j)
	if key == nil || reason != "" || *key != *t.Key {
		return time.Time{}
	}
	duration := time.Duration(*t.LastAcceptedSeconds * float64(time.Second))
	if _, ok := q.lastAcceptedSeconds(key); !ok || duration <= 0 {
		return time.Time{}
	}
	return j.StartedAt.Add(duration)
}

func (q *Queue) poolCapacityFailure(j *Job, m *Machine) string {
	pools := memoryPools(j)
	allowance := q.poolAllowance(m)
	if pools.RAM.Learned {
		if reach, owners, known := q.memoryReach(m, "ram"); known &&
			(pools.RAM.ChargeGB > reach || pools.RAM.RetryFloorGB > 0 && pools.RAM.RetryFloorGB >= reach) {
			return memoryCapacityReason("RAM", pools.RAM, reach, owners)
		}
	} else if (allowance > 0 || m.HostMemoryBudgetMeasured) && j.Spec.Needs.HostMemoryGB > allowance {
		return fmt.Sprintf("RAM needs %.3f GiB (typical %.3f GiB); host allowance %.3f GiB", j.Spec.Needs.HostMemoryGB, pools.RAM.TypicalGB, allowance)
	}
	if p := pools.Card; p != nil {
		reach, known := q.cardMemoryReach(m)
		if p.Learned && known && (p.ChargeGB > reach || p.RetryFloorGB > 0 && p.RetryFloorGB >= reach) {
			return memoryCapacityReason("card", *p, reach, 0)
		}
		if m.TotalMemoryGB > 0 && j.Spec.Needs.MemoryGB > m.TotalMemoryGB {
			return fmt.Sprintf("card needs %.3f GiB (typical %.3f GiB); card allowance %.3f GiB", p.ChargeGB, p.TypicalGB, reach)
		}
	}
	return ""
}

func (q *Queue) poolCustodyWaitingReason(j *Job, m *Machine) string {
	candidateAlone := q.poolCustodyCandidateAlone(j, m)
	var holders []string
	for _, o := range q.hostObligations(hostID(m)) {
		if !q.poolCustodyConflicts(j, m, o) {
			continue
		}
		switch {
		case o.Preparation:
			holders = append(holders, "worker preparation")
		case candidateAlone:
			holders = append(holders, fmt.Sprintf("job %s attempt %d", o.Result.ID, o.Result.Attempt))
		default:
			holders = append(holders, fmt.Sprintf("job %s attempt %d (%s)", o.Result.ID, o.Result.Attempt, q.poolCustodyHolderNote(j, m, o)))
		}
	}
	if len(holders) == 0 {
		return ""
	}
	slices.Sort(holders)
	waiting := strings.Join(slices.Compact(holders), ", ")
	// Name the side that needs the pool alone (#2652): this job, or a holder.
	// Exclusivity has several causes and the sizing keeps none of them, so
	// the wording states the requirement and adds only what the history shows.
	if candidateAlone {
		return "memory pool custody: " + poolCustodyAloneWhy(j, m) + "; waiting for " + waiting + " to release it"
	}
	return "memory pool custody: waiting for " + waiting
}

func poolCustodyAloneWhy(j *Job, m *Machine) string {
	why := "this job's sizing requires its memory pool alone"
	if pressureStoppedBefore(j, j.Attempt+1) || legacyPoolPressureRetry(j, m) {
		why += " (an earlier attempt was stopped for memory pressure)"
	}
	return why
}

// poolCustodyCandidateAlone mirrors the candidate side of poolCustodyConflicts.
func (q *Queue) poolCustodyCandidateAlone(j *Job, m *Machine) bool {
	pools := memoryPools(j)
	if pools.MeasuredRAM && measuredDarwinMemory(m) {
		return pools.RAM.Alone || darwinFloorRAM(&pools)
	}
	return exclusiveRAM(pools) || pools.Card != nil && pools.Card.Alone
}

// poolCustodyHolderNote mirrors the holder side of poolCustodyConflicts for a
// candidate that could share. On measured macOS an unreleased execution
// without a matching sizing record conflicts because the queue can't tell
// whether it needs the pool alone, not because it is known to.
func (q *Queue) poolCustodyHolderNote(j *Job, m *Machine, o HostObligation) string {
	const unknown = "no matching sizing record, so whether it needs the pool alone is unknown"
	if memoryPools(j).MeasuredRAM && measuredDarwinMemory(m) {
		r := o.Result
		peer := q.s.Jobs[r.ID]
		if peer == nil {
			return unknown
		}
		for _, c := range peer.Copies {
			if c.Attempt == r.Attempt && c.Machine == r.Machine && c.Session == r.Session {
				return "holds the pool alone"
			}
		}
		if r.Attempt != peer.Attempt || r.Machine != peer.Machine || r.Session != peer.Session {
			return unknown
		}
	}
	return "holds the pool alone"
}

func (q *Queue) poolCustodyAllows(j *Job, m *Machine) bool {
	if !pooledMemory(j) {
		return true
	}
	for _, obligation := range q.hostObligations(hostID(m)) {
		if q.poolCustodyConflicts(j, m, obligation) {
			return false
		}
	}
	return true
}

// Offers from before the exclusivity rule may still hold the floor without
// having set Alone. Use the frozen sizing evidence until that attempt releases.
func darwinFloorRAM(p *MemoryPools) bool {
	return p != nil && p.MeasuredRAM && p.RAM.ChargeGB == minimumHostMemoryGB &&
		(p.RAM.Evidence.Level == "unknown" || p.RAM.Evidence.Level == "platform")
}

func (q *Queue) poolCustodyConflicts(j *Job, m *Machine, obligation HostObligation) bool {
	if obligation.Result.ID == j.ID {
		return false
	}
	if obligation.Launch != nil && (!obligation.Launch.Started || obligation.Launch.Kind == "copy") {
		return false // A preparation offer or background copy holds no execution pool.
	}
	pools := memoryPools(j)
	if pools.MeasuredRAM && measuredDarwinMemory(m) {
		if pools.RAM.Alone || darwinFloorRAM(&pools) {
			return true
		}
		if obligation.Preparation {
			return false
		}
		r := obligation.Result
		peer := q.s.Jobs[r.ID]
		if peer == nil {
			return true // No frozen sizing for this unreleased execution.
		}
		for _, c := range peer.Copies {
			if c.Attempt == r.Attempt && c.Machine == r.Machine && c.Session == r.Session {
				return darwinFloorRAM(c.Memory)
			}
		}
		return r.Attempt != peer.Attempt || r.Machine != peer.Machine || r.Session != peer.Session || darwinFloorRAM(peer.Memory)
	}
	peer := q.s.Jobs[obligation.Result.ID]
	return exclusiveRAM(pools) || peer != nil && (pooledMemory(peer) && exclusiveRAM(memoryPools(peer)) ||
		pools.Card != nil && pools.Card.Alone && batchOnTarget(peer, m))
}

// Exclusivity is part of the ordinary release plan. The final offer still
// checks real custody and waits for each selected release to be confirmed.
func (q *Queue) planPoolCustody(j *Job, m *Machine, plan *placementPlan) bool {
	for _, obligation := range q.hostObligations(hostID(m)) {
		// The ordinary planner handles preparation releases and the final
		// admission gate still checks their custody.
		if obligation.Preparation || !q.poolCustodyConflicts(j, m, obligation) {
			continue
		}
		r := obligation.Result
		peer := q.s.Jobs[r.ID]
		if peer == nil || peer.Attempt != r.Attempt || peer.Session != r.Session || peer.Machine != r.Machine ||
			!batchReservesCapacity(peer) || !q.batchPreemptible(peer, j.Spec) && plan.yields[peer.ID] == nil {
			return false
		}
		plan.addJob(peer)
	}
	return true
}

func pooledFootprint(sample hostMemorySample, unified bool) float64 {
	if sample.footprintGB > 0 {
		return sample.footprintGB
	}
	if unified {
		return sample.gb + sample.deviceGB
	}
	return sample.gb
}

func pooledHostCharge(j *Job, m *Machine, sample hostMemorySample, now time.Time, charge float64) (held, pending float64) {
	if pooledMemory(j) {
		charge = memoryPools(j).RAM.ChargeGB
	} else if j.MemoryEnvelope != nil {
		charge = j.MemoryEnvelope.HostGB
	}
	current := pooledFootprint(sample, unifiedCUDA(m))
	held = max(charge, sample.peakGB, current, retainedHostCharge(j))
	if j.Memory != nil {
		held = max(held, j.Memory.RAM.PeakGB)
	}
	if !sample.freshAt(now) {
		current = 0
	}
	return held, max(0, held-current)
}

func retainPoolPeaks(j *Job, host, device float64) {
	if j.Memory == nil {
		return
	}
	p := *j.Memory
	update := func(pool memoryPoolEstimate, peak float64) memoryPoolEstimate {
		pool.PeakGB = max(pool.PeakGB, peak)
		pool.HeldGB = max(pool.PeakGB, pool.ChargeGB)
		return pool
	}
	p.RAM = update(p.RAM, host)
	if p.Card != nil {
		card := update(*p.Card, device)
		if p.RAM == j.Memory.RAM && card == *p.Card {
			return
		}
		p.Card = &card
	} else if p.RAM == j.Memory.RAM {
		return
	}
	j.Memory = &p
}

func (q *Queue) recordLegacyPoolEvidence(j *Job, r Result) {
	pressure := j.Reason == memoryPressureCause || r.ExecutionCause != nil && r.ExecutionCause.Class == memoryPressureCause
	if q.memoryEvidence == nil || r.ReleaseOnly || r.MemoryPeak == nil || j.StartedAt == nil || !r.Success && !r.OutOfMemory && !pressure {
		return
	}
	m := allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
	if m == nil {
		return
	}
	key := pooledEvidenceKey(j, m)
	limited := r.OutOfMemory || pressure || pooledSampleLimited(r.MemoryPeak)
	points := appendProjectedMemoryPeaks(nil, key, memoryEvidencePoint{At: q.clock.Now(), Limited: limited}, r.MemoryPeak)
	if j.Memory != nil {
		for _, point := range points {
			if point.Key.Pool == "ram" {
				retainPoolPeaks(j, point.Peak, 0)
			} else {
				retainPoolPeaks(j, 0, point.Peak)
			}
		}
	}
	if len(points) == 0 {
		return
	}
	evidence := q.stagedMemoryEvidence()
	for _, point := range points {
		if point.Key.Pool == "card" && m.MemoryShadow != nil && m.MemoryShadow.stopForecast {
			continue
		}
		if pooledMemory(j) {
			pools := memoryPools(j)
			estimate := pools.RAM
			if point.Key.Pool == "card" && pools.Card != nil {
				estimate = *pools.Card
			}
			if point.Key.Pool == "ram" {
				evidence.observeFeedback(estimate.ChargeGB, point.Peak, pressure || r.OutOfMemory, r.Success && !limited)
			}
			if pressure && point.Peak <= estimate.ChargeGB {
				continue // A bystander stop provides no new estimate.
			}
		}
		evidence.observe(point)
	}
}

func (q *Queue) stagedMemoryEvidence() *memoryEvidence {
	if q.simulation {
		return q.memoryEvidence
	}
	if q.memoryEvidencePending == nil {
		q.memoryEvidencePending = q.memoryEvidence.stage()
	}
	return q.memoryEvidencePending
}

func pooledSampleLimited(p *AttemptMemoryPeak) bool {
	e := p.Events
	return memoryValue(p.SwapGB) > 0 || p.Pressure != nil && p.Pressure.CgroupSwapOutPages > 0 || e != nil && (e.Max > 0 || e.OOM > 0 || e.OOMKill > 0 || e.OOMGroupKill > 0)
}

func (q *Queue) requeueLegacyMemoryPressure(j *Job) {
	e := q.memoryEvidencePending
	if e == nil {
		e = q.memoryEvidence
	}
	var routes int
	var largestLowerBound float64
	if e != nil {
		for _, m := range q.plannerMachines() {
			if !q.jobAllowsMachine(j, m.ID) || !memorySizingTargetFits(j, m) || !toolsFit(j, m) || !nativeNetworkFits(j, m) {
				continue
			}
			key := pooledEvidenceKey(j, m)
			lower := e.exact[key].Lower
			allowance := q.poolAllowance(m)
			if workerMemoryHold(m) != nil {
				continue
			}
			card := key
			card.Pool = "card"
			cardLower := 0.0
			if !j.Spec.Needs.cpuOnly() && !m.UnifiedMemory {
				cardLower = e.exact[card].Lower
			}
			if (allowance <= 0 || 2*lower <= allowance) && (cardLower == 0 || 2*cardLower <= m.TotalMemoryGB) {
				q.requeue(j, memoryPressureCause, false)
				return
			}
			routes++
			largestLowerBound = max(largestLowerBound, lower, cardLower)
		}
	}
	if routes == 0 {
		q.requeue(j, memoryPressureCause, false)
		return
	}
	j.State, j.DiagnosticCode = "failed", "memory_capacity"
	j.Reason = fmt.Sprintf("memory_capacity: %.3f GiB measured under memory pressure, and the retry charge exceeds every eligible memory pool", largestLowerBound)
}

// HostRAMGate pairs the physical read with the worker's competing custody at
// that read. The queue adds its assignments that the gate's check-in did not
// report, and keeps its independent ledger and exact-release checks.
type HostRAMGate struct {
	RawGB       float64 `json:"raw_gb"`
	HeldGB      float64 `json:"held_gb"`
	PendingGB   float64 `json:"pending_gb"`
	Unavailable bool    `json:"unavailable,omitempty"`
}

func (s HostRAMGate) valid() bool {
	return validMemoryValue(s.RawGB) && validMemoryValue(s.HeldGB) && validMemoryValue(s.PendingGB) && s.PendingGB <= s.HeldGB
}

func (s HostRAMGate) available(m *Machine, keep float64) float64 {
	if budget := m.HostMemoryBudgetGB; budget > 0 || m.HostMemoryBudgetMeasured {
		return min(s.RawGB, budget-max(0, s.HeldGB-s.PendingGB)+keep)
	}
	return s.RawGB
}

func (s HostRAMGate) check(m *Machine, pools MemoryPools, known bool) error {
	return checkMemoryPool(pools.launchRAMGB(), s.available(m, pools.KeepGB), pools.KeepGB, s.PendingGB, known)
}

func (s HostRAMGate) physicalRoom(keep float64) float64 {
	return s.RawGB - keep - s.PendingGB
}

// hostRAMGateAfter reports whether the worker's gate was read after it held any
// attempt of j: the check-in's attempt snapshot precedes its RAM probe, and an
// attempt leaves that snapshot only after the queue acknowledged its result.
// An earlier gate can carry j's own charge or predate j's refusal.
func hostRAMGateAfter(worker *Machine, j *Job) bool {
	if worker == nil || worker.HostRAMGate == nil || worker.hostRAMGateSeen == nil {
		return false // Unknown after a queue restart until the next check-in.
	}
	for key := range worker.hostRAMGateSeen {
		if key.job == j.ID {
			return false
		}
	}
	return true
}

// workerRAMGateFor is the worker's latest gate for a pooled job, plus the
// queue's assignments on that worker that the gate's check-in did not report.
func (q *Queue) workerRAMGateFor(j *Job, m *Machine) (worker *Machine, gate HostRAMGate, known, ok bool) {
	if !pooledMemory(j) || memoryPools(j).MeasuredRAM {
		return nil, gate, false, false
	}
	worker = q.s.Machines[m.ID]
	if worker == nil || worker.Session != m.Session || !hostRAMGateAfter(worker, j) {
		// Older workers remain subject to the ordinary queue ledger. A gate
		// read while the worker held j is fenced by launchCapacityBlocked.
		return nil, gate, false, false
	}
	gate = *worker.HostRAMGate
	for _, o := range q.hostObligations(hostID(worker)) {
		r := o.Result
		if o.Launch != nil || o.Preparation || r.ID == j.ID ||
			r.Machine != worker.ID || r.Session != worker.Session || worker.hostRAMGateSeen[attemptKey{r.ID, r.Attempt, r.Session}] {
			continue
		}
		peer := q.s.Jobs[r.ID]
		if peer == nil || peer.Attempt != r.Attempt || !batchReservesCapacity(peer) {
			continue
		}
		// Nothing of an unreported attempt is resident in the gate's reading.
		owner := allocationMachine(worker, peer.AllocatedDevices)
		held, pending := pooledHostCharge(peer, owner, hostMemorySample{}, q.clock.Now(), hostNeed(owner, peer.Spec.Needs.MemoryGB, peer.Spec.Needs.HostMemoryGB))
		gate.HeldGB, gate.PendingGB = gate.HeldGB+held, gate.PendingGB+pending
	}
	known = worker.HostMemoryMeasured && worker.HostMemoryError == "" && !gate.Unavailable
	return worker, gate, known, true
}

// workerRAMShortfall is how far the gate is short of the job's full demand,
// for release planning. The measured startup repeat is excluded: it delays a
// re-offer but never stops other work.
func (q *Queue) workerRAMShortfall(j *Job, m *Machine) float64 {
	worker, gate, known, ok := q.workerRAMGateFor(j, m)
	if !ok || !known {
		return 0
	}
	pools := memoryPools(j)
	return max(0, pools.launchRAMGB()+pools.KeepGB+gate.PendingGB-gate.available(worker, pools.KeepGB))
}

func (q *Queue) workerRAMGate(j *Job, m *Machine) error {
	worker, gate, known, ok := q.workerRAMGateFor(j, m)
	if !ok {
		return nil
	}
	pools := memoryPools(j)
	if err := gate.check(worker, pools, known); err != nil {
		return err
	}
	if wait := j.LaunchCapacityWait[targetKey(m)]; wait.Session == m.Session && wait.Admission != nil && wait.Admission.StartupGB > 0 {
		// Repeat the full launch requirement after budgeting for the measured
		// native startup loss. The allowance already charges the full attempt.
		return checkMemoryPool(pools.launchRAMGB()+wait.Admission.StartupGB, gate.RawGB, pools.KeepGB, gate.PendingGB, known)
	}
	return nil
}

func checkMemoryPool(typical, available, keep, pending float64, known bool) error {
	if known && typical <= available-keep-pending {
		return nil
	}
	detail := AdmissionDetail{Subcheck: memoryWaitReason, Unit: "GiB", Required: typical, Unavailable: !known, KeepGB: keep, HeldGB: pending}
	if known {
		detail.Available = &available
	}
	return &admissionError{detail}
}

func localPooledAdmission(w Worker, jobs []Job, next Job, preparationCores []int) error {
	pools := memoryPools(&next)
	nextTarget := localJobMachine(w, next)
	darwin := pools.MeasuredRAM && machineTarget(&nextTarget).OS == "darwin"
	cores := frozenCPUCharge(&next)
	for _, n := range preparationCores {
		cores += n
	}
	var held, pending float64
	for _, j := range jobs {
		if j.ReleaseConfirmed {
			continue
		}
		cores += frozenCPUCharge(&j)
		owner := allocationMachine(&w.Machine, j.AllocatedDevices)
		sample, now := w.hostMemorySamples[jobKey(j)], w.Clock.Now()
		charge, growth := attemptRAMCommitment(&j, owner, sample, now, localJobHostNeed(w, j))
		held += charge
		pending += growth
		if !next.Spec.Needs.cpuOnly() && !j.Spec.Needs.cpuOnly() && (!sharesDevice(&next, nextTarget.GPU) || !sharesDevice(&j, owner.GPU)) &&
			slices.ContainsFunc(attemptCards(next, w.Machine), func(id string) bool { return slices.Contains(attemptCards(j, w.Machine), id) }) {
			return refuseAdmission("local_device_reservation", "slots", 1, 0, false)
		}
		if exclusiveRAM(pools) || darwin && (darwinFloorRAM(&pools) || darwinFloorRAM(j.Memory)) ||
			!darwin && pooledMemory(&j) && exclusiveRAM(memoryPools(&j)) {
			return checkMemoryPool(pools.RAM.TypicalGB, 0, 0, pending, false)
		}
	}
	capacity, reason := cpuCapacity(&w.Machine)
	if reason != "" || cores > capacity {
		return refuseAdmission("aggregate_cpu_allowance", "cores", float64(cores), float64(capacity), reason != "")
	}
	if w.Machine.MaxJobs > 0 && len(jobs) >= w.Machine.MaxJobs {
		return refuseAdmission("local_max_jobs", "jobs", float64(len(jobs)+1), float64(w.Machine.MaxJobs), false)
	}
	if err := w.checkJobRAMWithReservations(context.Background(), next, held, pending); err != nil {
		return err
	}
	if pools.Card == nil {
		return nil
	}
	for _, id := range attemptCards(next, w.Machine) {
		var used, held float64
		measured := measuredCardOffer(pools, nextTarget.GPU)
		for _, j := range jobs {
			if !j.ReleaseConfirmed && !j.Spec.Needs.cpuOnly() && slices.Contains(attemptCards(j, w.Machine), id) {
				sample := w.hostMemorySamples[jobKey(j)]
				if measured {
					commitment, pending := sampledCardCommitment(&j, sample, id, w.Clock.Now())
					used, held = used+commitment, held+pending
				} else {
					used += max(deviceShareGB(&j), sample.devicePeakGB)
				}
			}
		}
		index := slices.IndexFunc(w.Machine.Devices, func(d MachineDevice) bool { return d.ID == id })
		if index < 0 {
			return checkMemoryPool(pools.Card.TypicalGB, 0, 0, used, false)
		}
		card := w.Machine.Devices[index]
		if measured {
			if err := w.checkMeasuredCard(context.Background(), card, pools.Card.TypicalGB, used, held); err != nil {
				return err
			}
			continue
		}
		free := max(0, card.BudgetGB-used)
		if card.MemoryMeasured {
			free = min(free, card.FreeMemoryGB)
		}
		free = max(0, free-w.cardStopReserve(card))
		if err := checkMemoryPool(pools.Card.TypicalGB, free, 0, 0, card.MemoryMeasured || card.MemoryMode == "fixed" && card.BudgetGB > 0); err != nil {
			return err
		}
	}
	return nil
}

func memoryIntent(j *Job) *Job {
	copy := *j
	copy.MemoryEnvelope = nil
	copy.Spec.Needs.Memory = ""
	n := &copy.Spec.Needs
	n.HostMemoryGB = max(n.HostMemoryGB, minimumHostMemoryGB, j.Spec.Run.MemoryGB)
	for _, side := range j.Spec.Run.Sidecars {
		n.HostMemoryGB = max(n.HostMemoryGB, side.MemoryGB)
	}
	n.MemoryGB = max(n.MemoryGB, j.DeviceMemoryFloorGB)
	return &copy
}

const declareMemory = "declare positive memory_gb (host RAM for CPU work, GPU memory otherwise)"

// A plain job that states no usable memory figure, judged on normalized needs
// as Validate does. Partial figures stay hints, as with an explicit auto.
func (s Spec) memoryOmitted() bool {
	if normalizeResources(&s) != nil {
		return false // Submission reports the invalid field itself.
	}
	n := s.Needs
	return !s.extensionJob() && n.Memory == "" && (!n.cpuOnly() && n.MemoryGB <= 0 || n.cpuOnly() && n.HostMemoryGB <= 0)
}

// Omitted memory means auto: agents state needs, Mycelium learns footprints.
func (q *Queue) defaultMemory(s *Spec) error {
	if !s.memoryOmitted() {
		return nil
	}

	s.Needs.Memory = "auto"
	return nil
}

// Plain jobs share memory evidence by project and name, extension jobs by
// extension and work type, across configurations. It only bounds a first run.
func memoryFamily(j *Job) string {
	if j.Spec.extensionJob() {
		digest := ""
		if j.Extension != nil {
			digest = j.Extension.Digest
		}
		work := j.Spec.workType()
		if j.Spec.ExtensionCheck != nil {
			work = "check:" + work // checks and workloads learn separately (#618)
		}
		return identityHash(struct{ Extension, Work string }{digest, work})
	}
	return identityHash(struct{ Project, Name string }{j.Spec.Project, j.Spec.Name})
}
