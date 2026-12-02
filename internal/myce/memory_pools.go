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
	RAM       memoryPoolEstimate  `json:"ram"`
	Card      *memoryPoolEstimate `json:"card,omitempty"`
	Platform  string              `json:"platform,omitempty"`
	KeepGB    float64             `json:"keep_gb"`
	LimitGB   float64             `json:"limit_gb,omitempty"`
	MinimumGB float64             `json:"minimum_gb,omitempty"`
	// Always true. The adjacent release's workers read it to apply the
	// measured rule; nothing in this release branches on it.
	MeasuredRAM bool `json:"measured_ram,omitempty"`
}

func (p MemoryPools) capacityWait() bool {
	return p.RAM.CapacityWait || p.Card != nil && p.Card.CapacityWait
}

func pooledMemory(j *Job) bool {
	return j.Memory != nil
}

func memoryPools(j *Job) MemoryPools {
	if j.Memory != nil {
		return *j.Memory
	}
	return MemoryPools{}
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
	evidence := q.currentMemoryEvidence()
	ramReach, _, ramKnown := q.memoryReach(m, "ram")
	pools := MemoryPools{Platform: key.Platform, KeepGB: q.pooledKeep(m), MinimumGB: n.MinHostMemoryGB, MeasuredRAM: true}
	// The worker lowers the native members against the resolved E, so the
	// biggest member cap must fit it.
	pools.MinimumGB = max(pools.MinimumGB, memberCapGB(j.Spec.Run.MemoryGB, j.Spec.Run.Sidecars, j.Spec.Execution))
	if extension != nil {
		if v := extension.variant(machineTarget(m)); v != nil {
			pools.MinimumGB = max(pools.MinimumGB, memberCapGB(0, nil, &v.Execution))
		}
	}
	if m.UnifiedMemory {
		pools.MinimumGB += n.MinDeviceMemoryGB
	}
	// MY-60: E is the largest clean peak of this work, or a raise after a
	// stop. Without one, the first run starts at its floor.
	reach, known := q.raiseReach(j, m, key, ramReach, ramKnown)
	pools.RAM = evidence.expected(key, reach, known, xpuAutoRAM(j, key, max(1, len(m.groupMembers))))
	// A prior attempt's measured peak floors its retry (#2591).
	pools.RAM.PriorPeakGB = q.priorAttemptPoolPeak(j, key)
	measuredFloor := pools.RAM.PriorPeakGB
	if unifiedCUDAProduction(j, m) {
		// Unified CUDA production inherits comparable completed peaks (#2599).
		measuredFloor = max(measuredFloor, evidence.completedRAMFloor(key))
	}
	pools.RAM.applyMinimum(measuredFloor)
	if j.Spec.MemoryLimitGB != nil {
		pools.LimitGB = *j.Spec.MemoryLimitGB
		if n.cpuOnly() && strings.HasPrefix(key.Platform, "linux/") {
			// The kernel contains this job at its limit, so E never needs more.
			pools.RAM.TypicalGB = min(pools.RAM.TypicalGB, pools.LimitGB)
			pools.RAM.ChargeGB = min(pools.RAM.ChargeGB, pools.LimitGB)
			pools.RAM.PriorPeakGB = min(pools.RAM.PriorPeakGB, pools.LimitGB)
		}
	}
	pools.RAM.applyMinimum(pools.MinimumGB)
	if !n.cpuOnly() && unifiedCUDA(m) && (m.MemoryShadow != nil && m.MemoryShadow.stopForecast || m.Release != nil) &&
		ramStopKeep(m, "linux") == 0 && !validRate(measuredFloor) {
		// #2623: unified CUDA has no qualified fast stop yet (#2468). Only
		// this job's own or a comparable workload's measurement sizes a
		// shared offer; an unmeasured first run holds the pool alone.
		switch pools.RAM.Evidence.Level {
		case "exact", "family":
		default:
			pools.RAM.Alone = true
			if pools.RAM.Evidence.Level == "unknown" && ramKnown {
				cold := ramReach
				if m.HostMemoryMeasured && m.HostMemoryError == "" {
					cold = min(cold, m.FreeHostMemoryGB)
				}
				// Custody and accounting hold the pool; the launch check
				// asks only for the job's floor (TypicalGB).
				pools.RAM.ChargeGB = max(pools.RAM.ChargeGB, cold)
			}
		}
	}
	pools.RAM.capacityAt(ramReach, ramKnown)
	size := pooledCandidateSize{pools: pools}
	if !n.cpuOnly() && !m.UnifiedMemory {
		key.Pool = "card"
		count := max(1, len(m.groupMembers))
		reach, known := q.cardMemoryReach(m)
		raiseReach, raiseKnown := q.raiseReach(j, m, key, reach, known)
		var card memoryPoolEstimate
		if needsXPUCardInputEvidence(j, key) {
			card = evidence.expectedXPUCard(j, key, ref, reach, raiseReach, raiseKnown)
		} else {
			card = evidence.expected(key, raiseReach, raiseKnown, false)
		}
		if card.Evidence.Level == "unknown" && card.RetryFloorGB == 0 && measuredXPUCard(m) {
			// The device-wide free reading governs launch. Start a cold
			// attempt at its floor while it owns the card.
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

func memberCapGB(main float64, sidecars []NativeSidecar, e *ExecutionSpec) float64 {
	gb := main
	for _, side := range sidecars {
		gb = max(gb, side.MemoryGB)
	}
	if e != nil {
		gb = max(gb, e.Main.MemoryGB)
		for _, side := range e.Sidecars {
			gb = max(gb, side.MemoryGB)
		}
	}
	return gb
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

func (q *Queue) applyPooledSize(j *Job, m *Machine, size pooledCandidateSize) *Job {
	n, pools := j.Spec.Needs, size.pools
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
	return j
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
	if reach, owners, known := q.memoryReach(m, "ram"); known && pools.RAM.capacityWaitAt(reach) {
		return memoryCapacityReason("RAM", pools.RAM, reach, owners)
	}
	if p := pools.Card; p != nil {
		if reach, known := q.cardMemoryReach(m); known && p.capacityWaitAt(reach) {
			return memoryCapacityReason("card", *p, reach, 0)
		}
	}
	return ""
}

func (q *Queue) poolCustodyWaitingReason(j *Job, m *Machine) string {
	var holders []string
	for _, o := range q.hostObligations(hostID(m)) {
		if !q.poolCustodyConflicts(j, m, o) {
			continue
		}
		switch {
		case o.Preparation:
			holders = append(holders, "worker preparation")
		default:
			holders = append(holders, fmt.Sprintf("job %s attempt %d", o.Result.ID, o.Result.Attempt))
		}
	}
	if len(holders) == 0 {
		return ""
	}
	slices.Sort(holders)
	return "memory pool custody held by " + strings.Join(slices.Compact(holders), ", ")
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

func (q *Queue) poolCustodyConflicts(j *Job, m *Machine, obligation HostObligation) bool {
	if obligation.Result.ID == j.ID {
		return false
	}
	if obligation.Launch != nil && (!obligation.Launch.Started || obligation.Launch.Kind == "copy") {
		return false // A preparation offer or background copy holds no execution pool.
	}
	pools := memoryPools(j)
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

// HostRAMGate pairs the worker's physical read with its competing custody at
// that read. The worker's launch check runs R1 on it.
type HostRAMGate struct {
	RawGB       float64 `json:"raw_gb"`
	HeldGB      float64 `json:"held_gb"`
	PendingGB   float64 `json:"pending_gb"`
	Unavailable bool    `json:"unavailable,omitempty"`
}

func (s HostRAMGate) valid() bool {
	return validMemoryValue(s.RawGB) && validMemoryValue(s.HeldGB) && validMemoryValue(s.PendingGB) && s.PendingGB <= s.HeldGB
}

// The agents' workstation slice (MY-45, MY-62) bounds commitments as well as
// live RAM.
func (s HostRAMGate) available(m *Machine, keep float64) float64 {
	if budget := m.HostMemoryBudgetGB; budget > 0 || m.HostMemoryBudgetMeasured {
		return min(s.RawGB, budget-max(0, s.HeldGB-s.PendingGB)+keep)
	}
	return s.RawGB
}

func (s HostRAMGate) check(m *Machine, pools MemoryPools, known bool) error {
	return checkMemoryPool(pools.RAM.TypicalGB, s.available(m, pools.KeepGB), pools.KeepGB, s.PendingGB, known)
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
		charge, growth := measuredRAMCommitment(&j, owner, sample, now)
		held += charge
		pending += growth
		if !next.Spec.Needs.cpuOnly() && !j.Spec.Needs.cpuOnly() && (!sharesDevice(&next, nextTarget.GPU) || !sharesDevice(&j, owner.GPU)) &&
			slices.ContainsFunc(attemptCards(next, w.Machine), func(id string) bool { return slices.Contains(attemptCards(j, w.Machine), id) }) {
			return refuseAdmission("local_device_reservation", "slots", 1, 0, false)
		}
		if exclusiveRAM(pools) || pooledMemory(&j) && exclusiveRAM(memoryPools(&j)) {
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
		index := slices.IndexFunc(w.Machine.Devices, func(d MachineDevice) bool { return d.ID == id })
		measured := measuredCardOffer(pools, nextTarget.GPU) && index >= 0 && readsCardFree(w.Machine.Devices[index])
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

const declaredMemoryIgnored = "memory_declaration_ignored"

// The advisory names the first declared field; it never blocks placement.
const declaredMemoryField = "needs.host_memory_gb"

// MY-69: declared sizes no longer affect placement. For one release accept
// needs.host_memory_gb, needs.memory_gb and size_hint, drop them, and say so
// in a typed finding. needs.min_* and memory_limit_gb still apply.
func ignoreDeclaredMemory(s *Spec) bool {
	n := &s.Needs
	if !validMemoryValue(n.HostMemoryGB) || !validMemoryValue(n.MemoryGB) || !validMemoryValue(s.SizeHint.HostMemoryGB) || !validMemoryValue(s.SizeHint.MemoryGB) {
		return false // Validation rejects the invalid figure, as before.
	}
	ignored := n.HostMemoryGB != 0 || n.MemoryGB != 0 || s.SizeHint.HostMemoryGB != 0 || s.SizeHint.MemoryGB != 0
	n.HostMemoryGB, n.MemoryGB, s.SizeHint = 0, 0, SizeHint{}
	if !s.extensionJob() && n.Memory == "" {
		n.Memory = "auto"
	}
	return ignored
}

const resizeIgnored = "job_resize_ignored"

// ResizeJobsReceipt answers `myce job resize`, kept for one release as a
// no-op. No job is changed.
type ResizeJobsReceipt struct {
	Jobs    []string    `json:"jobs"`
	Finding *JobFinding `json:"finding"`
}

func ResizeIgnoredFinding() *JobFinding {
	return &JobFinding{resizeIgnored, findingOwnerJob,
		"myce job resize no longer changes anything. Each job is sized from its own measured peaks, and a retry never starts below the peak its earlier attempt reached.",
		"drop the resize. Use needs.min_host_memory_gb with a requirement reason only for a hard floor."}
}

func memoryDeclarationFinding() *JobFinding {
	return &JobFinding{declaredMemoryIgnored, findingOwnerJob,
		"The job declared host_memory_gb, memory_gb or size_hint. Declared sizes no longer affect placement; Mycelium sizes each job from its measured peaks.",
		"remove the declared size. Use needs.min_host_memory_gb or min_device_memory_gb with a requirement reason for a hard floor."}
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
