package myce

import (
	"context"
	"fmt"
	"slices"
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
