package myce

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/internal/planner"
)

func plannerSnapshot(q *Queue, reports []Checkin) planner.Snapshot {
	return q.projectPlacement(reports, nil)
}

type plannerRoute struct{ job, machine, variant string }
type plannerOffer struct {
	job    *Job
	target *Machine
}

func (q *Queue) plannerReports() []Checkin {
	reports := make([]Checkin, 0, len(q.s.Machines))
	for _, m := range q.s.Machines {
		if !m.Gone && !q.unreported[m.ID] && !q.workerSuspect(m, q.clock.Now()) {
			reports = append(reports, Checkin{Machine: *m})
		}
	}
	slices.SortFunc(reports, func(a, b Checkin) int { return strings.Compare(a.Machine.ID, b.Machine.ID) })
	return reports
}

func (q *Queue) checkinPlannerOffers(m *Machine, reply *Reply) {
	if q.networkQuiet {
		return
	}
	offers := make(map[plannerRoute]plannerOffer)
	plan := planner.Place(q.projectPlacement(q.plannerReports(), offers), q.clock)
	for _, start := range plan.Starts {
		if start.Machine != m.ID {
			continue
		}
		o, ok := offers[plannerRoute{start.Job, start.Machine, start.Variant}]
		if !ok || q.s.Jobs[start.Job].State != "queued" {
			continue
		}
		if !q.offerExtensionPreparationBeforeAssignment(m, o.target, o.job, reply) {
			q.admissionTrace.record(start.Job, o.target, AdmissionSelected, predicateSelected)
			out := q.assign(o.job, o.target)
			reply.Attempts = append(reply.Attempts, attemptOffer(&out))
		}
		return
	}
}

func (q *Queue) projectPlacement(reports []Checkin, offers map[plannerRoute]plannerOffer, only ...*Job) planner.Snapshot {
	var s planner.Snapshot
	machines := make(map[string]*Machine, len(reports))
	targets := make(map[string][]*Machine, len(reports))
	hosts := make(map[string]bool)
	var scan *placementScan
	active := make(map[string]int)
	if offers != nil {
		previous := q.memoryPlanning
		q.memoryPlanning = newMemoryPlanningCache()
		defer func() { q.memoryPlanning = previous }()
		scan = &placementScan{sets: make(map[string]*candidateSet), memory: q.memoryPlanning}
	}
	for i := range reports {
		m := &reports[i].Machine
		if live := q.s.Machines[m.ID]; offers != nil && live != nil && live.Session == m.Session {
			m = live
		}
		machines[m.ID] = m
		host := hostID(m)
		duplicate := hosts[host]
		hosts[host] = true
		pm := shadowMachine(q, m)
		if offers != nil {
			pm = q.plannerCapacity(m, pm)
		}
		// A legacy split worker cannot spend the same live host reading twice.
		pm.OffLimits = pm.OffLimits || duplicate
		s.Machines = append(s.Machines, pm)
		if offers == nil {
			targets[m.ID] = shadowTargets(m)
		} else if !pm.OffLimits && !pm.Departed {
			targets[m.ID] = q.placementTargets(m)
			if m.Devices == nil && m.GPU != "cpu" {
				targets[m.ID] = append(targets[m.ID], cpuMachineView(m))
			}
			scan.machines = append(scan.machines, targets[m.ID]...)
		}
	}
	shadowScarcity(s.Machines)
	for _, j := range q.liveJobs() {
		if batchReservesCapacity(j) {
			active[q.fairKey(j.Spec)]++
		}
	}
	if len(only) > 0 {
		s.Jobs = append(s.Jobs, q.plannerJob(only[0], reports, targets, offers, scan, active))
	}
	for _, j := range q.liveJobs() {
		if len(only) > 0 && len(j.Copies) == 0 {
			continue
		}
		if j.State != "queued" && j.State != "paused" && len(j.Copies) == 0 {
			continue
		}
		pj := planner.Job{ID: j.ID}
		if len(only) == 0 && (j.State == "queued" || j.State == "paused") {
			pj = q.plannerJob(j, reports, targets, offers, scan, active)
			s.Jobs = append(s.Jobs, pj)
		}
		for _, copy := range j.Copies {
			m := machines[copy.Machine]
			if m == nil || copy.Session != m.Session || copy.ReleaseConfirmed || copy.ReleasedAt != nil {
				continue
			}
			if offers == nil {
				s.Running = append(s.Running, plannerShadowAttempt(j, pj, copy, m))
			}
		}
	}
	for _, r := range q.s.HostReleases {
		if offers != nil {
			break // The ledger already debits unreleased custody.
		}
		m := machines[r.Machine]
		if m == nil || slices.ContainsFunc(s.Running, func(a planner.Attempt) bool {
			return a.Machine == r.Machine && a.Job.ID == r.Job && a.Key.Number == r.Attempt && a.Key.Session == r.Session
		}) {
			continue
		}
		a := planner.Attempt{Machine: m.ID, RAM: planner.Footprint{Expected: shadowBytes(r.HostMemoryGB)},
			Devices: make(map[string]planner.Footprint)}
		for _, d := range m.Devices {
			if r.onDevice(d.ID) {
				a.Devices[d.ID] = planner.Footprint{Expected: shadowBytes(r.MemoryGB)}
			}
		}
		s.Running = append(s.Running, a)
	}
	return s
}

// The first cutover uses the reported capacity already debited by today's
// admission ledger. Do not debit the same holders again in the planner.
func (q *Queue) plannerCapacity(m *Machine, pm planner.Machine) planner.Machine {
	pm.SingleBatch = m.Devices == nil
	pm.Slice = nil // The current room and shared-host policy already enforce it.
	pm.RAM = planner.Memory{Total: pm.RAM.Total, Free: shadowBytes(m.FreeHostMemoryGB),
		Measured: m.HostMemoryMeasured && m.HostMemoryError == ""}
	if !m.cpuLedger {
		pm.Cores, _ = cpuCapacity(m)
	}
	for i := range pm.Devices {
		d := &pm.Devices[i]
		if d.Unified {
			continue
		}
		view := m
		if m.Devices != nil {
			component := m.Devices[i].machine(*m)
			view = &component
		}
		d.Memory = planner.Memory{Total: shadowBytes(max(view.TotalMemoryGB, view.FreeMemoryGB)),
			Free: shadowBytes(view.FreeMemoryGB), Measured: view.MemoryError == "" && view.FreeMemoryGB > 0}
	}
	return pm
}

func shadowBytes(gib float64) int64 {
	return int64(min(float64(math.MaxInt64/2), max(0, gib*(1<<30))))
}

func shadowScarcity(machines []planner.Machine) {
	supply := make(map[string]int)
	backends := make([]map[string]bool, len(machines))
	for i, m := range machines {
		backends[i] = make(map[string]bool)
		for _, d := range m.Devices {
			if m.OffLimits || m.Departed || d.OffLimits || backends[i][d.Backend] {
				continue
			}
			backends[i][d.Backend] = true
			supply[d.Backend]++
		}
	}
	for i := range machines {
		for backend := range backends[i] {
			machines[i].Scarcity = max(machines[i].Scarcity, len(machines)-supply[backend])
		}
	}
}

func shadowMachine(q *Queue, m *Machine) planner.Machine {
	target := machineTarget(m)
	p := q.s.HostMaintenance[hostID(m)]
	r := q.hostReading(m, m, func() bool {
		// Status has already evaluated arrival cadence for this observation.
		// The offline queue has not received any of its replay check-ins yet.
		now := q.clock.Now()
		return !m.Suspect && !m.LastSeen.IsZero() && !now.Before(m.LastSeen) && q.hostHealthEvidenceValid(m, now)
	})
	free := r.available
	if r.raw != nil {
		free = *r.raw
	}
	pm := planner.Machine{ID: m.ID, OS: target.OS, Arch: target.Arch,
		Departed:         m.Gone || m.Leaving,
		OffLimits:        p.Mode == "disabled" || m.Replacement != nil,
		LastResort:       p.LastResort,
		OwnerUnavailable: p.Mode == "drained" || workerMemoryHold(m) != nil || machineAvailability(m) != nil && !machineAvailability(m).Available,
		Preparing:        m.Recovering, OwnerPresent: ownerGated(m),
		Cores: max(0, m.FreeCPUCores), Isolation: m.Capabilities,
		StorageChecked: m.Release == nil,
		RAM: planner.Memory{Total: shadowBytes(r.physical), Free: shadowBytes(free),
			IdleBurst: shadowBytes(r.margin), Measured: r.known}}
	if pool := memoryPoolReading(m, "ram"); pool != nil && pool.FreeGB != nil {
		pm.RAM.Free = shadowBytes(*pool.FreeGB + pool.KeepGB)
		pm.RAM.StopMargin = shadowBytes(pool.KeepGB)
		pm.RAM.Measured = r.known
		hold := q.currentMemoryEvidence().owners[ownersKey(m, "ram")]
		pm.RAM.OwnersHold = shadowBytes(hold.PeakGB - pool.OwnersGB)
	}
	if m.HostRAMGate != nil && m.HostRAMGate.Unavailable {
		pm.RAM.Measured = false
	}
	if ownerGated(m) {
		pm.InterruptionRisk++
	}
	if m.HostHealth != nil && m.HostHealth.DrainReason != "" {
		pm.InterruptionRisk++
	}
	if m.SharedHost != nil {
		pm.Slice = &planner.Slice{Memory: shadowBytes(m.HostMemoryBudgetGB), Tiers: []planner.Tier{planner.Test}}
		pm.RAM.OwnerReserve = shadowBytes(m.SharedHost.InteractiveReserveGB)
	}
	if pm.Cores == 0 && m.EffectiveCPUCores == 0 && m.CapabilityProfile != nil {
		pm.Cores = max(0, m.CapabilityProfile.LogicalCPUs-m.CPUReserveCores-m.CPUInUseCores)
	}
	for _, d := range m.Devices {
		view := d.machine(*m)
		device := shadowDevice(q, &view, d.MemoryMode == "fixed")
		device.OffLimits = device.OffLimits || strings.Contains(d.Reason, "quarantin")
		pm.Devices = append(pm.Devices, device)
	}
	if m.Devices == nil && m.GPU != "" && m.GPU != "cpu" {
		pm.Devices = append(pm.Devices, shadowDevice(q, m, !m.MemoryMeasured && m.TotalMemoryGB > 0))
	}
	disks := slices.Clone(m.DiskVolumes)
	slices.SortStableFunc(disks, func(a, b DiskVolume) int {
		return cmp.Compare(shadowDiskOrder(a), shadowDiskOrder(b))
	})
	for _, disk := range disks {
		d := q.currentDiskVolume(disk, m.DiskReceivedAt)
		floor := max(diskFreeFloor(d.TotalBytes), d.PayloadFloorBytes)
		if slices.Contains(d.Roots, "data") {
			floor = max(floor, 40<<30)
		}
		pm.Disks = append(pm.Disks, planner.Disk{ID: d.ID, Free: int64(min(d.FreeBytes, math.MaxInt64)),
			Floor: int64(min(floor, math.MaxInt64)), Measured: d.TotalBytes > 0 && (d.Error == "" || d.Retained)})
	}
	return pm
}

func shadowDiskOrder(d DiskVolume) int {
	if slices.Contains(d.Roots, "data") {
		return 0
	}
	return 1
}

func shadowDevice(q *Queue, m *Machine, fixed bool) planner.Device {
	d := planner.Device{ID: m.Device, Backend: m.GPU, Unified: m.UnifiedMemory,
		OffLimits: q.deviceAdmissionBlocked(m),
		Memory: planner.Memory{Total: shadowBytes(m.TotalMemoryGB), Free: shadowBytes(m.FreeMemoryGB),
			OwnerReserve: shadowBytes(m.ReservedMemoryGB), Measured: m.MemoryMeasured && m.MemoryError == ""}}
	if fixed {
		// The adjacent worker advertises a usable budget with its configured
		// reserve already deducted. It has no measured free-card sample.
		d.Memory.OwnerReserve = 0
		d.Memory.Fixed = m.TotalMemoryGB > 0 && m.MemoryError == ""
	}
	if p := memoryPoolReading(m, "card/"+m.Device); p != nil && p.FreeGB != nil {
		d.Memory.Free = shadowBytes(*p.FreeGB + p.KeepGB)
		d.Memory.StopMargin = shadowBytes(p.KeepGB)
	} else if fixed && p != nil {
		d.Memory.StopMargin = shadowBytes(p.KeepGB)
	}
	return d
}

func shadowJob(q *Queue, j *Job, reports []Checkin) planner.Job {
	targets := make(map[string][]*Machine, len(reports))
	for i := range reports {
		m := &reports[i].Machine
		targets[m.ID] = shadowTargets(m)
	}
	return q.plannerJob(j, reports, targets, nil, nil, nil)
}

func (q *Queue) plannerJob(j *Job, reports []Checkin, targets map[string][]*Machine, offers map[plannerRoute]plannerOffer, scan *placementScan, active map[string]int) planner.Job {
	match := q.priorityMatch(j.Spec)
	tier := planner.Tier(len(q.effectivePriorityPolicy().Tiers) - 1 - match.Index)
	pj := planner.Job{ID: j.ID, Project: j.Spec.Project, Tier: tier, QueuedAt: j.Queued,
		Front: int(j.Front), Continuation: j.Dependency != nil, AvoidUntil: make(map[string]time.Time), Estimates: make(map[string]planner.Estimate)}
	if j.Spec.Deadline != nil {
		pj.Deadline = *j.Spec.Deadline
	}
	family := "cpu"
	if j.State == "paused" || j.Pause != nil && (j.Pause.Until == nil || q.clock.Now().Before(*j.Pause.Until)) {
		pj.Wait = planner.PausedByYou
	} else if !dependencyReady(j) || j.simGatherWait {
		pj.Wait = planner.WaitingUpstream
	} else if j.OutputAdmissionPending {
		pj.Wait = planner.NeedsYou
	} else if q.sharedFileHold(j) || needsNASCheckpoint(j) && !q.checkpointsAvailable() {
		pj.Wait = planner.NeedsOwner
	}
	if pj.Wait != "" || j.State != "queued" {
		return pj
	}
	for i := range reports {
		m := &reports[i].Machine
		route := j
		var commandRetry, unavailable bool
		for _, a := range j.HostAvoidance[hostID(m)] {
			if a.Repeated && !slices.Contains(pj.RepeatedStops, m.ID) {
				pj.RepeatedStops = append(pj.RepeatedStops, m.ID)
			}
			if a.Until.After(pj.AvoidUntil[m.ID]) {
				pj.AvoidUntil[m.ID] = a.Until
			}
			if q.clock.Now().Before(a.Until) {
				commandRetry = commandRetry || a.Cause == "command_exit"
				unavailable = unavailable || a.Cause != "command_exit"
			}
		}
		if offers != nil && commandRetry && !unavailable {
			copy := *j
			copy.HostAvoidance = nil
			route = &copy
		}
		if j.Spec.matchesHostPin(m.ID) && len(j.Spec.AllowedMachines)+len(j.Spec.ExcludedMachines) > 0 {
			pj.PreferredMachines = append(pj.PreferredMachines, m.ID)
		}
		if !j.Spec.allowsMachine(m.ID) || !q.projectAllows(j.Spec.Project, m.ID) || !q.entryCoverageFits(j, m) {
			continue
		}
		for _, target := range targets[m.ID] {
			candidate := route
			var wait planner.Reason
			if offers != nil {
				candidate, wait = q.plannerCandidate(route, target, scan)
			} else {
				if target.GPU == "cpu" && !j.Spec.Needs.cpuOnly() && !j.Spec.extensionJob() {
					if !j.Spec.cpuFallback() {
						continue
					}
					candidate = cpuFallbackCandidate(j, target)
				}
				if candidate != nil && (!jobTargetMatches(candidate, target) || !deviceAllowed(candidate, target) ||
					!jobBackendAllows(candidate, target.GPU) || !nativeNetworkFits(candidate, target) || !q.checkpointReady(candidate, target) ||
					candidate.Spec.extensionJob() && qualifiedExtension(candidate, target) == nil) {
					candidate = nil
				}
			}
			if candidate == nil {
				continue
			}
			v := shadowVariant(q, candidate, target)
			v.Wait = wait
			if target.GPU != "cpu" && !target.UnifiedMemory {
				family = "gpu"
			}
			pj.Variants = append(pj.Variants, v)
			if offers != nil && wait.Kind == "" {
				offers[plannerRoute{j.ID, m.ID, v.ID}] = plannerOffer{candidate, target}
			} else if wait.Kind != "" {
				continue
			}
			e := pj.Estimates[m.ID]
			e.Cached = e.Cached || affinity(candidate, target) > 0
			if estimate, ok := q.estimateCompletion(candidate, target); ok && estimate.seconds < float64(math.MaxInt64)/float64(time.Second) {
				runtime := time.Duration(estimate.seconds * float64(time.Second))
				if e.Runtime == 0 || runtime < e.Runtime {
					e.Runtime = runtime
				}
			}
			pj.Estimates[m.ID] = e
		}
	}
	key := fairUsageKey(match.Tier, family, j.Spec.Project)
	pj.Fairness = int((decayed(q.s.FairUsage[key], q.clock.Now()) + float64(active[key])) / q.weight(j.Spec.Project))
	return pj
}

// Project the worker's current launch contract. Future release estimates do
// not qualify an immediate offer.
func (q *Queue) plannerCandidate(j *Job, m *Machine, scan *placementScan) (*Job, planner.Reason) {
	if !q.preemptionPlacementAllows(j, m) || !q.placementAllowed(j, m) || !q.checkpointReady(j, m) {
		return nil, planner.Reason{}
	}
	if start := q.fleetStartReservation(j); start != nil && (!q.fleetStartReserves(start, m) || !q.fleetProofFresh(m.Fleet)) {
		return nil, planner.Reason{}
	}
	if j.Spec.childFanOut() {
		candidate := q.fanOutCandidateWithResources(j, m, nil)
		if candidate == nil {
			return nil, planner.Reason{}
		}
		return candidate, q.plannerLaunchWait(candidate, m, scan)
	}
	var blocked *Job
	var wait planner.Reason
	for i, candidate := range extensionJobs(j, m, true) {
		if !memorySizingTargetFits(candidate, m) || !toolsFit(candidate, m) || !nativeNetworkFits(candidate, m) {
			continue
		}
		candidate = q.sizeQualifiedCandidate(j, candidate, m, i)
		if !groupFits(candidate, m) {
			continue
		}
		reason := q.plannerLaunchWait(candidate, m, scan)
		if reason.Kind == "" {
			return candidate, reason
		}
		if blocked == nil {
			blocked, wait = candidate, reason
		}
	}
	return blocked, wait
}

func (q *Queue) plannerLaunchWait(j *Job, m *Machine, scan *placementScan) planner.Reason {
	if q.capReasonFor(j, m) != "" {
		q.admissionTrace.record(j.ID, m, AdmissionRejected, predicateProjectCapacity)
		return planner.Reason{Kind: planner.StartingSoon}
	}
	if q.environmentFailureBlocked(j, m) || !environmentReady(j, m) ||
		q.preparationActive(m) || q.preparationStopping(m) {
		return planner.Reason{Kind: planner.Preparing}
	}
	if q.preemptionReleasesPending(j) || q.launchCapacityBlocked(j, m) || q.calls[j.ID] != nil || !q.batchCPUCeilingFits(j, m, scan) ||
		!q.batchSlotFree(m, j) {
		return planner.Reason{Kind: planner.StartingSoon}
	}
	if !capabilityFits(j, m) || !environmentCanRun(j, m) || !extensionCanRun(j, m) {
		return planner.Reason{Kind: planner.CannotRun}
	}
	if q.workerRAMGate(j, m) != nil || !q.poolCustodyAllows(j, m) ||
		!hostFits(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB) ||
		m.FreeMemoryGB < j.Spec.Needs.MemoryGB {
		return planner.Reason{Kind: planner.WaitingForMemory}
	}
	if !q.fitsResources(j, m, m.FreeMemoryGB) {
		return planner.Reason{Kind: planner.StartingSoon}
	}
	if !q.hostBackfillAllows(j, m, q.hostBackfillFences(scan)[hostID(m)]) {
		return planner.Reason{Kind: planner.StartingSoon}
	}
	return planner.Reason{}
}

func shadowTargets(m *Machine) []*Machine {
	if m.Devices == nil {
		if m.GPU != "cpu" {
			return []*Machine{m, cpuMachineView(m)}
		}
		return []*Machine{m}
	}
	targets := []*Machine{cpuMachineView(m)}
	for _, d := range m.Devices {
		target := d.machine(*m)
		targets = append(targets, &target)
	}
	return append(targets, groupTargets(targets)...)
}

func shadowVariant(q *Queue, j *Job, m *Machine) planner.Variant {
	target := machineTarget(m)
	v := planner.Variant{ID: target.Platform + "/" + m.Device, Machine: m.ID, OS: target.OS, Arch: target.Arch,
		Backend: target.Platform, Cores: j.Spec.Needs.cores(), DiskBytes: make(map[string]int64), Preparing: !environmentReady(j, m),
		Fallback: j.CPUFallbackFrom != nil && m.GPU == "cpu"}
	if m.GPU != "cpu" {
		v.Devices = 1
		v.DeviceIDs = []string{m.Device}
		if len(m.group) > 0 {
			v.Devices = len(m.group)
			v.DeviceIDs = m.group
		}
	}
	if learned := q.cpuDemandFor(j, m); learned != nil {
		v.Cores = learned.ChargeCores
	}
	// The worker still launches with the current reservation contract.
	// Keep the planner's charge identical until the worker changes platforms.
	pools := j.Memory
	if pools == nil {
		size := q.resolvePooledSize(j, m)
		pools = &size.pools
		if size.hasCard {
			pools.Card = &size.card
		}
	}
	v.RAM = planner.Size{Minimum: shadowBytes(pools.MinimumGB),
		Commitment: shadowBytes(max(pools.RAM.ChargeGB, pools.RAM.TypicalGB))}
	if pools.Card != nil {
		v.DeviceRAM.Commitment = shadowBytes(max(pools.Card.ChargeGB, pools.Card.TypicalGB))
		v.DeviceRAM.Minimum = shadowBytes(j.Spec.Needs.MinDeviceMemoryGB / float64(v.Devices))
	}
	work := q.diskWork(j, m)
	for _, disk := range m.DiskVolumes {
		if demand, relevant := diskVolumeDemand(j, disk, work, m); relevant {
			v.DiskBytes[disk.ID] = int64(min(demand.total(), math.MaxInt64))
		}
	}
	return v
}

func plannerShadowAttempt(j *Job, job planner.Job, copy Copy, m *Machine) planner.Attempt {
	a := planner.Attempt{Job: job, Machine: m.ID, Resumable: j.Spec.Resumable,
		Key:        planner.AttemptKey{Number: copy.Attempt, Session: copy.Session},
		Releasable: copy.Attempt == j.Attempt && j.State == "running" && copy.StopRequestedAt == nil,
		Devices:    make(map[string]planner.Footprint)}
	if copy.StartedAt != nil {
		a.StartedAt = *copy.StartedAt
	}
	if copy.CPUDemand != nil {
		a.Cores = copy.CPUDemand.ChargeCores
	}
	if copy.Memory != nil {
		a.RAM.Expected = shadowBytes(copy.Memory.launchRAMGB())
	}
	for _, d := range copy.AllocatedDevices {
		if copy.Memory != nil && copy.Memory.Card != nil {
			a.Devices[d] = planner.Footprint{Expected: shadowBytes(copy.Memory.Card.ChargeGB)}
		}
	}
	if m.MemoryShadow != nil {
		for _, pool := range m.MemoryShadow.Pools {
			for _, f := range pool.Attempts {
				if f.ID != j.ID || f.Attempt != copy.Attempt {
					continue
				}
				foot := planner.Footprint{Expected: shadowBytes(f.ExpectedGB), HighWater: shadowBytes(f.HighWaterGB), Lend: f.Lent}
				if f.FootprintGB != nil {
					foot.Resident = shadowBytes(*f.FootprintGB)
				}
				if pool.Name == "ram" {
					a.RAM = foot
				} else if device, ok := strings.CutPrefix(pool.Name, "card/"); ok {
					a.Devices[device] = foot
				}
			}
		}
	}
	return a
}
