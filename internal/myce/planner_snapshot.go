package myce

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/internal/planner"
)

type plannerRoute struct{ job, machine, variant string }
type plannerOffer struct {
	job     *Job
	target  *Machine
	prepare bool
}

func (q *Queue) plannerReports() []*Machine {
	reports := make([]*Machine, 0, len(q.s.Machines))
	for _, m := range q.s.Machines {
		if !m.Gone && !q.unreported[m.ID] {
			reports = append(reports, m)
		}
	}
	slices.SortFunc(reports, func(a, b *Machine) int { return strings.Compare(a.ID, b.ID) })
	return reports
}

func (q *Queue) checkinPlannerOffers(m *Machine, reply *Reply) {
	if q.networkQuiet {
		return
	}
	offers := make(map[plannerRoute]plannerOffer)
	var plan planner.Plan
	var projected *placementScan
	// The current report belongs to the transaction's journal. Preserve its
	// exclusive turn while projecting and leave offer mutation to the lock.
	_ = q.withoutQueueMutex(func() error {
		var snapshot planner.Snapshot
		snapshot, projected = q.buildPlacement(q.plannerReports(), offers)
		plan = planner.Place(snapshot, q.clock)
		return nil
	})

	assigned := false
	for _, start := range plan.Starts {
		if start.Machine != m.ID {
			continue
		}
		o, ok := offers[plannerRoute{start.Job, start.Machine, start.Variant}]
		job := q.s.Jobs[start.Job]
		if !ok || job == nil || job.State != "queued" || jobPaused(job) || job.PauseRevision != o.job.PauseRevision {
			continue
		}
		if assigned {
			// The plan accounts for shared resources. The live queue still
			// fences launches on project limits, exact release and card sharing.
			key, gpu := targetKey(o.target), o.target.GPU
			targets := q.placementTargets(m)
			index := slices.IndexFunc(targets, func(target *Machine) bool {
				return target.GPU == gpu && targetKey(target) == key
			})
			if index == -1 {
				continue
			}
			o.target = targets[index]
			scan := q.placementScan()
			if q.offerPolicyHold(o.job, o.target) != nil || q.plannerLaunchWait(o.job, o.target, scan).Kind != "" {
				continue
			}
			if o.target.GPU == "cpu" && len(projected.measuredRoutes) > 1 {
				// Earlier offers changed this backlog and only this host's
				// capacity. Keep the other hosts' eligible routes and refresh
				// the completion comparison against the remaining work.
				measured := &placementScan{machines: projected.machines, live: projected.live,
					measuredRoutes: projected.measuredRoutes, hostBackfill: scan.hostBackfill}
				if q.fasterMeasuredLane(o.job, o.target, measured) != nil {
					continue
				}
			}
		}
		if o.prepare {
			reply.EnvironmentPlan = q.issueEnvironmentOffer(q.jobEnvironmentRoute(o.job, o.target))
			return
		}
		if q.offerExtensionPreparationBeforeAssignment(m, o.target, o.job, reply) {
			return
		}
		out := q.assign(o.job, o.target)
		reply.Attempts = append(reply.Attempts, attemptOffer(&out))
		// During restart reconciliation, peer routes have not been restored.
		// Bound early reservations until the planner sees the reporting fleet.
		if len(q.unreported) > 0 {
			return
		}
		assigned = true
	}
}

// projectPlacement gives the background planner one committed generation and
// one clock reading. Admission helpers use a projection-local sizing cache.
func projectPlacement(ctx context.Context, view *publishedReadIndex, at time.Time) (planner.Snapshot, map[plannerRoute]plannerOffer, error) {
	q, err := view.capture.detachedQueue(ctx, at, nil, func(g *readGeneration) (state, *queueRecords, error) {
		s, err := g.liveInputs(ctx)
		return s, nil, err
	})
	if err != nil {
		return planner.Snapshot{}, nil, err
	}
	offers := make(map[plannerRoute]plannerOffer)
	snapshot, _ := q.buildPlacement(q.plannerReports(), offers)
	slices.SortFunc(snapshot.Jobs, func(a, b planner.Job) int { return cmp.Compare(a.ID, b.ID) })
	return snapshot, offers, ctx.Err()
}

func (q *Queue) buildPlacement(reports []*Machine, offers map[plannerRoute]plannerOffer, only ...*Job) (planner.Snapshot, *placementScan) {
	var s planner.Snapshot
	targets := make(map[string][]*Machine, len(reports))
	previous := q.memoryPlanning
	q.memoryPlanning = newMemoryPlanningCache()
	defer func() { q.memoryPlanning = previous }()
	scan := &placementScan{sets: make(map[string]*candidateSet), memory: q.memoryPlanning, groupFences: make(map[*Machine]*Job)}
	if len(q.s.WorkObservations) > 0 {
		scan.measuredRoutes = make(map[*Machine]map[string]bool)
	}
	for _, m := range reports {
		pm := q.plannerMachine(m)
		s.Machines = append(s.Machines, pm)
		if !pm.OffLimits && !pm.Departed {
			targets[m.ID] = q.placementTargets(m)
			if m.Devices == nil && m.GPU != "cpu" {
				targets[m.ID] = append(targets[m.ID], cpuMachineView(m))
			}
			scan.machines = append(scan.machines, targets[m.ID]...)
			if len(m.Devices) > 1 {
				for _, target := range targets[m.ID] {
					if target.GPU != "cpu" {
						scan.groupFences[target] = q.groupDemandFence(target)
					}
				}
			}
		}
	}
	projectScarcity(s.Machines)
	active := make(map[string]int)
	for _, j := range q.liveJobs() {
		if batchReservesCapacity(j) {
			active[q.fairKey(j.Spec)]++
		}
	}
	jobs := slices.Values(only)
	if len(only) == 0 {
		jobs = maps.Values(q.liveJobs())
	}
	for j := range jobs {
		if j.State == "queued" || j.State == "paused" {
			s.Jobs = append(s.Jobs, q.plannerJob(j, reports, targets, offers, scan, active))
		}
	}
	return s, scan
}

// The current ledger already debits every execution and unreleased holder.
func (q *Queue) plannerMachine(m *Machine) planner.Machine {
	target := machineTarget(m)
	p := q.s.HostMaintenance[hostID(m)]
	physical := float64(0)
	if m.CapabilityProfile != nil {
		physical = float64(m.CapabilityProfile.SystemMemoryBytes) / (1 << 30)
	}
	if o := m.MemoryObservation; validHostMemoryObservation(o) {
		physical = o.TotalGB
	}
	// The existing ledger has already resolved discrepancies between the
	// worker's reported allowance and its inventory profile.
	physical = max(physical, m.FreeHostMemoryGB)
	pm := planner.Machine{ID: m.ID, Host: hostID(m), OS: target.OS, Arch: target.Arch,
		Departed: m.Gone || m.Leaving, OffLimits: m.Replacement != nil,
		OwnerUnavailable: p.Mode == "disabled" || p.Mode == "drained" || workerMemoryHold(m) != nil || availabilityBlocked(m),
		LastResort:       p.LastResort, SingleBatch: m.Devices == nil,
		Preparing: m.Recovering, OwnerPresent: ownerGated(m),
		Cores: max(0, m.FreeCPUCores), StorageChecked: true,
		RAM: planner.Memory{Total: plannerBytes(physical), Free: plannerBytes(m.FreeHostMemoryGB),
			Measured: m.HostMemoryMeasured && m.HostMemoryError == ""}}
	if !m.cpuLedger {
		pm.Cores, _ = cpuCapacity(m)
	}
	if ownerGated(m) {
		pm.InterruptionRisk++
	}
	if m.HostHealth != nil && m.HostHealth.DrainReason != "" {
		pm.InterruptionRisk++
	}
	for _, lease := range q.s.PreparationPlans {
		if lease.Machine == m.ID && lease.Session == m.Session && lease.Kind == "environment" && !lease.Started && lease.StopAt == nil {
			pm.InterruptionRisk++
			break
		}
	}
	for _, d := range m.Devices {
		view := d.machine(*m)
		if measuredXPUCard(&view) {
			q.applyMeasuredCardRoom(&view, d)
		}
		pm.Devices = append(pm.Devices, q.plannerDevice(&view))
	}
	if m.Devices == nil && m.GPU != "" && m.GPU != "cpu" {
		pm.Devices = append(pm.Devices, q.plannerDevice(m))
	}
	disks := slices.Clone(m.DiskVolumes)
	slices.SortStableFunc(disks, func(a, b DiskVolume) int {
		return cmp.Compare(plannerDiskOrder(a), plannerDiskOrder(b))
	})
	for _, disk := range disks {
		d := q.currentDiskVolume(disk, m.DiskReceivedAt)
		floor := d.placementFloor()
		pm.Disks = append(pm.Disks, planner.Disk{ID: d.ID, Free: int64(min(d.FreeBytes, math.MaxInt64)),
			Floor: int64(min(floor, math.MaxInt64)), Measured: d.TotalBytes > 0 && (d.Error == "" || d.Retained)})
	}
	return pm
}

func (q *Queue) plannerDevice(m *Machine) planner.Device {
	return planner.Device{ID: m.Device, Backend: m.GPU, Unified: m.UnifiedMemory,
		OffLimits: q.deviceAdmissionBlocked(m),
		Memory: planner.Memory{Total: plannerBytes(max(m.TotalMemoryGB, m.FreeMemoryGB)),
			Free: plannerBytes(m.FreeMemoryGB), Measured: m.MemoryError == "" && (m.MemoryMeasured || m.FreeMemoryGB > 0),
			Fixed: m.Devices == nil && m.MemoryError == "" && !m.MemoryMeasured && m.TotalMemoryGB > 0}}
}

func plannerDiskOrder(d DiskVolume) int {
	if slices.Contains(d.Roots, "data") {
		return 0
	}
	return 1
}

func plannerBytes(gib float64) int64 {
	return int64(min(float64(math.MaxInt64/2), max(0, gib*(1<<30))))
}

func projectScarcity(machines []planner.Machine) {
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

func (q *Queue) plannerDemand(j *Job, match PriorityMatch) planner.Job {
	tier := planner.Tier(len(q.effectivePriorityPolicy().Tiers) - 1 - match.Index)
	pj := planner.Job{ID: j.ID, Project: j.Spec.Project, Tier: tier, Rank: q.weight(j.Spec.Project), QueuedAt: j.Queued,
		Front: int(j.Front), Continuation: j.Dependency != nil, MaintenanceResume: maintenanceResume(j)}
	if p := j.PreemptionPlacement; p != nil && len(p.Releases) != 0 {
		m := q.s.Machines[p.Machine]
		pj.ReleasedTurn = m != nil && !m.Gone && m.Session == p.Session && !q.preemptionTargetLostDisk(j)
	}
	if j.Spec.Deadline != nil {
		pj.Deadline = *j.Spec.Deadline
	}
	return pj
}

func (q *Queue) plannerOrder(j *Job) planner.Job {
	match := q.priorityMatch(j.Spec)
	pj := q.plannerDemand(j, match)
	key := fairUsageKey(match.Tier, fairResourceFamily(j.Spec), j.Spec.Project)
	pj.Fairness = decayed(q.s.FairUsage[key], q.clock.Now()) / q.weight(j.Spec.Project)
	return pj
}

func (q *Queue) plannerPrecedes(a, b *Job, m *Machine) bool {
	first, second := q.plannerOrder(a), q.plannerOrder(b)
	first.Warm, second.Warm = affinity(a, m) > 0, affinity(b, m) > 0
	return planner.Precedes(first, second)
}

func (q *Queue) plannerTurn(m *Machine, scan *placementScan, excluded map[string]bool) *Job {
	return q.plannerCandidateTurn(q.candidates(m, scan).jobs, excluded)
}

func (q *Queue) plannerCandidateTurn(candidates []*Job, excluded map[string]bool) *Job {
	if len(candidates) == 0 {
		return nil
	}
	demands := make([]planner.Job, 0, len(candidates))
	for _, candidate := range candidates {
		if !excluded[candidate.ID] {
			demands = append(demands, q.plannerOrder(candidate))
		}
	}
	demand := planner.Place(planner.Snapshot{Demands: demands}, q.clock).Turn
	for _, candidate := range candidates {
		if candidate.ID == demand {
			return candidate
		}
	}
	return nil
}

func (q *Queue) plannerJob(j *Job, reports []*Machine, targets map[string][]*Machine, offers map[plannerRoute]plannerOffer, scan *placementScan, active map[string]int) planner.Job {
	match := q.priorityMatch(j.Spec)
	pj := q.plannerDemand(j, match)
	family := "cpu"
	if jobPaused(j) {
		pj.Wait = planner.PausedByYou
	} else if !dependencyReady(j) {
		pj.Blocker.Kind = planner.WaitingUpstream
		if j.Spec.After != nil {
			pj.Blocker.Summary = producerWaitReason(j.Spec.After)
		}
	} else if h := q.checkpointInputHold(j); h != nil {
		pj.Blocker = plannerPolicyReason(h)
	} else if h := q.fanOutCapHold(j); h != nil {
		pj.Blocker = plannerPolicyReason(h)
	} else if h := fanOutDispatchedHold(j); h != nil {
		pj.Blocker = plannerPolicyReason(h)
	} else if needsNASCheckpoint(j) && !q.checkpointsAvailable() {
		pj.Blocker = planner.Reason{Kind: planner.NeedsOwner, Code: "checkpoint_root", Detail: "queue NAS checkpoint storage is unavailable", Next: "restore the queue's checkpoint storage mount"}
	} else if q.sharedFileHold(j) {
		pj.Blocker = planner.Reason{Kind: planner.NeedsOwner, Code: "file_store_capacity", Detail: "waiting for file store capacity"}
	}
	if pj.Wait != "" || pj.Blocker.Kind != "" || j.State != "queued" {
		return pj
	}
	pj.AvoidUntil, pj.Estimates = make(map[string]time.Time), make(map[string]planner.Estimate)
	var held planner.Reason // A route's hold reported without a variant to plan.
	for _, m := range reports {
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
		if commandRetry && !unavailable {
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
			candidate, wait := q.plannerCandidate(route, target, scan, nil)
			if candidate == nil {
				held = planner.EarlierWait(held, wait)
				continue
			}
			v := plannerVariant(q, candidate, target)
			v.PreferenceMisses, _ = placementPreferences(j, target)
			v.Wait = wait
			prepare := v.Preparing && wait.Kind == ""
			// A ready, paid preparation claims this check-in's turn. Execution
			// still needs the builder's ready report and an ordinary new offer.
			if prepare {
				v.Preparing = false
			}
			if target.GPU != "cpu" && !target.UnifiedMemory {
				family = "gpu"
			}
			pj.Variants = append(pj.Variants, v)
			if scan.measuredRoutes != nil && target.GPU == "cpu" && plainCommandWork(j.Spec) &&
				(wait.Code == "" || wait.Code == "cpu_allowance" || wait.Kind == planner.WaitingForMemory) {
				if scan.measuredRoutes[target] == nil {
					scan.measuredRoutes[target] = make(map[string]bool)
				}
				scan.measuredRoutes[target][j.ID] = true
			}
			if wait.Kind == "" {
				offers[plannerRoute{j.ID, m.ID, v.ID}] = plannerOffer{candidate, target, prepare}
			} else {
				continue
			}
			e := pj.Estimates[m.ID]
			e.Cached = e.Cached || affinity(candidate, target) > 0
			setup := environmentSeconds(candidate, target)
			if setup > 0 && setup < float64(math.MaxInt64)/float64(time.Second) {
				e.Setup = time.Duration(setup * float64(time.Second))
			}
			seconds := j.Spec.ExpectedMinutes * 60
			if estimate, ok := q.estimateCompletion(j, target); ok {
				seconds = estimate.seconds
			}
			seconds = q.interruptionAdjustedSeconds(j, target, seconds)
			if seconds > 0 && seconds < float64(math.MaxInt64)/float64(time.Second) {
				runtime := time.Duration(seconds * float64(time.Second))
				if e.Runtime == 0 || runtime < e.Runtime {
					e.Runtime = runtime
				}
			}
			pj.Estimates[m.ID] = e
		}
	}
	if scan.measuredRoutes != nil && len(pj.Variants) > 1 && j.Spec.Needs.cpuOnly() {
		q.placementLiveness(scan)
		for i, v := range pj.Variants {
			o, ok := offers[plannerRoute{j.ID, v.Machine, v.ID}]
			if !ok || v.Backend != "cpu" || pj.Estimates[v.Machine].Runtime == 0 {
				continue
			}
			if faster := q.fasterMeasuredLane(o.job, o.target, scan); faster != nil {
				pj.Variants[i].Wait = planner.Reason{Kind: planner.StartingSoon, Detail: "a measured faster worker can finish this work sooner"}
			}
		}
	}
	key := fairUsageKey(match.Tier, family, j.Spec.Project)
	pj.Fairness = (decayed(q.s.FairUsage[key], q.clock.Now()) + float64(active[key])) / q.weight(j.Spec.Project)
	if len(pj.Variants) == 0 {
		pj.Blocker = held
		if pj.Blocker.Kind == "" {
			pj.Blocker = q.enrolledRouteWait(j)
		}
		if pj.Blocker.Kind == "" && j.Spec.hardHostPin() && len(j.Spec.ExcludedMachines) > 0 {
			pj.Blocker = planner.Reason{Kind: planner.CannotRun, Code: "excluded_machines",
				Detail: "excluded machines: " + strings.Join(j.Spec.ExcludedMachines, ", ")}
		}
		if g := j.Spec.Needs.GPU; pj.Blocker.Kind == "" && g != nil && hardDevicePin(j.Spec) && len(g.Devices) > 0 {
			pj.Blocker = planner.Reason{Kind: planner.CannotRun, Code: "no_matching_device",
				Detail: "selected devices: " + strings.Join(g.Devices, ", ")}
		}
	}
	return pj
}

func (q *Queue) enrolledRouteWait(j *Job) planner.Reason {
	if len(q.s.Machines) == 0 && !j.Spec.ephemeral() && len(j.Spec.SharedInputs) > 0 {
		return planner.Reason{Kind: planner.StartingSoon, Code: "shared_input_cache_unreported",
			Detail: fmt.Sprintf("waiting for worker cache capacity reports for %d bytes of shared inputs", sharedInputRequired(j.Spec, nil))}
	}
	var unavailable string
	var pending planner.Reason
	for _, m := range q.s.Machines {
		if m.Replacement != nil || !q.jobAllowsMachine(j, m.ID) ||
			(!m.Gone && !m.Leaving && !q.unreported[m.ID]) {
			continue
		}
		targets := q.placementTargets(m)
		if m.Devices == nil && m.GPU != "cpu" {
			targets = append(targets, cpuMachineView(m))
		}
		for _, target := range targets {
			for _, candidate := range extensionJobs(j, target, false) {
				if !memorySizingTargetShapeFits(candidate, target) || candidate.Spec.Needs.cpuOnly() != (target.GPU == "cpu") {
					continue
				}
				if h := workerCapabilityHold(candidate.Spec, target); h != nil {
					if pending.Machine == "" || m.ID < pending.Machine {
						pending = plannerPolicyReason(h)
						pending.Machine = m.ID
					}
					continue
				}
				if q.maintenanceBlocked(hostID(m)) && (pending.Machine == "" || m.ID < pending.Machine) {
					h := q.maintenanceHold(hostID(m))
					h.Kind = hostMaintenanceJobHold
					pending = plannerPolicyReason(h)
					pending.Machine = m.ID
					continue
				}
				if unavailable == "" || m.ID < unavailable {
					unavailable = m.ID
				}
			}
		}
	}
	if pending.Kind != "" {
		return pending
	}
	if unavailable != "" {
		return planner.Reason{Kind: planner.NeedsOwner, Machine: unavailable, Code: "worker_not_live",
			Detail: "waiting for a compatible enrolled worker to report"}
	}
	return planner.Reason{}
}

// Project the worker's launch contract. A release pass can choose work that
// needs a projected release, but that capacity never authorizes an offer.
func (q *Queue) plannerCandidate(j *Job, m *Machine, scan *placementScan, releases map[batchResourceKey]batchResourceRoom) (*Job, planner.Reason) {
	afterRelease := releases != nil
	if !q.preemptionPlacementAllows(j, m) {
		return nil, planner.Reason{}
	}
	if fence := scan.groupFences[m]; fence != nil && fence.ID != j.ID && q.comparePriority(j.Spec, fence.Spec) >= 0 {
		return nil, planner.Reason{}
	}
	if afterRelease {
		if j.State != "queued" || q.environmentFailureBlocked(j, m) || !q.yieldPlacementAllows(j, m) {
			return nil, planner.Reason{}
		}
		if j.Spec.childFanOut() {
			return q.fanOutCandidateWithResources(j, m, releases), planner.Reason{}
		}
		if len(m.groupMembers) > 0 && !q.mayNeedCards(j, m) || !q.checkpointReady(j, m) {
			return nil, planner.Reason{}
		}
	}
	if !afterRelease && !j.Spec.extensionJob() && !j.Spec.cpuFallback() &&
		(!memorySizingTargetShapeFits(j, m) || j.Spec.Needs.cpuOnly() && m.GPU != "cpu") {
		return nil, planner.Reason{}
	}
	policy := q.offerPolicyHold(j, m)
	if afterRelease {
		if policy != nil {
			return nil, planner.Reason{}
		}
		if scan.measuredRoutes != nil && m.GPU == "cpu" && plainCommandWork(j.Spec) {
			if scan.measuredRoutes[m] == nil {
				scan.measuredRoutes[m] = make(map[string]bool)
			}
			scan.measuredRoutes[m][j.ID] = true
		}
		if m.GPU == "cpu" && j.Spec.cpuFallback() && q.gpuTargetFits(j, scan) {
			return nil, planner.Reason{}
		}
	}
	if policy != nil && policy.Kind == "reservation" && j.ScarceHostYield != nil && !q.yieldPlacementAllows(j, m) {
		reason := q.yieldWaitReason(j)
		if reason == "" {
			reason = "scarce_host_yield: waiting for a target matching the saved compatibility contract"
		}
		return j, planner.Reason{Kind: planner.CannotRun, Code: scarceHostYieldCause, Summary: reason}
	}
	start := q.fleetStartReservation(j)
	if start != nil && (!q.fleetStartReserves(start, m) || !q.fleetProofFresh(m.Fleet) || afterRelease && !q.batchSlotFree(m, j)) {
		return nil, planner.Reason{}
	}
	if j.Spec.childFanOut() {
		// A held route offers no piece but names its hold. Without it a parent
		// short of disk read as "can't run anywhere" (#2655).
		if policy != nil || !q.checkpointReady(j, m) {
			for range q.fanOutShapes(j, m, false) {
				if policy != nil {
					return nil, plannerPolicyReason(policy)
				}
				return nil, planner.Reason{Kind: planner.NeedsOwner, Code: "checkpoint_root", Detail: "waiting for NAS checkpoint storage"}
			}
			return nil, planner.Reason{}
		}
		var blocked *Job
		var wait planner.Reason
		for candidate := range q.fanOutPieces(j, m) {
			reason := q.plannerLaunchWait(candidate, m, scan)
			if reason.Kind == "" && q.batchResourcesFitWithScan(candidate, m, nil) {
				return fanOutBatch(j, candidate), reason
			}
			if blocked == nil && reason.Kind != "" {
				blocked, wait = candidate, reason
			}
		}
		return blocked, wait
	}
	var blocked *Job
	var wait planner.Reason
	variants := extensionJobs(j, m, true)
	if !afterRelease && len(variants) == 0 && j.Spec.extensionJob() && j.Spec.ExtensionCheck == nil {
		for _, candidate := range extensionJobs(j, m, false) {
			if !memorySizingTargetShapeFits(candidate, m) {
				continue
			}
			// An existing qualification keeps its identity while the worker is
			// busy. Its own wait explains the capacity needed to start it.
			if policy == nil || policy.Kind == "host_unavailable" {
				if h, _, active := q.nativeCheckProgress(candidate, m, false); h != nil && (policy == nil || active) {
					r := plannerPolicyReason(h)
					if active {
						r.Kind = planner.Preparing
					}
					return candidate, r
				}
			}
			if policy != nil {
				return candidate, plannerPolicyReason(policy)
			}
		}
	}
	for i, candidate := range variants {
		if !memorySizingTargetShapeFits(candidate, m) || !toolsFit(candidate, m) {
			continue
		}
		if afterRelease {
			if !nativeNetworkFits(candidate, m) || !sharedInputsFit(candidate.Spec, m) || !q.batchCPUCeilingFits(candidate, m, scan) {
				continue
			}
			candidate = q.sizeQualifiedCandidate(j, candidate, m, i)
			if (start == nil || q.fits(candidate, m, m.FreeMemoryGB)) &&
				q.capReasonFor(candidate, m) == "" && q.batchResourcesFitWithScan(candidate, m, releases) {
				return candidate, planner.Reason{}
			}
			continue
		}
		if !nativeNetworkFits(candidate, m) {
			code := "native_isolation_unavailable"
			if candidate.Spec.ephemeral() && !contains(m.Capabilities, ephemeralCapability) {
				code = ephemeralIsolationHold
			}
			if blocked == nil {
				blocked = candidate
				wait = planner.Reason{Kind: planner.NeedsOwner, Code: code,
					Summary: q.targetFitReason("native network isolation", candidate, m),
					Next:    "qualify the worker's native isolation"}
			}
			continue
		}
		if j.Spec.extensionJob() || candidate.CPUFallbackFrom != nil {
			policy = q.offerPolicyHold(candidate, m)
		}
		if policy != nil {
			// The named reservation still owns its wait. Keep the measured
			// comparison with its draining owners for startup expiry evidence.
			if policy.Kind == "reservation" && q.memoryAdmissionCapture != nil {
				for _, r := range q.s.Reservations {
					if r.Job == j.ID && r.active() && r.Target.matchesTarget(m) {
						candidate = q.sizeQualifiedCandidate(j, candidate, m, i)
						break
					}
				}
			}
			if policy.Kind == hostAvoidanceHold {
				sized := q.sizeQualifiedCandidate(j, candidate, m, i)
				if room := q.plannerPoolCapacity(sized, m); room.Kind != "" {
					return sized, room
				}
			}
			if blocked == nil {
				blocked, wait = candidate, plannerPolicyReason(policy)
			}
			continue
		}
		if !sharedInputsFit(candidate.Spec, m) {
			continue
		}
		if !q.checkpointReady(candidate, m) {
			return candidate, planner.Reason{Kind: planner.NeedsOwner, Code: "checkpoint_root", Detail: "waiting for NAS checkpoint storage"}
		}
		if need := candidate.Spec.Needs.MinDeviceMemoryGB; m.GPU != "cpu" && m.TotalMemoryGB > 0 && need > m.TotalMemoryGB {
			return candidate, planner.Reason{Kind: planner.CannotRun, Code: "device_capacity",
				Detail: fmt.Sprintf("device needs %.2f GiB, this target has %.2f GiB", need, m.TotalMemoryGB)}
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

func plannerPolicyReason(h *Hold) planner.Reason {
	r := planner.Reason{Kind: planner.NeedsOwner, Code: h.Kind, Summary: h.Reason, Detail: h.Detail, Next: h.Next}
	if h.Expires != nil {
		r.Until = *h.Expires
	}
	switch h.Kind {
	case "upstream", "fan_out_dispatched":
		r.Kind = planner.WaitingUpstream
	case "reservation", hostAvoidanceHold, checkpointTargetHold, "startup_release", "fan_out_cap", "production_admission":
		r.Kind = planner.StartingSoon
	case "disk_headroom":
		r.Pool = "disk"
	case "capability", "production_parity", productionParityHostHold, checkpointInputExpiryDue,
		"deterministically_failed", "no_buildable_worker":
		r.Kind = planner.NeedsYou
	case "native_qualification", "building", "waiting_for_builder", "unprepared":
		r.Kind = planner.Preparing
	case "no_eligible_host", "pinned_model":
		r.Kind = planner.CannotRun
	}
	return r
}

func (q *Queue) plannerLaunchWait(j *Job, m *Machine, scan *placementScan) planner.Reason {
	for _, copy := range j.Copies {
		if copy.ProcessID != "" && !copy.ReleaseConfirmed && q.executionHost(copy.Machine) == hostID(m) {
			return planner.Reason{Kind: planner.StartingSoon, Code: "attempt_release",
				Detail: "waiting for exact release of the previous execution on this host"}
		}
	}
	if j.Spec.Needs.cpuOnly() && cpuIsolationDiagnostic(m.CPUIsolation) == cpuIsolationUnavailable {
		return planner.Reason{Kind: planner.NeedsOwner, Code: cpuIsolationUnavailable,
			Summary: cpuTargetReason(m), Next: "qualify CPU isolation on the worker"}
	}
	if why := q.capReasonFor(j, m); why != "" {
		return planner.Reason{Kind: planner.StartingSoon, Code: string(predicateProjectCapacity), Detail: why}
	}
	if !j.Spec.Needs.cpuOnly() {
		if why := inventoryWaitingReason(m); why != "" {
			return planner.Reason{Kind: planner.NeedsOwner, Code: "inventory", Detail: why}
		}
	}
	if why := sharedInputCacheReason(j.Spec, m, false); why != "" {
		return planner.Reason{Kind: planner.NeedsOwner, Code: "shared_input_cache", Detail: why}
	}
	if !environmentReady(j, m) {
		if r := q.blockedEnvironmentReport(j, m); r != nil {
			return failedPreparationWait(j, r)
		}
		if !q.canPrepareReleasedTurn(j, m) {
			return q.preparationWait(j, m)
		}
	}
	if q.preparationActive(m) || q.preparationStopping(m) {
		return q.preparationWait(nil, m)
	}
	if !capabilityFits(j, m) || !environmentCanRun(j, m) || !extensionCanRun(j, m) {
		return planner.Reason{Kind: planner.CannotRun}
	}
	if why := hostFitFailure(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB); why != "" {
		if why == "host memory" {
			// Preserve the capacity diagnosis for a measured pressure retry.
			// An ordinary learned charge can exceed today's room and still fit the host.
			if pooledMemory(j) && memoryPools(j).RAM.RetryFloorGB > 0 {
				if room := q.plannerPoolCapacity(j, m); room.Kind != "" {
					return room
				}
			}
			allowance := q.poolAllowance(m)
			if pooledMemory(j) && (allowance > 0 || m.hostMemoryAllowanceActive || m.HostMemoryBudgetMeasured) &&
				j.Spec.Needs.HostMemoryGB > allowance {
				return planner.Reason{Kind: planner.NeedsYou, Code: "memory_capacity",
					Detail: fmt.Sprintf("RAM needs %.3f GiB (typical %.3f GiB); host allowance %.3f GiB",
						j.Spec.Needs.HostMemoryGB, memoryPools(j).RAM.TypicalGB, allowance)}
			}
			why = "" // The renderer uses the measured terms below.
		}
		return planner.Reason{Kind: planner.WaitingForMemory, Machine: m.ID, Pool: "ram",
			Need:      plannerBytes(hostNeed(m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB)),
			Available: plannerBytes(m.FreeHostMemoryGB), Measured: m.HostMemoryMeasured && m.HostMemoryError == "", Detail: why}
	}
	if !q.poolCustodyAllows(j, m) {
		return planner.Reason{Kind: planner.WaitingForMemory, Code: "memory_pool_custody", Detail: q.poolCustodyWaitingReason(j, m)}
	}
	if q.workerRAMGate(j, m) != nil {
		if room := q.plannerPoolCapacity(j, m); room.Kind != "" {
			return room
		}
		return planner.Reason{Kind: planner.WaitingForMemory, Pool: "ram"}
	}
	if m.FreeMemoryGB < j.Spec.Needs.MemoryGB {
		if room := q.plannerPoolCapacity(j, m); room.Kind != "" {
			return room
		}
		return planner.Reason{Kind: planner.WaitingForMemory, Pool: "card/" + m.Device,
			Need: plannerBytes(j.Spec.Needs.MemoryGB), Available: plannerBytes(m.FreeMemoryGB),
			Measured: m.MemoryMeasured && m.MemoryError == ""}
	}
	if !cpuFits(j, m) || !q.batchCPUCeilingFits(j, m, scan) {
		reason := m.CPUCapacityReason
		if j.Spec.Needs.cpuOnly() {
			if why := cpuTargetReason(m); why != "" {
				reason = why
			}
		}
		if reason == "" {
			reason = fmt.Sprintf("CPU capacity: %d cores needed, %d cores unreserved of %d admitted",
				jobCPUCharge(j, m), m.FreeCPUCores, m.EffectiveCPUCores)
		}
		return planner.Reason{Kind: planner.StartingSoon, Pool: "cores", Code: "cpu_allowance",
			Detail: reason}
	}
	if q.preemptionReleasesPending(j) || q.launchCapacityBlocked(j, m) {
		return planner.Reason{Kind: planner.StartingSoon}
	}
	exclusiveBatch := !j.Spec.Needs.cpuOnly() || m.Devices == nil
	if exclusiveBatch && !q.batchSlotFree(m, j) {
		if q.gpuSharingBlocked(j, m) {
			return planner.Reason{Kind: planner.StartingSoon, Code: "gpu_sharing_throughput",
				Detail: "waiting for a GPU slot due to measured same-family throughput"}
		}
		return planner.Reason{Kind: planner.StartingSoon}
	}
	if !q.fitsResources(j, m, m.FreeMemoryGB) {
		if room := q.plannerPoolCapacity(j, m); room.Kind != "" {
			return room
		}
		return planner.Reason{Kind: planner.StartingSoon}
	}
	fence := q.hostBackfillFences(scan)[hostID(m)]
	if head := q.hostBackfillBlocker(j, m, fence); head != nil {
		return planner.Reason{Kind: planner.StartingSoon, Code: "backfill_reservation",
			Detail: "waiting for capacity reserved for job " + head.ID}
	}
	return planner.Reason{}
}

func (q *Queue) canPrepareReleasedTurn(j *Job, m *Machine) bool {
	p := j.PreemptionPlacement
	return p != nil && len(p.Releases) != 0 && p.Machine == m.ID && p.Session == m.Session && p.Device == m.Device &&
		q.sharedFilesReady() && environmentCanRun(j, m) && q.environmentPreparationAvailable(m)
}

func (q *Queue) plannerPoolCapacity(j *Job, m *Machine) planner.Reason {
	if !pooledMemory(j) {
		return planner.Reason{}
	}
	why := q.poolCapacityFailure(j, m)
	if why == "" && memoryPools(j).capacityWait() {
		why = "a measured pool that covers the required reservation is unavailable"
	}
	if why == "" {
		return planner.Reason{}
	}
	return planner.Reason{Kind: planner.NeedsYou, Code: "memory_capacity", Detail: why}
}

func failedPreparationWait(j *Job, r *EnvironmentReport) planner.Reason {
	reason := planner.Reason{Kind: planner.NeedsYou, Code: "deterministically_failed", Recipe: r.Key,
		Detail: environmentFailureReason(*r, j.Spec.Logs != "none"), Next: "inspect the recorded failure for the frozen environment build"}
	if environmentFailureKind(*r) == "transient" {
		reason.Kind, reason.Code, reason.Next = planner.Preparing, "waiting_for_builder", "wait for the recorded retry"
		if r.RetryAt != nil {
			reason.Until = *r.RetryAt
		}
	}
	return reason
}

func (q *Queue) preparationWait(j *Job, m *Machine) planner.Reason {
	r := planner.Reason{Kind: planner.Preparing, Code: "preparation_active", Detail: "waiting for exact preparation release"}
	var key string
	if j != nil {
		if !q.inventoryFresh(q.s.Machines[m.ID]) {
			return plannerPolicyReason(staleInventoryHold())
		}
		key = environmentKey(j, m)
		if e := qualifiedExtension(j, m); e != nil {
			key = extensionPreparationKey(*e, m)
		}
		r.Code, r.Detail = "unprepared", "no builder has started"
		if !q.environmentPreparationAvailable(m) {
			r.Code, r.Next = "waiting_for_builder", "wait for an eligible builder with a free preparation core"
		}
	}
	for _, lease := range q.s.PreparationPlans {
		if lease.Machine != m.ID || lease.Session != m.Session || lease.Kind != "environment" ||
			j == nil && !lease.Started || j != nil && lease.Key != key {
			continue
		}
		if !lease.Started {
			r.Code, r.Detail = "waiting_for_builder", "waiting for the offered builder to start"
			continue
		}
		if lease.PriorityStop == nil && preparationReported(m, lease.Key, lease.Attempt) {
			return planner.Reason{Kind: planner.Preparing, Code: "building", Detail: "worker reports building for preparation attempt " + lease.Attempt}
		}
		r.Detail = "waiting for exact preparation release for attempt " + lease.Attempt
		if j != nil && lease.PriorityStop == nil {
			r.Detail = "preparation attempt " + lease.Attempt + " authorized; no matching builder report observed"
		}
		return r
	}
	if key != "" && preparationReported(m, key, "") {
		r.Code, r.Detail = "building", "worker reports building"
	}
	return r
}

func preparationReported(m *Machine, key, attempt string) bool {
	return slices.ContainsFunc(m.EnvironmentReports, func(report EnvironmentReport) bool {
		return report.Key == key && (attempt == "" || report.Attempt == attempt) &&
			report.State == "building" && environmentReportMatches(report, m)
	})
}

func plannerVariant(q *Queue, j *Job, m *Machine) planner.Variant {
	target := machineTarget(m)
	v := planner.Variant{ID: target.Platform + "/" + m.Device, Machine: m.ID, OS: target.OS, Arch: target.Arch,
		Backend: target.Platform, Cores: j.Spec.Needs.cores(), DiskBytes: make(map[string]int64), Preparing: !environmentReady(j, m),
		Fallback: j.CPUFallbackFrom != nil && m.GPU == "cpu", HintsFit: memoryHintsFit(j, m) && q.diskHintsFit(j, m)}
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
	v.RAM = planner.Size{Minimum: plannerBytes(pools.MinimumGB), Commitment: plannerBytes(max(pools.RAM.ChargeGB, minimumHostMemoryGB))}
	if pools.Card != nil {
		v.DeviceRAM.Commitment = plannerBytes(pools.Card.ChargeGB)
		v.DeviceRAM.Minimum = plannerBytes(j.Spec.Needs.MinDeviceMemoryGB / float64(v.Devices))
		v.DeviceRAM.CommitmentKnown = measuredXPUCard(m) || m.Devices == nil && m.TotalMemoryGB > 0
	}
	work := q.diskWork(j, m)
	for _, disk := range m.DiskVolumes {
		if demand, relevant := diskVolumeDemand(j, disk, work, m); relevant {
			v.DiskBytes[disk.ID] = int64(min(demand.total(), math.MaxInt64))
		}
	}
	return v
}
