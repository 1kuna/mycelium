package myce

import (
	"cmp"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/internal/placement"
)

// The queue's side of the placement planner (plan item 4). The queue reads
// its stored facts into a snapshot under q.mu, internal/placement plans
// outside the lock, and the queue applies the plan back under q.mu, action by
// action, only while each action's fence still holds. Item 6's queue core
// replaces this adapter.

// placementFacts is one snapshot plus the waits the queue decides itself:
// jobs a queue-core blocker keeps out of placement altogether.
type placementFacts struct {
	snapshot placement.Snapshot
	waits    map[string]placement.Reason
}

type sizingKey struct {
	platform string
	cards    int
}

// planScope narrows a snapshot to one machine and the waiting jobs a plan
// placed there. Every live attempt stays in it: attempts hold their
// machine's room and count toward project limits wherever they run.
type planScope struct {
	machine string          // Empty is the whole fleet.
	jobs    map[string]bool // Waiting jobs it may place; nil is all of them.
}

// placementSnapshot reads the planner's facts. The caller holds q.mu or owns a
// detached view.
func (q *Queue) placementSnapshot(scope planScope, extra ...*Job) placementFacts {
	previous := q.memoryPlanning
	q.memoryPlanning = newMemoryPlanningCache()
	defer func() { q.memoryPlanning = previous }()

	now := q.clock.Now()
	f := placementFacts{waits: map[string]placement.Reason{}}
	s := &f.snapshot
	s.Revision = q.placementRev
	s.Policy = q.placementPolicy()
	machines := slices.Collect(maps.Values(q.s.Machines))
	slices.SortFunc(machines, func(a, b *Machine) int { return strings.Compare(a.ID, b.ID) })
	machines = slices.DeleteFunc(machines, func(m *Machine) bool { return m.Gone || scope.machine != "" && m.ID != scope.machine })
	for _, m := range machines {
		s.Machines = append(s.Machines, q.placementMachine(m, now))
	}
	releasedMoves := q.releasedMoveDemands()
	evidence := q.currentMemoryEvidence()
	jobs := append(slices.Collect(maps.Values(q.liveJobs())), extra...)
	slices.SortFunc(jobs, func(a, b *Job) int { return strings.Compare(a.ID, b.ID) })
	for _, j := range jobs {
		if j.State != "queued" && j.State != "paused" && !batchReservesCapacity(j) {
			continue
		}
		if scope.jobs != nil && !batchReservesCapacity(j) && !scope.jobs[j.ID] {
			continue
		}
		if j.State == "queued" || j.State == "paused" {
			if why, held := q.queueWait(j); held {
				f.waits[j.ID] = why
				continue
			}
		}
		pj := q.placementJob(j, machines, releasedMoves[j.ID], now)
		pj.History, pj.FamilyRuns, pj.UnifiedProductionFloor = q.learnedRuns(j, machines, evidence)
		s.Jobs = append(s.Jobs, pj)
	}
	s.Retained = q.placementReleases("")
	s.Service = q.placementService(now)
	s.FirstRuns = map[string][]float64{}
	for key, peaks := range evidence.first {
		if key.Pool == "ram" {
			platform := strings.TrimPrefix(key.Platform, memoryV2Prefix)
			s.FirstRuns[platform] = append(s.FirstRuns[platform], peaks...)
		}
	}
	return f
}

func (q *Queue) placementPolicy() placement.Policy {
	p := q.effectivePriorityPolicy()
	out := placement.Policy{Projects: map[string]placement.Project{}}
	for _, t := range p.Tiers {
		out.Tiers = append(out.Tiers, placement.Tier{Name: t.Name, Selectors: slices.Clone(t.Selectors)})
	}
	shareLimited := false
	for name, v := range q.s.Policies {
		shareLimited = shareLimited || v.MaxMemoryShare > 0
		out.Projects[name] = placement.Project{Weight: v.Weight, MaxConcurrent: v.MaxConcurrent,
			MaxConcurrentExperiments: v.MaxConcurrentExperiments, MaxMemoryShare: v.MaxMemoryShare}
	}
	if shareLimited {
		for _, m := range q.plannerMachines() {
			if !m.Gone && !m.Leaving {
				out.AcceleratorMemory += m.TotalMemoryGB
			}
		}
	}
	return out
}

// placementService is each project's recent service by tier and resource
// family: the fair-share fact.
func (q *Queue) placementService(now time.Time) []placement.Service {
	var out []placement.Service
	for key, u := range q.s.FairUsage {
		var parts [3]string
		if err := json.Unmarshal([]byte(key), &parts); err != nil {
			continue
		}
		family := "cpu"
		if parts[1] == "gpu" {
			family = "accelerator"
		}
		out = append(out, placement.Service{Tier: parts[0], Family: family, Project: parts[2], Seconds: decayed(u, now), At: now})
	}
	slices.SortFunc(out, func(a, b placement.Service) int {
		return cmp.Or(strings.Compare(a.Tier, b.Tier), strings.Compare(a.Family, b.Family), strings.Compare(a.Project, b.Project))
	})
	return out
}

// placementMachine is one worker's latest report and the queue's facts about
// it, in the planner's terms.
func (q *Queue) placementMachine(m *Machine, now time.Time) placement.Machine {
	t := machineTarget(m)
	host := hostID(m)
	policy := q.s.HostMaintenance[host]
	pm := placement.Machine{ID: m.ID, OS: t.OS, Arch: t.Arch, Session: m.Session,
		MeasuredGroups:      slices.Contains(m.Capabilities, measuredXPUGroupCapability),
		GuardedUnifiedProbe: hostHasUnifiedCUDA(m) && q.freshMemoryPools(m, now) && ramStopKeep(m, t.OS) > 0,
		LastMemoryStop:      q.poolLastStop[host],
		Slots:               q.machineJobLimit(m),
		SingleBatch:         m.Devices == nil || len(q.unreported) > 0,
		Gone:                m.Leaving || m.Replacement != nil,
		Disabled: q.maintenanceBlocked(host) || m.Recovering || availabilityBlocked(m) || workerMemoryHold(m) != nil ||
			q.fleetTakeoverFence(host) || q.hostHygieneReason(m) != "" || m.CPUCapacityReason != "" || q.startupReleaseHold(host).Kind != "",
		Silent:     q.unreported[m.ID] || q.workerSuspect(m, now),
		Dedicated:  !ownerGated(m),
		Builder:    m.EnvironmentBuilder && q.sharedFilesReady(),
		SharedHost: policy.SharedHost != nil,
		Cached:     slices.Clone(m.CachedSharedInputs),
	}
	if pm.SharedHost {
		pm.Builder = pm.Builder && m.SharedHost != nil && m.SharedHostReason == "" &&
			m.EffectiveCPUCores > 0 && m.FreeHostMemoryGB > 0 &&
			q.hostPressureReason(m) == "" && q.sharedOwnerPressure(m) == ""
	}
	pm.Cores, _ = cpuCapacity(m)
	if b := policy.CPUBudgetCores; b != nil && *b > 0 {
		pm.Cores = min(pm.Cores, *b)
	}
	if m.cpuLedger {
		pm.Cores = m.EffectiveCPUCores
		if pm.Cores == 0 {
			pm.Disabled = true
		}
	}
	localCores := 0
	for _, j := range q.liveJobs() {
		if !batchReservesCapacity(j) {
			continue
		}
		if j.Machine == m.ID {
			localCores += jobCPUCharge(j, m)
		} else if q.executionHost(j.Machine) == host {
			pm.OccupiedSlots++
		}
	}
	for _, release := range q.s.HostReleases {
		if release.Preparation || release.Host != host || q.liveRelease(release) {
			continue
		}
		if release.Machine == m.ID {
			localCores += max(1, release.CPUCores)
		} else {
			pm.OccupiedSlots++
		}
	}
	for _, l := range q.s.PreparationPlans {
		if l.Kind != "environment" || l.Machine != m.ID || l.Session != m.Session || !l.Started {
			continue
		}
		p := placement.Preparation{Environment: l.Key, Job: l.Demand, Launch: l.Attempt,
			Cores: max(1, l.CPUCores), Device: l.acceleratorSetup(), Whole: l.PreparationMemoryGB > 0}
		if l.Spec != nil {
			p.Project, p.Class = l.Spec.Project, jobClass(*l.Spec)
		}
		if j := q.s.Jobs[l.Demand]; j != nil {
			p.PreemptionCount = j.PreemptionCount
		}
		if l.StartedAt != nil {
			p.Started = *l.StartedAt
		}
		if l.StopAt != nil {
			p.Stopping = true
			p.StopDeadline = l.StopAt.Add(q.preemptionGrace())
			p.StopOverdue = !now.Before(p.StopDeadline)
		}
		if l.PriorityStop != nil {
			p.StopFor = l.PriorityStop.Demand
		}
		localCores += p.Cores
		pm.Preparing = append(pm.Preparing, p)
	}
	slices.SortFunc(pm.Preparing, func(a, b placement.Preparation) int { return cmp.Compare(a.Launch, b.Launch) })
	pm.OccupiedCores = max(0, m.CPUInUseCores-localCores)
	physical := 0.0
	if m.CapabilityProfile != nil {
		physical = float64(m.CapabilityProfile.SystemMemoryBytes) / (1 << 30)
	}
	if o := m.MemoryObservation; validHostMemoryObservation(o) {
		physical = o.TotalGB
	}
	pm.MemoryTotal = max(physical, m.HostAvailableMemoryGB)
	pm.RAM = q.placementRAM(m, now)
	devices := m.Devices
	if devices == nil && m.GPU != "" && m.GPU != "cpu" {
		devices = []MachineDevice{{ID: legacyCard, Platform: m.GPU, UnifiedMemory: m.UnifiedMemory, FreeMemoryGB: m.FreeMemoryGB,
			TotalMemoryGB: m.TotalMemoryGB, BudgetGB: m.TotalMemoryGB, MemoryMeasured: m.MemoryMeasured, Reason: m.MemoryError}}
	}
	measuredCard := hasMeasuredXPU(m)
	for _, d := range devices {
		view := d.machine(*m)
		c := placement.Card{ID: d.ID, Backend: d.Platform, Unified: d.UnifiedMemory, OffReason: d.Reason}
		if why := inventoryWaitingReason(&view); why != "" {
			c.OffReason = why
		}
		if m.Devices != nil && q.deviceAdmissionBlocked(&view) {
			c.OffReason = "turned off by the operator"
		}
		c.Off = c.OffReason != ""
		reading := d.FreeMemoryGB - d.ReserveMemoryGB
		capacity := d.BudgetGB
		if capacity == 0 {
			capacity = d.TotalMemoryGB
		}
		// Fixed-budget workers deduct their executions from FreeMemoryGB.
		// The planner debits that custody itself, including unreported offers.
		measured := measuredCard && d.Platform == "xpu" && !d.UnifiedMemory
		fixed := !measured && !d.MemoryMeasured && (d.MemoryMode == "fixed" || m.Devices == nil && d.Platform == "fake")
		if fixed {
			reading = capacity - d.ReserveMemoryGB
		}
		c.Pool = placement.Pool{Free: reading, Reading: &reading, Capacity: capacity,
			Measured: measured, Declared: fixed, Usage: map[placement.AttemptKey]placement.Usage{}}
		if !d.MemoryMeasured && d.FreeMemoryGB <= 0 && !c.Measured && !(fixed && capacity > 0) {
			c.Unknown = true
		}
		for key, sample := range q.hostMemorySamples[m.ID] {
			if sample.devicePeakGB > 0 && key.session == m.Session && slices.Contains(q.attemptDevices(key.job, key.attempt), d.ID) {
				// A retained peak raises custody. Only a current pool sample
				// can establish how much of that charge is already resident.
				c.Usage[placement.AttemptKey{Job: key.job, Attempt: key.attempt}] = placement.Usage{HighWater: sample.devicePeakGB}
			}
		}
		if p := memoryPoolReading(m, "card/"+d.ID); p != nil {
			q.placementSample(&c.Pool, m, p, 0, now)
		} else if c.Measured {
			c.Unknown = true // A measured card admits only from its sample.
		}
		pm.Cards = append(pm.Cards, c)
	}
	return pm
}

// Retained releases can outlive the job's active attempt. Charge them
// separately and give no release credit until an exact worker acknowledgement.
func (q *Queue) placementReleases(machine string) []placement.RetainedAttempt {
	var retained []placement.RetainedAttempt
	for _, key := range slices.Sorted(maps.Keys(q.s.HostReleases)) {
		r := q.s.HostReleases[key]
		if r.Preparation || machine != "" && r.Machine != machine {
			continue
		}
		owner := q.s.Machines[r.Machine]
		if owner == nil {
			continue
		}
		j := q.s.Jobs[r.Job]
		if q.liveRelease(r) {
			continue
		}
		job := placement.Job{ID: r.Job, Unbounded: true}
		if j != nil {
			job.Project, job.Class = j.Spec.Project, jobClass(j.Spec)
		}
		a := placement.Attempt{Number: r.Attempt, Machine: r.Machine, Session: r.Session,
			Cores: max(1, r.CPUCores), RAM: max(r.HostChargeGB, r.HostMemoryGB), Card: r.MemoryGB, Stopping: true, StopOverdue: true}
		view := owner
		if r.CPUOnly {
			view = cpuMachineView(owner)
		} else {
			a.Devices = slices.Clone(r.Devices)
			if len(a.Devices) == 0 {
				switch {
				case owner.Devices == nil:
					a.Devices = []string{legacyCard}
				case r.Device != "":
					a.Devices = []string{r.Device}
				default:
					for _, card := range owner.Devices {
						a.Devices = append(a.Devices, card.ID)
					}
				}
			}
			view = allocationMachine(owner, a.Devices)
		}
		a.Platform = placementPlatform(view)
		if measuredDarwinMemory(view) {
			var frozen *MemoryPools
			if j != nil {
				for _, copy := range j.Copies {
					if copy.Attempt == r.Attempt && copy.Machine == r.Machine && copy.Session == r.Session {
						frozen = copy.Memory
						break
					}
				}
				if j.Attempt == r.Attempt && j.Machine == r.Machine && j.Session == r.Session {
					frozen = j.Memory
				}
			}
			a.UnknownSizing = frozen == nil
			alone := a.UnknownSizing || darwinFloorRAM(frozen)
			a.Solitary = &alone
		}
		retained = append(retained, placement.RetainedAttempt{Job: job, Attempt: a})
	}
	return retained
}

func (q *Queue) liveRelease(r HostRelease) bool {
	j := q.s.Jobs[r.Job]
	return j != nil && batchReservesCapacity(j) && r.Attempt == j.Attempt && r.Machine == j.Machine && r.Session == j.Session
}

// attemptDevices are the cards a job's current attempt holds.
func (q *Queue) attemptDevices(job string, attempt int) []string {
	if j := q.s.Jobs[job]; j != nil && j.Attempt == attempt {
		if len(j.AllocatedDevices) == 0 {
			return []string{legacyCard}
		}
		return j.AllocatedDevices
	}
	return nil
}

// legacyCard names the one card of a worker that reports no device list.
const legacyCard = "0"

func (q *Queue) placementRAM(m *Machine, now time.Time) placement.Pool {
	keep := q.pooledKeep(m)
	pool := placement.Pool{Measured: usesMeasuredRAM(m), Allowance: m.HostMemoryBudgetGB, AllowanceActive: m.hostMemoryAllowanceActive, Capacity: q.poolAllowance(m),
		Keep: keep, Declared: m.MemoryShadow == nil, Usage: map[placement.AttemptKey]placement.Usage{},
		Unknown: !m.HostMemoryMeasured || m.HostMemoryError != ""}
	if !pool.Measured {
		// The host's own reading: its available memory within its raw free
		// memory less the margin, from the worker sharing the host that is
		// shortest of it.
		live := q.hostLiveCapacity(m)
		if live.known {
			reading := live.capacity
			if ledger := q.hostMemoryLedgers[m.ID]; ledger != nil {
				pool.Allowance = ledger.AllowanceGB
				reading -= ledger.OwnersHoldGB
				for _, o := range ledger.Owners {
					if o.Machine != m.ID {
						pool.OutsideCommitment += o.ChargeGB
						reading -= o.GrowthGB
					}
				}
			}
			pool.Reading = &reading
		} else {
			pool.Unknown = true
		}
	}
	for key, sample := range q.hostMemorySamples[m.ID] {
		if key.session == m.Session && (sample.footprintGB > 0 || sample.peakGB > 0) {
			u := placement.Usage{HighWater: max(sample.peakGB, sample.footprintGB)}
			if sample.freshAt(now) {
				u.Footprint, u.Sampled = sample.footprintGB, true
			}
			pool.Usage[placement.AttemptKey{Job: key.job, Attempt: key.attempt}] = u
		}
	}
	if p := memoryPoolReading(m, "ram"); p != nil {
		q.placementSample(&pool, m, p, keep, now)
		if pool.Measured {
			for _, o := range q.hostMemoryLedger(m).Owners {
				if o.Machine != m.ID {
					pool.OutsideCommitment += o.ChargeGB
					pool.Free -= o.GrowthGB
				}
			}
		}
	} else if pool.Measured {
		pool.Unknown = true
	}
	if q.s.HostMaintenance[hostID(m)].SharedHost != nil || m.SharedHost != nil {
		view := *m
		capacity := q.sharedHostRoom(&view, math.Inf(1), 0)
		if pool.AllowanceActive || pool.Allowance > 0 {
			capacity = min(capacity, pool.Allowance)
		}
		pool.Allowance, pool.AllowanceActive = capacity, true
	}
	return pool
}

// placementSample reads a worker's pool sample: free room above the keep,
// the forecast, pressure and each attempt's use there.
func (q *Queue) placementSample(dst *placement.Pool, m *Machine, p *MemoryShadowPool, keep float64, now time.Time) {
	dst.Stale = !q.freshMemoryPools(m, now)
	dst.SampledAt = m.MemoryShadow.sampledAt
	dst.Keep, dst.Pressure = max(keep, p.KeepGB), p.PressureWarning
	dst.Capacity = max(dst.Capacity, p.CapacityGB)
	dst.OwnersGrowth = max(0, p.OwnersForecastGB-p.OwnersGB)
	if p.FreeGB != nil {
		dst.Free, dst.Forecast = *p.FreeGB, p.ForecastFreeGB
		if dst.Forecast != nil && dst.OwnersGrowth > 0 && q.unpairedCUDAOwners(m, p) {
			forecast := *dst.Forecast + dst.OwnersGrowth
			dst.Forecast, dst.OwnersGrowth = &forecast, 0
		}
	} else {
		dst.Free -= p.KeepGB
	}
	// The queue's own keep, when larger than the worker's, comes out of the
	// room the sample reports.
	dst.Free -= max(0, keep-p.KeepGB)
	for _, a := range p.Attempts {
		u := placement.Usage{Expected: a.ExpectedGB, ExpectedKnown: true}
		if a.FootprintGB != nil {
			u.HighWater = max(a.HighWaterGB, *a.FootprintGB)
			if !dst.Stale {
				u.Footprint, u.Sampled = *a.FootprintGB, true
			}
		}
		dst.Usage[placement.AttemptKey{Job: a.ID, Attempt: a.Attempt}] = u
	}
}

// Unified CUDA device counters update independently of physical RAM. The
// residual between them can include an attempt's own allocations, so it
// cannot establish an external owner's growth rate.
func (q *Queue) unpairedCUDAOwners(m *Machine, p *MemoryShadowPool) bool {
	if p.Name != "ram" || !hostHasUnifiedCUDA(m) {
		return false
	}
	for _, a := range p.Attempts {
		j := q.s.Jobs[a.ID]
		if j != nil && j.Attempt == a.Attempt && j.Machine == m.ID && j.Session == m.Session &&
			!j.Spec.Needs.cpuOnly() && unifiedCUDA(allocationMachine(m, j.AllocatedDevices)) {
			return true
		}
	}
	return false
}

// queueWait is the wait of a job a queue-core blocker keeps out of placement.
func (q *Queue) queueWait(j *Job) (placement.Reason, bool) {
	switch {
	case cancelled(j):
		return placement.Reason{Kind: placement.CannotRun, Code: "cancelled", Detail: "the job is cancelled"}, true
	case jobPaused(j):
		return placement.Reason{}, false
	}
	if h := q.checkpointInputHold(j); h != nil {
		return holdWait(h), true
	}
	if h := q.fanOutCapHold(j); h != nil {
		return placement.Reason{Kind: placement.WaitingUpstream, Code: h.Kind, Detail: h.Reason}, true
	}
	if h := fanOutDispatchedHold(j); h != nil {
		return placement.Reason{Kind: placement.WaitingUpstream, Code: h.Kind, Detail: h.Reason}, true
	}
	if needsNASCheckpoint(j) && !q.checkpointsAvailable() {
		return placement.Reason{Kind: placement.NeedsOwner, Code: "checkpoint_root", Detail: "queue NAS checkpoint storage is unavailable"}, true
	}
	if q.sharedFileHold(j) {
		return placement.Reason{Kind: placement.NeedsOwner, Code: "file_store_capacity", Detail: "waiting for file store capacity"}, true
	}
	return placement.Reason{}, false
}

// holdWait carries a queue-core hold in the planner's vocabulary.
func holdWait(h *Hold) placement.Reason {
	r := placement.Reason{Kind: placement.NeedsOwner, Code: h.Kind, Detail: strings.TrimSpace(strings.Trim(h.Reason+": "+h.Detail, ": "))}
	if h.Expires != nil {
		r.Until = *h.Expires
	}
	switch h.Kind {
	case "upstream", "fan_out_dispatched", "fan_out_cap":
		r.Kind = placement.WaitingUpstream
	case "reservation", hostAvoidanceHold, checkpointTargetHold, "startup_release", "production_admission", "attempt_release":
		r.Kind = placement.StartingSoon
	case checkpointInputExpiryDue, "deterministically_failed":
		r.Kind = placement.NeedsYou
	case "native_qualification", "building", "waiting_for_builder", "unprepared":
		r.Kind = placement.Preparing
	case "no_eligible_host", "pinned_model", "host_requirement", "capability", "production_parity", productionParityHostHold:
		// A shared host's profile and an unapproved production machine kind
		// rule the machine out; the job itself isn't broken.
		r.Kind = placement.CannotRun
	}
	return r
}

// releasedMoveDemands reports which demands have secured a turn through a
// scarce-host move. Other stop confirmations only change available room.
func (q *Queue) releasedMoveDemands() map[string]bool {
	out := map[string]bool{}
	pending := map[string]bool{}
	for _, j := range q.liveJobs() {
		if stop := priorityStop(j); j.State == "stopping" && stop != nil && stop.Cause == scarceHostYieldCause && stop.Demand != "" {
			out[stop.Demand] = true
			if !j.ReleaseConfirmed {
				pending[stop.Demand] = true
			}
		}
		if n := len(j.AttemptHistory); n > 0 {
			if stop := j.AttemptHistory[n-1].PriorityStop; stop != nil && stop.Cause == scarceHostYieldCause && stop.Demand != "" {
				out[stop.Demand] = true
			}
		}
	}
	for d := range pending {
		out[d] = false
	}
	return out
}

func (q *Queue) placementJob(j *Job, machines []*Machine, releasedMove bool, now time.Time) placement.Job {
	s := j.Spec
	pj := placement.Job{ID: j.ID, Project: s.Project, Class: jobClass(s), QueuedAt: j.Queued, WaitingSince: j.WaitingSince,
		Experiment: s.Priority == "experiment", DeclaredCardGB: s.Needs.MemoryGB,
		Front: j.Front, Paused: jobPaused(j) || j.ID == q.rankReclaimPausing, Continuation: j.Dependency != nil || s.After != nil,
		ReleasedMove:      releasedMove && j.State == "queued",
		MaintenanceResume: j.MaintenanceResume != nil && j.State == "queued", Resumable: s.Resumable,
		Unbounded: !finiteYieldJob(j), PreemptionCount: j.PreemptionCount, PressureStopped: pressureStoppedBefore(j, j.Attempt+1)}
	if s.Deadline != nil {
		pj.Deadline = *s.Deadline
	}
	if !dependencyReady(j) {
		pj.Upstream = "its upstream job"
		if s.After != nil {
			pj.Upstream = s.After.Job
		}
	}
	for _, input := range s.SharedInputs {
		pj.SharedInputs = append(pj.SharedInputs, input.key())
	}
	slices.Sort(pj.SharedInputs)
	if j.ReclaimProtectedSeconds > 0 {
		pj.Guard = time.Duration(min(j.ReclaimProtectedSeconds, rankReclaimMaxGuard.Seconds()) * float64(time.Second))
	}
	if y := j.ScarceHostYield; y != nil && y.Demand != "" {
		pj.Yield = &placement.Yield{Demand: y.Demand, Machine: y.Machine}
	}
	n := &pj.Needs
	switch {
	case s.cpuFallback():
		n.Backends = append(slices.Clone(s.Needs.Platform.Required), "cpu")
		if len(s.Needs.Platform.Required) == 0 {
			n.Backends = []string{"any", "cpu"}
		}
	case s.Needs.cpuOnly():
	case len(s.Needs.Platform.Required) > 0:
		n.Backends = slices.Clone(s.Needs.Platform.Required)
	default:
		n.Backends = []string{"any"}
	}
	n.Cores = max(s.Needs.cores(), frozenCPUCharge(j))
	n.HostRAM, n.MinRAM, n.MinCard, n.CardHint = s.Needs.HostMemoryGB, s.Needs.MinHostMemoryGB, s.Needs.MinDeviceMemoryGB, s.Needs.MemoryGB
	if s.Needs.cpuOnly() {
		n.CardHint, n.MinCard = 0, 0
	}
	n.Reasons = maps.Clone(s.RequirementReasons)
	for _, t := range s.Targets {
		n.Targets = append(n.Targets, placement.Target{OS: t.OS, Arch: t.Arch})
	}
	if s.ExclusiveDevice {
		n.Exclusive = "device"
	}
	// One reasoned pin: a hard host requirement naming one machine, and a
	// hard device requirement naming one card.
	if s.hardHostPin() && len(s.AllowedMachines) == 1 && len(s.ExcludedMachines) == 0 {
		n.Pin.Machine = s.AllowedMachines[0]
	}
	if g := s.Needs.GPU; g != nil && hardDevicePin(s) && len(g.Devices) == 1 {
		n.Pin.Device = g.Devices[0]
	}
	for host, spans := range j.HostAvoidance {
		for _, a := range spans {
			if !a.activeAt(now) {
				continue
			}
			for _, m := range machines {
				if hostID(m) != host {
					continue
				}
				if n.AvoidUntil == nil {
					n.AvoidUntil = map[string]time.Time{}
				}
				if a.Until.After(n.AvoidUntil[m.ID]) {
					n.AvoidUntil[m.ID] = a.Until
				}
			}
		}
	}
	if j.State == "queued" || j.State == "paused" {
		needsEnvironment := environmentNeeded(j)
		pj.SetupOnDevice = s.extensionJob() && !s.Needs.cpuOnly()
		pj.Barred = map[string]placement.Reason{}
		pj.Routes = map[string]map[string]placement.TargetFacts{}
		for _, m := range machines {
			if why, barred := q.placementBar(j, m); barred {
				pj.Barred[m.ID] = why
				continue
			}
			routes := map[string]placement.TargetFacts{}
			for _, view := range q.barViews(j, m) {
				device := ""
				if view.GPU != "cpu" {
					device = view.Device
					if m.Devices == nil {
						device = legacyCard
					}
				}
				target := q.placementTarget(j, view)
				if target == nil {
					routes[device] = placement.TargetFacts{Barred: placement.Reason{Kind: placement.CannotRun,
						Code: "extension_variant", Machine: view.ID, Detail: "no compatible workload variant runs here"}}
					continue
				}
				reason, failedRecipe := q.viewBar(target, view)
				var reservation placement.Reason
				if !q.reservationAllows(target, view) {
					reservation = placement.Reason{Kind: placement.WaitingForRoom, Code: "reservation", Machine: m.ID, Detail: "capacity here is reserved or draining"}
				}
				var recipe string
				var dependencies []string
				if needsEnvironment && reason.Kind == "" && !(environmentReady(target, view) && (!s.extensionJob() || qualifiedExtension(target, view) != nil)) {
					recipe = q.plannedPreparation(target, view, "").recipe.Key
					if recipe == "" {
						reason = placement.Reason{Kind: placement.CannotRun, Code: "environment", Machine: m.ID, Detail: "can't prepare its environment"}
					}
					if target.CommandDiscovery != nil {
						for _, member := range commandEnvironmentRecipes(target, view) {
							if !slices.Contains(view.Environments, member.Key) {
								dependencies = append(dependencies, member.Key)
							}
						}
					}
				}
				host, card := admissionMemoryHints(target)
				n := target.Spec.Needs
				minimum := max(n.MinHostMemoryGB, memoryMemberFloor(target, view))
				if j.HostMemoryOverrideGB > 0 {
					minimum = max(minimum, j.HostMemoryOverrideGB)
				}
				cores := n.cores()
				if cpu := q.cpuDemandFor(target, view); cpu != nil {
					cores = cpu.ChargeCores
				}
				routes[device] = placement.TargetFacts{Barred: reason, Reservation: reservation, FailedRecipe: failedRecipe, Preparation: recipe, RequiredRecipes: dependencies,
					Resources: placement.TargetResources{Cores: max(1, cores), HostRAM: host, MinRAM: minimum,
						MinCard: max(n.MinDeviceMemoryGB, target.DeviceMemoryFloorGB), CardHint: card}}
			}
			pj.Routes[m.ID] = routes
		}
	}
	pj.Attempts = q.earlierAttempts(j)
	if batchReservesCapacity(j) {
		pj.MoveCost = measuredMoveGrace(j)
		if m := allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices); m != nil {
			if seconds, known := measuredSetupSeconds(j, m, true); known {
				pj.MoveCost += time.Duration(seconds * float64(time.Second))
			}
		}
		pj.Attempts = append(pj.Attempts, q.liveAttempt(j))
		pj.Saved, pj.Resume = q.portableSave(j)
	}
	return pj
}

// earlierAttempts are the job's finished attempts that ran: their charges,
// the peaks they reached and how they ended. A retry is sized from them.
func (q *Queue) earlierAttempts(j *Job) []placement.Attempt {
	var out []placement.Attempt
	for _, c := range j.Copies {
		if c.StartedAt == nil || c.Memory == nil || c.Attempt == j.Attempt && batchReservesCapacity(j) {
			continue
		}
		platform := c.Memory.Platform
		if platform == "" {
			owner := q.s.Machines[c.Machine]
			if owner == nil {
				continue
			}
			view := allocationMachine(owner, c.AllocatedDevices)
			if len(c.AllocatedDevices) == 0 && (owner.Devices != nil || j.Spec.Needs.cpuOnly()) {
				view = cpuMachineView(owner)
			} else if len(c.AllocatedDevices) > 0 && view == owner && owner.Devices != nil {
				continue
			}
			platform = placementPlatform(view)
		}
		if p := strings.Split(platform, "/"); len(p) == 3 {
			platform = p[0] + "/-/" + p[1] + "/" + p[2]
		}
		a := placement.Attempt{Number: c.Attempt, Machine: c.Machine, Session: c.Session, Platform: platform, Devices: slices.Clone(c.AllocatedDevices),
			RAM: c.Memory.RAM.ChargeGB, HighWaterRAM: c.Memory.RAM.PeakGB, Started: *c.StartedAt, Ended: "lost"}
		if card := c.Memory.Card; card != nil && len(c.AllocatedDevices) <= 1 {
			a.Card, a.HighWaterCard = card.ChargeGB, card.PeakGB
		}
		if c.StopCause == memoryPressureCause || c.PriorityStop != nil && c.PriorityStop.Cause == memoryPressureCause {
			a.Ended = "memory"
		}
		out = append(out, a)
	}
	slices.SortFunc(out, func(a, b placement.Attempt) int { return cmp.Compare(a.Number, b.Number) })
	return out
}

// portableSave is a verified checkpoint of the live attempt and the
// platforms ("os/arch/backend") its resume compatibility proves it resumes
// on: what a MY-26 move needs.
func (q *Queue) portableSave(j *Job) (bool, []string) {
	r := j.Spec.ResumeCompatibility
	if !j.Spec.Resumable || r == nil || !finiteYieldJob(j) {
		return false, nil
	}
	generation := j.YieldGeneration
	if j.FileTransport {
		generation = 0
		if save, ok := j.FileCheckpoints[j.Attempt]; ok {
			generation = save.Generation
		}
	}
	if generation <= 0 {
		return false, nil
	}
	var resume []string
	for _, t := range r.Targets {
		resume = append(resume, t.Target.OS+"/"+t.Target.Arch+"/"+t.Target.Platform)
	}
	return true, resume
}

// environmentNeeded reports a job that runs in a prepared environment.
func environmentNeeded(j *Job) bool {
	return j.Spec.Environment.Key() != "" || len(j.EnvironmentRecipes) > 0 || j.CommandDiscovery != nil || j.Spec.extensionJob()
}

// liveAttempt is the job's current execution, which holds its resources until
// the worker confirms release.
func (q *Queue) liveAttempt(j *Job) placement.Attempt {
	owner := q.s.Machines[j.Machine]
	a := placement.Attempt{Number: j.Attempt, Machine: j.Machine, Session: j.Session, Live: true, Stopping: j.State == "stopping"}
	if a.Stopping {
		a.StopDeadline = q.batchCreditUntil(j)
		a.StopOverdue = !a.StopDeadline.IsZero() && !q.clock.Now().Before(a.StopDeadline)
	}
	if owner != nil {
		view := allocationMachine(owner, j.AllocatedDevices)
		if j.Spec.Needs.cpuOnly() {
			view = startView(owner, nil, true)
		}
		a.Platform = placementPlatform(view)
		a.Cores = jobCPUCharge(j, owner)
		if unifiedCUDA(view) && !usesMeasuredRAM(owner) && j.Session == owner.Session && j.StartedAt != nil {
			sample := q.hostMemorySamples[j.Machine][jobKey(*j)]
			now := q.clock.Now()
			if (sample.deviceAt.IsZero() || now.Sub(sample.deviceAt) >= deviceMemorySampleFreshFor) && q.hostLiveCapacity(owner).known {
				// A unified allocation can already be inside the physical
				// reading while all its estimated growth is still reserved.
				// Only a production release forecast credits the overlap.
				_, growth := q.hostJobChargeGrowth(j)
				_, card := admissionMemoryHints(j)
				a.UnifiedReleaseRAM = min(growth, card, owner.hostReservationDebtGB)
			}
		}
		if owner.Devices == nil && !j.Spec.Needs.cpuOnly() && owner.GPU != "cpu" {
			a.Devices = []string{legacyCard}
		}
	}
	if a.Devices == nil {
		a.Devices = slices.Clone(j.AllocatedDevices)
	}
	if pooledMemory(j) {
		p := memoryPools(j)
		a.RAM, a.Measured = p.RAM.ChargeGB, p.MeasuredRAM
		alone := exclusiveRAM(p) || measuredDarwinMemory(owner) && darwinFloorRAM(&p)
		a.Solitary = &alone
		if p.Card != nil {
			a.Card = p.Card.ChargeGB
		}
	} else if owner != nil {
		a.RAM, a.Card = hostNeed(owner, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB), deviceShareGB(j)
	}
	if sample, ok := q.hostMemorySamples[j.Machine][jobKey(*j)]; ok {
		a.HighWaterRAM, a.HighWaterCard = sample.peakGB, sample.devicePeakGB
	}
	if pooledMemory(j) {
		// Retained peaks survive a queue restart (retainHostMemoryCharges).
		p := memoryPools(j)
		a.HighWaterRAM = max(a.HighWaterRAM, p.RAM.PeakGB)
		if p.Card != nil {
			a.HighWaterCard = max(a.HighWaterCard, p.Card.PeakGB)
		}
	}
	if j.AssignedAt != nil {
		a.Offered = *j.AssignedAt
	}
	if j.StartedAt != nil {
		a.Started = *j.StartedAt
	}
	if stop := priorityStop(j); stop != nil && j.State == "stopping" {
		a.StopFor = stop.Demand
		switch {
		case stop.Cause == memoryPressureCause:
			a.StopCause = "memory"
		case stop.Cause == scarceHostYieldCause:
			a.StopCause = "move"
		case stop.Cause == priorityPreemptionCause && stop.Policy.Index == q.priorityMatch(j.Spec).Index:
			a.StopCause = "rank"
		case stop.Cause == priorityPreemptionCause:
			a.StopCause = "priority"
		}
	} else if j.State == "stopping" {
		a.StopCause = "maintenance"
	}
	return a
}

// placementPlatform is a target view's platform in the planner's form:
// OS, architecture, backend and memory layout.
func placementPlatform(m *Machine) string {
	t := machineTarget(m)
	layout := "discrete"
	switch {
	case t.Platform == "cpu":
		layout = "host"
	case m.UnifiedMemory:
		layout = "unified"
	}
	return strings.Join([]string{t.OS, t.Arch, t.Platform, layout}, "/")
}

// placementViews is each sizing view the machines offer: platform and the
// card counts a group can take there.
// learnedRuns are the job's clean runs as the queue's evidence records them:
// its exact work's peaks and its family's, per sizing platform and card count,
// with the last measured duration there. A size the evidence raised after a
// memory stop is one more run at the raised size.
func (q *Queue) learnedRuns(j *Job, machines []*Machine, evidence *memoryEvidence) (history, family []placement.Run, productionFloor float64) {
	seen := map[sizingKey]bool{}
	for _, m := range machines {
		for _, view := range q.sizingViews(j, m) {
			platform := placementPlatform(view)
			k := sizingKey{platform: sizingPlatform(platform), cards: max(1, len(view.groupMembers))}
			if seen[k] {
				continue
			}
			seen[k] = true
			var extension *Extension
			if j.Spec.extensionJob() {
				extension = qualifiedExtension(j, view)
			}
			key, work := pooledEvidenceKeyForExtension(j, view, extension)
			if unifiedCUDAProduction(j, view) {
				productionFloor = max(productionFloor, evidence.completedRAMFloor(key))
			}
			card := key
			card.Pool = "card"
			took := time.Duration(0)
			if e, ok := q.estimateCompletion(j, view); ok && e.seconds > 0 && e.seconds < float64(math.MaxInt64)/float64(time.Second) {
				took = time.Duration(e.seconds * float64(time.Second))
			}
			// A sampling worker's runs are learned under the v2 keys; a
			// worker that doesn't sample attempts records its peaks under
			// the earlier keys.
			series := func(store map[memoryEvidenceKey]memoryEvidenceSeries, k memoryEvidenceKey) memoryEvidenceSeries {
				if v := store[k.v2()]; len(v.Peaks) > 0 || v.Raise != nil || v.Lower > 0 {
					return v
				}
				return store[k]
			}
			exact, exactCard := series(evidence.exact, key), series(evidence.exact, card)
			floor := func(s memoryEvidenceSeries) float64 {
				peak := s.Lower
				if s.Raise != nil {
					peak = max(peak, s.Raise.PeakGB, s.Raise.ExpectedGB)
				}
				return 2 * peak
			}
			cardPeaks := exactCard.Peaks
			familyCardPeaks := series(evidence.family, card.familyKey()).Peaks
			cardFloor := floor(exactCard)
			if k.cards == 1 && needsXPUCardInputEvidence(j, card) {
				// Only a covered input can share a single XPU card. Clean
				// peaks for other inputs still teach host RAM.
				cardPeaks, familyCardPeaks, cardFloor = nil, nil, 0
				if size := evidence.expectedXPUCard(j, card, work, 0, 0, false); !size.Alone {
					cardFloor = size.ChargeGB
				}
			}
			history = append(history, evidenceRuns(platform, k.cards, exact.Peaks, cardPeaks, took)...)
			if ram := floor(exact); ram > 0 || cardFloor > 0 {
				history = append(history, placement.Run{Platform: platform, Cards: k.cards, RAMFloor: ram, CardFloor: cardFloor})
			}
			fam := evidenceRuns(platform, k.cards, series(evidence.family, key.familyKey()).Peaks, familyCardPeaks, 0)
			family = append(family, fam...)
		}
	}
	return history, family, productionFloor
}

// evidenceRuns pairs a series' RAM and card peaks, newest last, as runs.
func evidenceRuns(platform string, cards int, ram, card []float64, took time.Duration) []placement.Run {
	var out []placement.Run
	for i, peak := range ram {
		r := placement.Run{Platform: platform, Cards: cards, RAM: peak}
		if k := len(card) - len(ram) + i; k >= 0 && k < len(card) {
			r.Card = card[k]
		}
		out = append(out, r)
	}
	if n := len(out); n > 0 {
		out[n-1].Took = took
	}
	return out
}

func sizingPlatform(platform string) string {
	if p := strings.Split(platform, "/"); len(p) == 4 {
		return p[0] + "/" + p[2] + "/" + p[3]
	}
	return platform
}

// sizingViews are the target views a job could size on: the CPU view for CPU
// work (and opted-in fallback), each card, and each group of cards.
func (q *Queue) sizingViews(j *Job, m *Machine) []*Machine {
	var out []*Machine
	if j.Spec.Needs.cpuOnly() || j.Spec.cpuFallback() {
		if m.Devices == nil && m.GPU == "cpu" {
			out = append(out, m)
		} else {
			out = append(out, cpuMachineView(m))
		}
	}
	if j.Spec.Needs.cpuOnly() {
		return out
	}
	if m.Devices == nil {
		if m.GPU != "" && m.GPU != "cpu" {
			out = append(out, m)
		}
		return out
	}
	byBackend := map[string][]string{}
	for _, d := range m.Devices {
		byBackend[d.Platform] = append(byBackend[d.Platform], d.ID)
		if len(byBackend[d.Platform]) == 1 {
			out = append(out, allocationMachine(m, []string{d.ID}))
		}
	}
	for _, ids := range byBackend {
		for k := 2; k <= len(ids); k++ {
			out = append(out, allocationMachine(m, ids[:k]))
		}
	}
	return out
}

// barViews are the target views a job could start on: the CPU view for CPU
// work and opted-in fallback, and each card.
func (q *Queue) barViews(j *Job, m *Machine) []*Machine {
	var out []*Machine
	if j.Spec.Needs.cpuOnly() || j.Spec.cpuFallback() {
		if m.Devices == nil && m.GPU == "cpu" {
			out = append(out, m)
		} else {
			out = append(out, cpuMachineView(m))
		}
	}
	if j.Spec.Needs.cpuOnly() {
		return out
	}
	if m.Devices == nil {
		if m.GPU != "" && m.GPU != "cpu" {
			out = append(out, m)
		}
		return out
	}
	for _, d := range m.Devices {
		out = append(out, allocationMachine(m, []string{d.ID}))
	}
	return out
}

// placementBar is why the queue rules a machine out for a waiting job, from
// facts the planner doesn't model: the worker's capabilities, its storage and
// disk, an extension's qualified variants, a previous attempt's unreleased
// process there, and the job's own host requirements.
func (q *Queue) placementBar(j *Job, m *Machine) (placement.Reason, bool) {
	bar := func(kind placement.Wait, code, detail string) (placement.Reason, bool) {
		return placement.Reason{Kind: kind, Code: code, Machine: m.ID, Detail: detail}, true
	}
	if m.Gone || m.Replacement != nil {
		return placement.Reason{}, false
	}
	if !q.jobAllowsMachine(j, m.ID) || !q.entryCoverageFits(j, m) {
		return bar(placement.CannotRun, "host_requirement", "its host requirement rules this machine out")
	}
	for _, c := range j.Copies {
		if c.ProcessID != "" && !c.ReleaseConfirmed && q.executionHost(c.Machine) == hostID(m) && c.Attempt != j.Attempt {
			return bar(placement.StartingSoon, "attempt_release", "waiting for the previous attempt here to release")
		}
	}
	// A staging refusal has no known time when storage will fit. The
	// cooldown controls retries, so this route cannot reserve capacity.
	if until := storageRetryUntil(j, m); until.After(q.clock.Now()) {
		return placement.Reason{Kind: placement.WaitingForRoom, Code: hostAvoidanceHold, Machine: m.ID, Until: until,
			Detail: "worker storage refused input staging; waiting to retry"}, true
	}
	if j.CommandDiscovery != nil && !q.inventoryFresh(m) {
		return bar(placement.StartingSoon, "host_unavailable", "waiting for a fresh worker inventory")
	}
	return placement.Reason{}, false
}

func (q *Queue) placementTarget(j *Job, m *Machine) *Job {
	switch {
	case j.Spec.childFanOut():
		candidates := q.fanOutShapes(j, m, true)
		if len(candidates) == 0 {
			candidates = q.fanOutShapes(j, m, false)
		}
		if len(candidates) == 0 {
			return nil
		}
		return candidates[0]
	case j.Spec.extensionJob():
		candidates := extensionJobs(j, m, true)
		if len(candidates) == 0 {
			candidates = extensionJobs(j, m, false)
		}
		if len(candidates) == 0 {
			return nil
		}
		return candidates[0]
	case m.GPU == "cpu" && !j.Spec.Needs.cpuOnly():
		return cpuFallbackCandidate(j, m)
	}
	return j
}

// viewBar checks the lowered job on one view of a machine. A failed recipe's
// report key goes to health accounting separately from the reason.
func (q *Queue) viewBar(c *Job, m *Machine) (placement.Reason, string) {
	hold := func(h *Hold) (placement.Reason, string) {
		r := holdWait(h)
		r.Machine = m.ID
		return r, ""
	}
	if deviceFaultHostExcluded(c, m) {
		return hold(newHold("no_eligible_host", "this job previously faulted an accelerator on "+hostID(m)))
	}
	if h := workerCapabilityHold(c.Spec, m); h != nil {
		return hold(h)
	}
	if h, _ := q.sharedHostAdmissionHold(c, m); h != nil {
		return hold(h)
	}
	if h := nativeIsolationHostHold(c, m); h != nil {
		return hold(h)
	}
	if h := q.variantParityHold(c, m); h != nil {
		return hold(h)
	}
	if why := q.storageRootReason(c, m); why != "" {
		return hold(newHold("storage_root", why))
	}
	if why := q.diskHeadroomReason(c, m); why != "" {
		return placement.Reason{Kind: placement.NeedsOwner, Code: "disk_headroom", Machine: m.ID, Detail: why}, ""
	}
	if h := q.checkpointTargetAdmission(c, m); h != nil {
		return hold(h)
	}
	if h := q.productionAdmissionHold(c, m); h != nil {
		return hold(h)
	}
	// The worker refused a launch here for want of live room: the route
	// waits for a reading taken after that release (launchCapacityBlocked),
	// and its own RAM gate must hold the earlier attempt's charge.
	if q.launchCapacityBlocked(c, m) || q.workerRAMGate(c, m) != nil {
		return placement.Reason{Kind: placement.WaitingForRoom, Code: "launch_refused", Machine: m.ID, Detail: "the worker refused a launch here for want of free memory; waiting for a new reading"}, ""
	}
	if !q.checkpointReady(c, m) {
		return placement.Reason{Kind: placement.NeedsOwner, Code: "checkpoint_root", Machine: m.ID, Detail: "waiting for NAS checkpoint storage"}, ""
	}
	if !nativeNetworkFits(c, m) {
		return placement.Reason{Kind: placement.CannotRun, Code: "isolation", Machine: m.ID, Detail: "can't isolate it as required"}, ""
	}
	if !sharedInputsFit(c.Spec, m) || !toolsFit(c, m) || !workerDataFits(c.Spec, m) {
		return placement.Reason{Kind: placement.NeedsOwner, Code: "worker_capability", Machine: m.ID, Detail: "the worker lacks a tool or capability it needs"}, ""
	}
	if c.Spec.Needs.cpuOnly() && cpuIsolationDiagnostic(m.CPUIsolation) == cpuIsolationUnavailable {
		return placement.Reason{Kind: placement.NeedsOwner, Code: cpuIsolationUnavailable, Machine: m.ID, Detail: cpuTargetReason(m)}, ""
	}
	if why := sharedInputCacheReason(c.Spec, m, false); why != "" {
		return placement.Reason{Kind: placement.NeedsOwner, Code: "shared_input_cache", Machine: m.ID, Detail: why}, ""
	}
	if r := q.blockedEnvironmentReport(c, m); r != nil {
		return failedPreparation(r, m.ID), r.Key
	}
	// Readiness (a built environment, a qualified extension) is the
	// planner's preparation; only what can never change bars the machine.
	if !capabilityFits(c, m) || !memorySizingTargetShapeFits(c, m) || !npmNodeLayersAllow(c, m) ||
		c.CommandDiscovery != nil && !commandDiscoveryAllows(c, m) {
		return placement.Reason{Kind: placement.CannotRun, Code: "target", Machine: m.ID, Detail: "it can't run on this machine's platform"}, ""
	}
	if host := hostID(m); q.maintenanceBlocked(host) {
		return placement.Reason{Kind: placement.NeedsOwner, Code: hostMaintenanceJobHold, Machine: m.ID, Detail: q.maintenanceHold(host).Reason}, ""
	}
	return placement.Reason{}, ""
}

func failedPreparation(r *EnvironmentReport, machine string) placement.Reason {
	if environmentFailureKind(*r) == "transient" {
		reason := placement.Reason{Kind: placement.Preparing, Code: "waiting_for_builder", Machine: machine, Detail: "waiting to retry environment preparation"}
		if r.RetryAt != nil {
			reason.Until = *r.RetryAt
		}
		return reason
	}
	return placement.Reason{Kind: placement.NeedsYou, Code: "deterministically_failed", Machine: machine, Detail: "environment preparation failed"}
}

// applyStops carries out the plan's stops on any machine, each only while its
// fence holds: the revision the plan was made at, and the victim's live
// attempt under its own session.
func (q *Queue) applyStops(plan placement.Plan) {
	now := q.clock.Now()
	for _, s := range plan.Stops {
		if s.Preparation != "" {
			l, ok := q.s.PreparationPlans[s.Preparation]
			d := q.s.Jobs[s.For]
			if ok && d != nil && l.Started && l.StopAt == nil && l.Kind == "environment" && l.Demand == s.Job &&
				l.Machine == s.Machine && s.Fence.Holds(q.placementRev, l.Session, 0) {
				if j := q.touchJob(l.Demand); j != nil {
					j.PreemptionCount++
					q.recordProductionBackoff(j, allocationMachine(q.s.Machines[l.Machine], []string{l.Device}), d)
				}
				q.stopPreparation(&l, q.preemption(d, "preparation/"+l.Attempt))
			}
			continue
		}
		j := q.s.Jobs[s.Job]
		if j == nil || j.State != "running" || !s.Fence.Holds(q.placementRev, j.Session, j.Attempt) || j.Machine != s.Machine {
			continue
		}
		m := q.s.Machines[j.Machine]
		if m == nil {
			continue
		}
		switch s.Cause {
		case "memory":
			q.applyMemoryStop(j, m, s, now)
		case "priority":
			d := q.s.Jobs[s.For]
			if d == nil {
				continue
			}
			if q.moveAttempt(j, moveOrder{cause: priorityPreemptionCause, why: "making room for " + d.Spec.Priority + " job",
				stop: q.preemption(d, j.ID), demand: &d.Spec, asker: d.Spec.Priority}) {
				q.recordProductionBackoff(j, allocationMachine(m, j.AllocatedDevices), d)
			}
		case "rank":
			d := q.s.Jobs[s.For]
			if d == nil {
				continue
			}
			if q.moveAttempt(j, moveOrder{cause: priorityPreemptionCause, why: "making room for a higher-ranked project's job " + d.ID,
				stop: q.preemption(d, j.ID), demand: &d.Spec, asker: d.Spec.Priority, rank: true}) {
				j.ReclaimProtectedSeconds = s.Guard.Seconds()
			}
		case "move":
			d := q.s.Jobs[s.For]
			if d == nil {
				continue
			}
			stop := q.preemption(d, j.ID)
			stop.Cause = scarceHostYieldCause
			y := &ScarceHostYield{Cause: scarceHostYieldCause, Demand: d.ID, Victim: j.ID, Attempt: j.Attempt, Machine: j.Machine,
				Session: j.Session, Destination: s.Destination, Authorized: true, FinalReceived: true}
			if dest := q.s.Machines[s.Destination]; dest != nil {
				y.DestinationTarget = machineTarget(dest)
			}
			if q.moveAttempt(j, moveOrder{cause: scarceHostYieldCause, why: "scarce_host_yield: save and move for " + d.ID + "; alternative " + s.Destination,
				stop: stop, demand: &d.Spec, asker: d.Spec.Priority}) {
				j.ScarceHostYield = y
			}
		}
	}
}

// applyMemoryStop stops an attempt for a short pool and records the sample
// that justified it; the planner takes one stop per sample.
func (q *Queue) applyMemoryStop(j *Job, m *Machine, s placement.Stop, now time.Time) {
	host := hostID(m)
	stop := PriorityPreemption{Demand: "host/" + host, MemorySample: &memoryStopSample{ExpectedGB: s.Expected, PeakGB: s.Peak}}
	at := now
	if m.MemoryShadow != nil && !m.MemoryShadow.sampledAt.IsZero() {
		at = m.MemoryShadow.sampledAt
	}
	if card, ok := strings.CutPrefix(s.Pool, "card/"); ok {
		stop.Demand = "device/" + card
		p := memoryPoolReading(m, s.Pool)
		budget, used := 0.0, 0.0
		if p != nil {
			budget, used = p.CapacityGB, p.FootprintGB
		}
		stop.DevicePool = &DevicePoolStop{ObservedAt: at, BudgetGB: budget, UsedGB: used, FreeGB: s.Free + s.Keep,
			MemoryMeasured: true, Trigger: s.Trigger, OverageGB: s.Overshoot}
	} else {
		grace := q.preemptionGrace().Seconds()
		r := &MemoryPoolStop{ObservedAt: at, AvailableGB: s.Free + s.Keep, ReserveGB: s.Keep, GraceSeconds: grace, Trigger: s.Trigger}
		if m.MemoryShadow != nil {
			r.SampleSeconds = max(0, m.MemoryShadow.ReactionSeconds-grace)
		}
		if s.ForecastUsed {
			r.GraceLossGB = max(0, s.Free-s.Forecast)
		}
		if s.Trigger == "host_pressure" {
			r.HostPressure = 2 // The report carries only the warning bit.
		}
		if p := memoryPoolReading(m, "ram"); p != nil {
			stop.MemorySample.OwnersGB = p.OwnersGB
			stop.MemorySample.OwnersPeakGB = p.OwnersGB
			if !q.unpairedCUDAOwners(m, p) {
				stop.MemorySample.OwnersPeakGB = max(p.OwnersGB, p.OwnersForecastGB)
			}
		}
		stop.MemoryPool = r
	}
	stop.Cause, stop.Victim, stop.Policy = memoryPressureCause, j.ID, q.priorityMatch(j.Spec)
	if q.moveAttempt(j, moveOrder{cause: memoryPressureCause, why: memoryPressureCause, stop: &stop, asker: "memory pool"}) {
		if q.poolLastStop == nil {
			q.poolLastStop = map[string]time.Time{}
		}
		q.poolLastStop[host] = now
	}
}

// applyOffers carries out the plan's starts and preparations for the worker
// checking in, each only while its fence holds: the plan's revision and the
// worker session the plan saw. It reports whether it offered anything.
func (q *Queue) applyOffers(plan placement.Plan, m *Machine, reply *Reply) {
	for _, p := range plan.Prepares {
		if p.Machine != m.ID || !p.Fence.Holds(q.placementRev, m.Session, 0) || len(reply.EnvironmentPlan) > 0 {
			continue
		}
		j := q.s.Jobs[p.Job]
		if j == nil || j.State != "queued" || jobPaused(j) {
			continue
		}
		var devices []string
		if p.Target != "" {
			devices = []string{p.Target}
		}
		target := startView(m, devices, p.Backend == "cpu")
		if candidate := q.placementTarget(j, target); candidate != nil {
			if offer := q.plannedPreparation(candidate, target, p.Device); offer.recipe.Key == p.Environment {
				reply.EnvironmentPlan = q.issueEnvironmentOffer(offer)
			}
		}
	}
	for _, s := range plan.Starts {
		if s.Machine != m.ID || !s.Fence.Holds(q.placementRev, m.Session, 0) {
			continue
		}
		j := q.s.Jobs[s.Job]
		if j == nil || j.State != "queued" || jobPaused(j) {
			continue
		}
		target := startView(m, s.Devices, len(s.Devices) == 0)
		candidate := q.startCandidate(j, target)
		if candidate == nil {
			continue
		}
		q.setStartMemory(candidate, target, s)
		out := q.assign(candidate, target)
		reply.Attempts = append(reply.Attempts, attemptOffer(&out))
	}
}

func (q *Queue) plannedPreparation(j *Job, target *Machine, setup string) environmentOffer {
	if target.SharedHost != nil {
		return environmentOffer{target: target, demand: j, recipe: sharedHostEnvironmentRecipe(j, target), exclusiveCPU: true}
	}
	offer := q.jobEnvironmentRoute(j, target)
	if j.Spec.extensionJob() {
		if recipe := q.pendingExtensionPreparation(j, target); recipe.Key != "" {
			offer = environmentOffer{target: target, demand: j, recipe: recipe}
		}
	}
	offer.setupDevice = setup
	return offer
}

// revokePreparations invalidates cached, unstarted lower-tier offers once
// the current plan gives their turn to production on the same machine.
func (q *Queue) revokePreparations(plan placement.Plan) {
	for _, id := range q.revocations(plan) {
		delete(q.s.PreparationPlans, id)
	}
}

func (q *Queue) revocations(plan placement.Plan) (out []string) {
	winners := map[string][]*Job{}
	for _, start := range plan.Starts {
		if j := q.s.Jobs[start.Job]; j != nil && jobClass(j.Spec) == "production" {
			winners[start.Machine] = append(winners[start.Machine], j)
		}
	}
	for _, prepare := range plan.Prepares {
		if j := q.s.Jobs[prepare.Job]; j != nil && jobClass(j.Spec) == "production" {
			winners[prepare.Machine] = append(winners[prepare.Machine], j)
		}
	}
	for id, offer := range q.s.PreparationPlans {
		if offer.Started || offer.Kind != "environment" || offer.Spec == nil {
			continue
		}
		if slices.ContainsFunc(winners[offer.Machine], func(winner *Job) bool {
			return q.comparePriority(winner.Spec, *offer.Spec) < 0
		}) && !slices.ContainsFunc(plan.Prepares, func(p placement.Prepare) bool {
			return p.Machine == offer.Machine && p.Job == offer.Demand && p.Environment == offer.Key
		}) {
			out = append(out, id)
		}
	}
	return out
}

// startView is the target view a start or preparation runs on: the CPU view,
// one card, or a group of cards.
func startView(m *Machine, devices []string, cpu bool) *Machine {
	if cpu {
		if m.GPU == "cpu" {
			return m
		}
		return cpuMachineView(m)
	}
	if m.Devices == nil {
		return m
	}
	return allocationMachine(m, devices)
}

// startCandidate is the job as it runs on the target: an extension's
// qualified variant, the next piece of a fan-out, or GPU work lowered to its
// opted-in CPU fallback.
func (q *Queue) startCandidate(j *Job, target *Machine) *Job {
	if j.Spec.childFanOut() {
		for _, candidate := range q.fanOutShapes(j, target, true) {
			if q.placementAllowed(candidate, target) && q.checkpointReady(candidate, target) {
				return fanOutBatch(j, candidate)
			}
		}
		return nil
	}
	candidate := j
	switch {
	case j.Spec.extensionJob():
		variants := extensionJobs(j, target, true)
		if len(variants) == 0 {
			return nil
		}
		candidate = variants[0]
	case target.GPU == "cpu" && !j.Spec.Needs.cpuOnly():
		if candidate = cpuFallbackCandidate(j, target); candidate == nil {
			return nil
		}
	default:
		copy := *j
		candidate = &copy
	}
	return candidate
}

// setStartMemory sets the start's memory contract the worker launches with: the
// planner's charges, and for a first run the worker's startup room only.
func (q *Queue) setStartMemory(j *Job, target *Machine, s placement.Start) {
	key, _ := pooledEvidenceReference(j, target)
	// The queue learns a run's peak as a clean run when the worker samples
	// its attempts; otherwise it keeps the earlier peak record.
	learned := s.Measured || target.MemoryShadow != nil && target.MemoryShadow.stopForecast && learnsExpectedRAM(key)
	pools := &MemoryPools{Platform: key.Platform, KeepGB: q.pooledKeep(target), MinimumGB: s.MinimumRAM, MeasuredRAM: s.Measured,
		RAM: memoryPoolEstimate{TypicalGB: s.RAM, ChargeGB: s.RAM, PriorPeakGB: s.PriorPeak, Alone: s.Solitary, Learned: learned, Evidence: memoryEstimateEvidence{Level: s.RAMEvidence}}}
	if j.Spec.MemoryLimitGB != nil {
		pools.LimitGB = *j.Spec.MemoryLimitGB
	}
	if j.HostMemoryOverrideGB > 0 {
		pools.LimitGB = j.HostMemoryOverrideGB
	}
	if len(s.Devices) > 0 && !target.UnifiedMemory && target.GPU != "cpu" {
		card := memoryPoolEstimate{TypicalGB: s.Card, ChargeGB: s.Card, Learned: learned, Evidence: memoryEstimateEvidence{Level: "exact"}}
		if s.RAMEvidence == "unknown" {
			card.Evidence.Level = "unknown"
		}
		pools.Card = &card
	}
	n := &j.Spec.Needs
	if j.MemoryFallback == nil {
		j.MemoryFallback = &SizeHint{HostMemoryGB: n.HostMemoryGB, MemoryGB: n.MemoryGB}
	}
	n.HostMemoryGB, n.MemoryGB = max(s.RAM, minimumHostMemoryGB), float64(len(s.Devices))*s.Card
	j.Memory = pools
	j.MemoryEnvelope = &JobMemoryEnvelope{Machine: target.ID, Device: target.Device, Basis: pooledMemoryCapability,
		Source: "memory pool estimate", HostGB: s.RAM, DeviceGB: n.MemoryGB, LimitHostGB: pools.LimitGB}
	j.CPUDemand = q.cpuDemandFor(j, target)
	if j.CPUDemand != nil {
		j.CPUDemand.ChargeCores = s.Cores
	}
}

// redeliverPreparation re-sends the worker's one issued build until it
// reports the environment prepared or releases it.
func (q *Queue) redeliverPreparation(m *Machine) []EnvironmentRecipe {
	ids := slices.Sorted(maps.Keys(q.s.PreparationPlans))
	for _, id := range ids {
		l := q.s.PreparationPlans[id]
		if l.Kind != "environment" || l.Machine != m.ID || l.Session != m.Session || !l.Started || l.StopAt != nil {
			continue
		}
		j := q.s.Jobs[l.Demand]
		if j == nil {
			continue
		}
		for _, target := range q.barViews(j, m) {
			if targetDevice(target) == l.Device && (l.Backend == "" || target.GPU == l.Backend) {
				if offer := q.startedEnvironmentRoute(target, l); offer.recipe.Key != "" {
					return q.issueEnvironmentOffer(offer)
				}
			}
		}
	}
	return nil
}
