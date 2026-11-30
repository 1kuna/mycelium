package myce

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/planner"
)

type plannerShadowResult struct {
	Destination string       `json:"destination,omitempty"`
	Reason      planner.Wait `json:"reason,omitempty"`
}

// Used by the queue fixture below and by the release replay overlay. The queue
// is private to the test, with no check-in or maintenance running concurrently.
func plannerShadow(q *Queue, reports []Checkin) map[string]plannerShadowResult {
	q.mu.Lock()
	snapshot := plannerSnapshot(q, reports)
	q.mu.Unlock()
	plan := planner.Place(snapshot, q.clock)
	out := make(map[string]plannerShadowResult, len(plan.Starts)+len(plan.Waiting))
	for _, start := range plan.Starts {
		out[start.Job] = plannerShadowResult{Destination: shadowDestination(start.Machine, start.Devices)}
	}
	for id, reason := range plan.Waiting {
		out[id] = plannerShadowResult{Reason: reason.Kind}
	}
	return out
}

func shadowDestination(machine string, devices []string) string {
	if len(devices) == 0 {
		return machine
	}
	devices = slices.Clone(devices)
	slices.Sort(devices)
	return machine + "/" + strings.Join(devices, ",")
}

func plannerSnapshot(q *Queue, reports []Checkin) planner.Snapshot {
	var s planner.Snapshot
	machines := make(map[string]*Machine, len(reports))
	hosts := make(map[string]bool)
	for i := range reports {
		m := &reports[i].Machine
		machines[m.ID] = m
		host := hostID(m)
		duplicate := hosts[host]
		hosts[host] = true
		pm := shadowMachine(q, m)
		// A legacy split worker cannot spend the same live host reading twice.
		pm.OffLimits = pm.OffLimits || duplicate
		s.Machines = append(s.Machines, pm)
	}
	shadowScarcity(s.Machines)
	live := q.liveJobs()
	for _, j := range live {
		if j.State != "queued" && j.State != "paused" && len(j.Copies) == 0 {
			continue
		}
		pj := shadowJob(q, j, reports)
		if j.State == "queued" || j.State == "paused" {
			s.Jobs = append(s.Jobs, pj)
		}
		for _, copy := range j.Copies {
			m := machines[copy.Machine]
			if m == nil || copy.Session != m.Session || copy.ReleaseConfirmed || copy.ReleasedAt != nil {
				continue
			}
			s.Running = append(s.Running, plannerShadowAttempt(j, pj, copy, m))
		}
	}
	for _, r := range q.s.HostReleases {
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
		OwnerUnavailable: p.Mode == "drained" || machineAvailability(m) != nil && !machineAvailability(m).Available,
		Preparing:        m.Recovering, OwnerPresent: ownerGated(m),
		Cores: max(0, m.FreeCPUCores), Isolation: m.Capabilities,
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
		pm.Devices = append(pm.Devices, shadowDevice(q, m, false))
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
	match := q.priorityMatch(j.Spec)
	tier := planner.Tier(len(q.effectivePriorityPolicy().Tiers) - 1 - match.Index)
	pj := planner.Job{ID: j.ID, Project: j.Spec.Project, Tier: tier, QueuedAt: j.Queued,
		Continuation: j.Dependency != nil, AvoidUntil: make(map[string]time.Time), Estimates: make(map[string]planner.Estimate),
		Fairness: int(decayed(q.s.FairUsage[q.fairKey(j.Spec)], q.clock.Now()) / q.weight(j.Spec.Project))}
	if j.State == "paused" || j.Pause != nil && (j.Pause.Until == nil || q.clock.Now().Before(*j.Pause.Until)) {
		pj.Wait = planner.PausedByYou
	} else if !dependencyReady(j) || j.simGatherWait {
		pj.Wait = planner.WaitingUpstream
	} else if j.OutputAdmissionPending {
		pj.Wait = planner.NeedsYou
	} else if q.sharedFileHold(j) || needsNASCheckpoint(j) && !q.checkpointsAvailable() {
		pj.Wait = planner.NeedsOwner
	}
	for i := range reports {
		m := &reports[i].Machine
		for _, a := range j.HostAvoidance[hostID(m)] {
			if a.Repeated && !slices.Contains(pj.RepeatedStops, m.ID) {
				pj.RepeatedStops = append(pj.RepeatedStops, m.ID)
			}
			if a.Until.After(pj.AvoidUntil[m.ID]) {
				pj.AvoidUntil[m.ID] = a.Until
			}
		}
		if j.Spec.matchesHostPin(m.ID) && len(j.Spec.AllowedMachines)+len(j.Spec.ExcludedMachines) > 0 {
			pj.PreferredMachines = append(pj.PreferredMachines, m.ID)
		}
		if j.Spec.hardHostPin() && !j.Spec.matchesHostPin(m.ID) {
			continue
		}
		for _, target := range shadowTargets(m) {
			candidate := j
			if target.GPU == "cpu" && !j.Spec.Needs.cpuOnly() && !j.Spec.extensionJob() {
				if !j.Spec.cpuFallback() {
					continue
				}
				candidate = cpuFallbackCandidate(j, target)
			}
			if candidate == nil || !jobTargetMatches(candidate, target) || !deviceAllowed(candidate, target) ||
				!jobBackendAllows(candidate, target.GPU) || !nativeNetworkFits(candidate, target) || !q.checkpointReady(candidate, target) {
				continue
			}
			if candidate.Spec.extensionJob() && qualifiedExtension(candidate, target) == nil {
				continue
			}
			pj.Variants = append(pj.Variants, shadowVariant(q, candidate, target))
			e := pj.Estimates[m.ID]
			e.Cached = e.Cached || slices.Contains(m.Environments, environmentKey(candidate, target))
			if estimate, ok := q.estimateCompletion(candidate, target); ok && estimate.seconds < float64(math.MaxInt64)/float64(time.Second) {
				runtime := time.Duration(estimate.seconds * float64(time.Second))
				if e.Runtime == 0 || runtime < e.Runtime {
					e.Runtime = runtime
				}
			}
			pj.Estimates[m.ID] = e
		}
	}
	return pj
}

func shadowTargets(m *Machine) []*Machine {
	if m.Devices == nil {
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
	ram, device := admissionMemoryHints(j)
	key, ref := pooledEvidenceReference(j, m)
	if m.UnifiedMemory {
		ram += device
	}
	v.RAM = shadowSize(q.currentMemoryEvidence(), key, ram)
	v.RAM.Minimum = shadowBytes(j.Spec.Needs.MinHostMemoryGB)
	if m.UnifiedMemory {
		v.RAM.Minimum += shadowBytes(j.Spec.Needs.MinDeviceMemoryGB)
	}
	if v.Devices > 0 && !m.UnifiedMemory {
		key.Pool = "card"
		e := q.currentMemoryEvidence()
		v.DeviceRAM = shadowSize(e, key, 0)
		v.DeviceRAM.Minimum = shadowBytes(j.Spec.Needs.MinDeviceMemoryGB / float64(v.Devices))
		if needsXPUCardInputEvidence(j, key) {
			estimate := e.expectedXPUCard(j, key, ref, m.TotalMemoryGB, m.TotalMemoryGB, true)
			if estimate.Evidence.Level != "unknown" {
				v.DeviceRAM.Peak = shadowBytes(estimate.TypicalGB)
			}
		}
	}
	work := q.diskWork(j, m)
	for _, disk := range m.DiskVolumes {
		if demand, relevant := diskVolumeDemand(j, disk, work, m); relevant {
			v.DiskBytes[disk.ID] = int64(min(demand.total(), math.MaxInt64))
		}
	}
	return v
}

func shadowSize(e *memoryEvidence, key memoryEvidenceKey, hint float64) planner.Size {
	key = key.v2()
	exact, family, first := e.exact[key], e.family[key.familyKey()], e.first[key.platformKey()]
	s := planner.Size{Hint: shadowBytes(hint)}
	if len(exact.Peaks) > 0 {
		s.Peak = shadowBytes(slices.Max(exact.Peaks))
	}
	if len(family.Peaks) > 0 {
		s.FamilyPeak = shadowBytes(slices.Max(family.Peaks))
	}
	if len(first) > 0 {
		s.Prior = shadowBytes(memoryMedian(first))
	}
	if exact.Raise != nil {
		s.RetryFloor = shadowBytes(max(exact.Raise.PeakGB, exact.Raise.ExpectedGB))
		s.Raised = 2 * s.RetryFloor
	}
	return s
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

func TestPlannerShadowQueueOffers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		free     float64
		cooldown bool
		old, new bool
		wait     planner.Wait
	}{
		{name: "same offer", free: 28, old: true, new: true},
		{name: "both wait for memory", wait: planner.WaitingForMemory},
		{name: "only compatible host can spend a free slot during cooldown", free: 28, cooldown: true, new: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock, m, spec := cpuDemandFixture(t)
			spec.Needs.HostMemoryGB = 1
			m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, tc.free
			m.DiskReceivedAt = clock.Now()
			m.DiskVolumes = []DiskVolume{{ID: "work", Roots: []string{"data"}, TotalBytes: 128 << 30,
				FreeBytes: 80 << 30, SampledAt: clock.Now()}}
			row := submit(t, q, spec)
			q.mu.Lock()
			if tc.cooldown {
				q.avoidHost(q.s.Jobs[row.ID], &m, "fixture", time.Minute)
			}
			q.mu.Unlock()
			result := plannerShadow(q, []Checkin{{Machine: m}})[row.ID]
			old := assignedJob(machineCheck(t, q, m))
			if (old != nil) != tc.old || (result.Destination != "") != tc.new || result.Reason != tc.wait {
				t.Fatalf("legacy start=%t, planner=%+v; want starts %t/%t and wait %q",
					old != nil, result, tc.old, tc.new, tc.wait)
			}
		})
	}
}

func TestPlannerShadowUsesCapturedUnifiedMemory(t *testing.T) {
	q, clock := fixture(t)
	m := Machine{ID: "worker", GPU: "cuda", UnifiedMemory: true, LastSeen: clock.Now(),
		HostMemoryMeasured: true, HostAvailableMemoryGB: 24,
		CapabilityProfile: &CapabilityProfile{SystemMemoryBytes: 64 << 30},
		MemoryObservation: &HostMemoryObservation{TotalGB: 64, UsedGB: 32, ReserveGB: 8}}
	if q.workerLiveReading(&m, &m).known {
		t.Fatal("the queue has not recorded this session's cadence")
	}
	if ram := shadowMachine(q, &m).RAM; !ram.Measured || ram.Free != 32<<30 {
		t.Fatalf("captured status had a qualified RAM observation: %+v", ram)
	}
	m.Suspect = true
	if shadowMachine(q, &m).RAM.Measured {
		t.Fatal("a suspect worker's RAM must remain unavailable")
	}
}

func TestPlannerShadowPreservesCheckpointAndBackendRequirements(t *testing.T) {
	q, _, m, spec := gpuHostFixture(t)
	reports := []Checkin{{Machine: m}}
	j := &Job{ID: "work", Spec: spec, State: "queued"}
	for _, v := range shadowJob(q, j, reports).Variants {
		if v.Backend == "cpu" {
			t.Fatal("accelerator work without CPU fallback consent gained a CPU route")
		}
	}
	j.Spec.Resumable = true
	q.nasAvailable = false
	if pj := shadowJob(q, j, reports); pj.Wait != planner.NeedsOwner {
		t.Fatalf("unavailable checkpoint root must hold resumable work: %q", pj.Wait)
	}
}
