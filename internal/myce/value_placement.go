package myce

import (
	"cmp"
	"fmt"
	"slices"
	"time"
)

// Values belong to physical hosts, not worker rows, devices or free capacity.
// This read-only inventory projection does no I/O and uses the queue Clock.
type hostValue struct {
	lastResort   bool
	ram          float64
	accelerators map[string]float64
	bands        map[capabilityBand]bool
	known        bool
	vector       []int
}
type capabilityBand struct {
	backend  string
	capacity float64
}

func (q *Queue) hostValues() map[string]*hostValue {
	hosts := map[string]*hostValue{}
	for _, m := range q.s.Machines {
		// Temporary availability affects admission, not the measured supply.
		// Replacement records no longer represent a participating host.
		if m.Replacement != nil {
			continue
		}
		id := hostID(m)
		h := hosts[id]
		if h == nil {
			h = &hostValue{lastResort: q.s.HostMaintenance[id].LastResort, known: true, accelerators: map[string]float64{}, bands: map[capabilityBand]bool{}}
			hosts[id] = h
		}
		p := m.CapabilityProfile
		if p == nil || p.SystemMemoryBytes == 0 || (p.MemoryLayout != "unified" && p.MemoryLayout != "separate") {
			h.known = false
			continue
		}
		ram := float64(p.SystemMemoryBytes) / (1 << 30)
		for _, allowance := range []float64{m.HostMemoryBudgetGB, m.EffectiveHostMemoryBudgetGB} {
			if allowance > 0 {
				ram = min(ram, allowance)
			}
		}
		if h.ram == 0 {
			h.ram = ram
		} else {
			h.ram = min(h.ram, ram)
		}
		if m.Devices != nil {
			for _, d := range m.Devices {
				if d.Platform == "cpu" {
					continue
				}
				// Reuse the inventory view: uncapped unified BudgetGB is live
				// free RAM, not a stable allowance or a capability tier.
				target := d.machine(*m)
				capacity := target.TotalMemoryGB
				if !d.UnifiedMemory {
					capacity = min(capacity, max(0, d.TotalMemoryGB-d.ReserveMemoryGB))
				}
				if d.UnifiedMemory || p.MemoryLayout == "unified" {
					capacity = min(capacity, ram)
				}
				if capacity <= 0 {
					h.known = false
					continue
				}
				h.accelerators[d.Platform] = max(h.accelerators[d.Platform], capacity)
				h.bands[capabilityBand{d.Platform, capacity}] = true
			}
		} else if m.GPU != "cpu" {
			capacity, _, ok := capabilityCapacity(m)
			if m.TotalMemoryGB > 0 {
				capacity = min(capacity, max(0, m.TotalMemoryGB-m.ReservedMemoryGB))
			}
			if p.MemoryLayout == "unified" {
				capacity = min(capacity, ram)
			}
			if !ok || capacity <= 0 {
				h.known = false
				continue
			}
			h.accelerators[m.GPU] = max(h.accelerators[m.GPU], capacity)
			h.bands[capabilityBand{m.GPU, capacity}] = true
		}
	}
	bands := map[capabilityBand]bool{}
	minimum := 0.0
	for _, h := range hosts {
		if !h.known {
			continue
		}
		if minimum == 0 || h.ram < minimum {
			minimum = h.ram
		}
		for band := range h.bands {
			bands[band] = true
		}
	}
	for _, h := range hosts {
		if h.known && h.ram > minimum {
			bands[capabilityBand{"", h.ram}] = true
		}
	}
	supplies := func(h *hostValue, b capabilityBand) bool {
		if !h.known {
			return false
		}
		if b.backend == "" {
			return h.ram >= b.capacity
		}
		return h.accelerators[b.backend] >= b.capacity
	}
	for _, h := range hosts {
		h.vector = make([]int, len(hosts))
	}
	for band := range bands {
		count := 0
		for _, h := range hosts {
			if supplies(h, band) {
				count++
			}
		}
		for _, h := range hosts {
			if supplies(h, band) {
				h.vector[count-1]++
			}
		}
	}
	return hosts
}

// Ordinary hosts precede last-resort hosts. Within each group, equal known
// values leave measured completion/affinity to the existing planner.
// Unknown inventory is never treated as an empty (cheap) vector.
func compareHostValue(values map[string]*hostValue, a, b *Machine) (int, bool) {
	av, bv := values[hostID(a)], values[hostID(b)]
	al, bl := av != nil && av.lastResort, bv != nil && bv.lastResort
	if al != bl {
		if al {
			return 1, true
		}
		return -1, true
	}
	ak, bk := av != nil && av.known, bv != nil && bv.known
	if ak != bk {
		if ak {
			return -1, true
		}
		return 1, true
	}
	if !ak {
		return 0, false
	}
	if c := slices.Compare(av.vector, bv.vector); c != 0 {
		return c, true
	}
	return cmp.Compare(av.ram, bv.ram), true
}

// placementScan is discarded after any placement/inventory/policy mutation.
// Candidate sets, liveness, scarcity and the global next-pull plan belong to
// this one read-only pass; no job asks what a peer would pick.
type placementScan struct {
	observationOwner *Queue // A derived capacity view must build its own scan.
	values           map[string]*hostValue
	machines         []*Machine
	sets             map[string]*candidateSet
	live             map[string]bool
	assignments      map[string]*Job
	planBuilds       int
	rankingBuilds    int
	livenessBuilds   int
	candidateBuilds  int

	memory             *memoryPlanningCache
	hostBackfill       map[string]*hostBackfillDemand
	unreleasableCPU    map[batchCPUKey]int
	completion         *completionScan
	portabilityTargets []idlePortabilityTarget // Only populated by detached hold and efficiency observations.
	// Placement policy can use retained storage evidence. Reuse each CPU
	// route's answer from candidate building when projecting a release.
	measuredRoutes map[*Machine]map[string]bool
}

func (q *Queue) placementScan(scans ...*placementScan) *placementScan {
	if len(scans) > 0 && scans[0] != nil {
		return scans[0]
	}
	if scan := q.observationScan; scan != nil && scan.observationOwner == q {
		return scan
	}
	return &placementScan{machines: q.plannerMachines(), sets: map[string]*candidateSet{}}
}

// A supplied scan already owns this inventory for its immutable pass. Reason
// readers must not rebuild every component/group view for every queued job.
func (q *Queue) planningMachines(scans ...*placementScan) []*Machine {
	if len(scans) > 0 {
		return scans[0].machines
	}
	return q.plannerMachines()
}

func (q *Queue) placementValues(scan *placementScan) map[string]*hostValue {
	if scan.values == nil {
		scan.values = q.hostValues()
		scan.rankingBuilds++
	}
	return scan.values
}

func (q *Queue) valueCompare(a, b *Machine, scans ...*placementScan) (int, bool) {
	return compareHostValue(q.placementValues(q.placementScan(scans...)), a, b)
}

// One queue walk collects the shortest workload-specific loss threshold for
// each worker. Temporary occupancy affects admission, never the value ranking.
func (q *Queue) placementLiveness(scan *placementScan) map[string]bool {
	if scan.live != nil {
		return scan.live
	}
	scan.livenessBuilds++
	timeouts := map[string]time.Duration{}
	add := func(id, priority string) {
		d := q.lossTimeouts[min(2, legacyRank(priority))]
		if old, known := timeouts[id]; !known || d < old {
			timeouts[id] = d
		}
	}
	for _, j := range q.liveJobs() {
		if j.State == "running" || j.State == "stopping" {
			add(j.Machine, j.Spec.Priority)
		}
	}
	for _, c := range q.calls {
		if c.Machine != "" && c.Error == "" {
			add(c.Machine, c.Priority)
		}
	}
	for _, s := range q.s.ModelSlots {
		if s.State == "loading" || s.InFlight > 0 {
			add(s.Machine, s.Priority)
		}
	}
	scan.live = map[string]bool{}
	now := q.clock.Now()
	for _, m := range scan.machines {
		d, known := timeouts[m.ID]
		if !known {
			d = q.lossTimeouts[2]
		}
		d = max(d, q.workerLossAllowance(m))
		if d == 0 {
			d = time.Duration(1<<63 - 1)
		}
		scan.live[m.ID] = !m.Gone && !m.Leaving && !q.workerSuspect(m, now) && !now.Before(m.LastSeen) && now.Sub(q.lastContact(m, now)) < d
	}
	return scan.live
}

func (q *Queue) assignmentPlan(scan *placementScan) map[string]*Job {
	if scan.assignments != nil {
		return scan.assignments
	}
	scan.planBuilds++
	scan.assignments = map[string]*Job{}
	if len(q.s.WorkObservations) != 0 && len(scan.machines) > 1 {
		scan.measuredRoutes = map[*Machine]map[string]bool{}
	}
	q.placementValues(scan)
	q.placementLiveness(scan)
	sets := make([]*candidateSet, 0, len(scan.machines))
	hasStages := false
	for _, m := range scan.machines {
		set := q.candidates(m, scan)
		sets = append(sets, set)
		hasStages = hasStages || len(set.stages) > 0
	}
	excluded := map[string]bool{}
	for {
		j, selected := q.nextProjection(sets, excluded, scan, true)
		if j == nil {
			break
		}
		turn := selected.m.ID
		if hasStages {
			j, selected = q.readyPipelineStage(j, selected, sets, excluded, scan)
		}
		// Keep production's existing preparation turn, and honor a target
		// whose release this demand already requested. Both have passed this
		// scan's candidate eligibility checks; stale custody alone cannot
		// withhold capacity. Other cold winners leave room for ready work.
		if !q.admissionGate(j, selected.m, environmentReady(j, selected.m) || preparationOwnsTurn(j), predicateEnvironment) {
			excluded[j.ID] = true
			continue
		}
		if faster := q.fasterMeasuredLane(j, selected.m, scan); faster != nil {
			q.recordAdmissionPlacementElsewhere(j, faster)
		} else {
			excluded[j.ID] = true
			scan.assignments[targetKey(selected.m)] = j
			q.recordAdmissionPlacementElsewhere(j, selected.m)
		}
		remaining := sets[:0]
		for _, s := range sets {
			// A check-in offers one next attempt, even on a multi-device worker.
			// A stage on a peer worker uses the original worker's turn as well.
			if s.m.ID != selected.m.ID && s.m.ID != turn {
				remaining = append(remaining, s)
			}
		}
		sets = remaining
	}
	return scan.assignments
}

func preparationOwnsTurn(j *Job) bool {
	return j.Spec.Priority == "production" || j.PreemptionPlacement != nil && len(j.PreemptionPlacement.Releases) > 0
}

// Choose the project using normal fair order. A fitting downstream stage can
// use that project's turn on the same physical host, including a CPU target
// beside a separate GPU target. Comparing projects still uses the root.
func (q *Queue) readyPipelineStage(root *Job, selected *candidateSet, sets []*candidateSet, excluded map[string]bool, scan *placementScan) (*Job, *candidateSet) {
	if !freshPipelineRoot(root) || !environmentReady(root, selected.m) {
		return root, selected
	}
	var best *Job
	var target *candidateSet
	for _, set := range sets {
		if hostID(set.m) != hostID(selected.m) {
			continue
		}
		for _, stage := range set.stages {
			if excluded[stage.ID] || !q.pipelineStagePrecedes(stage, root) || !q.immediateProjectionFits(stage, set.m, scan) || q.immediateCandidate(stage, set.m) == nil {
				continue
			}
			if best == nil || stage.ID != best.ID && set.before(stage, best) || stage.ID == best.ID && q.projectionTargetBetter(stage, best, set.m, target.m, scan, true) {
				best, target = stage, set
			}
		}
	}
	if best != nil {
		return best, target
	}
	return root, selected
}

// Shared with queueProjection: every target offers its next admissible fair
// winner after earlier jobs have been claimed. Value only compares targets
// offering that same job. Dispatch requires live free capacity; existing strict
// completion/affinity
// choices can select preparation instead of an immediate start.
func (q *Queue) nextProjection(sets []*candidateSet, excluded map[string]bool, scan *placementScan, immediate bool) (*Job, *candidateSet) {
	var best *Job
	var selected *candidateSet
	var peers []completionPeer
	for _, set := range sets {
		winner := set.pick(excluded, immediate)
		if winner == nil {
			continue
		}
		// Background copies yield to foreground commands in the existing worker.
		// Builds and stopping preparations still fence admission.
		if immediate && !q.immediateProjectionFits(winner, set.m, scan) {
			continue
		}
		if immediate && len(q.s.WorkObservations) != 0 {
			peers = append(peers, completionPeer{winner, set})
		}
		if best == nil || winner.ID != best.ID && set.before(winner, best) || winner.ID == best.ID && q.projectionTargetBetter(winner, best, set.m, selected.m, scan, immediate) {
			best, selected = winner, set
		}
	}
	if len(peers) > 1 {
		return q.fasterReadyTarget(best, selected, peers)
	}
	return best, selected
}

func (q *Queue) immediateProjectionFits(j *Job, m *Machine, scan *placementScan) bool {
	return q.admissionGate(j, m, !q.launchCapacityBlocked(j, m), predicateLaunchCapacity) &&
		q.admissionGate(j, m, q.workerRAMGate(j, m) == nil, predicateLaunchCapacity) &&
		q.admissionGate(j, m, !q.preemptionReleasesPending(j), predicateReleasePending) &&
		q.admissionGate(j, m, scan.live[m.ID], predicateWorkerNotLive) &&
		q.admissionGate(j, m, q.batchSlotFree(m, j), predicateBatchSlot) &&
		q.admissionGate(j, m, !q.preparationActive(m), predicatePreparationActive) &&
		q.admissionGate(j, m, !q.preparationStopping(m), predicatePreparationStopping) &&
		q.admissionGate(j, m, q.calls[j.ID] == nil, predicateModelCall) &&
		q.admissionGate(j, m, q.fits(j, m, m.FreeMemoryGB), predicateResources)
}

// Immediate capacity wins over an unready host's value or identity. Keep the
// existing strict completion/affinity choice within an equal-value band (for
// example preparing software beside an already resident model).
func (q *Queue) projectionTargetBetter(j, peer *Job, a, b *Machine, scan *placementScan, immediate bool) bool {
	if writer := modelResumeWriter(j); writer != "" && (a.ID == writer) != (b.ID == writer) {
		return a.ID == writer
	}
	ar, br := environmentReady(j, a), environmentReady(peer, b)
	if ah, bh := repeatedHostStop(j, a), repeatedHostStop(peer, b); ah != bh && (!immediate || ar == br) {
		return !ah
	}
	if immediate && ar && br &&
		q.s.HostMaintenance[hostID(a)].LastResort == q.s.HostMaintenance[hostID(b)].LastResort {
		if preference := q.comparePlacementPreferences(j, a, b); preference != 0 {
			return preference < 0
		}
		af, bf := q.resourceHintsFit(j, a), q.resourceHintsFit(peer, b)
		if af != bf {
			return af
		}
	}
	if !immediate || ar && br {
		return q.targetPlacementBetter(j, a, b, scan)
	}
	if ar != br {
		if value, _ := q.valueCompare(a, b, scan); value != 0 {
			return ar
		}
		if j.Spec.extensionJob() {
			if q.capabilityPlacementBetterWithTie(j, a, b, false, scan) {
				return true
			}
			if q.capabilityPlacementBetterWithTie(j, b, a, false, scan) {
				return false
			}
		} else {
			if q.placementBetterWithTie(j, a, b, false, scan) {
				return true
			}
			if q.placementBetterWithTie(j, b, a, false, scan) {
				return false
			}
		}
		return ar
	}
	return q.targetPlacementBetter(j, a, b, scan)
}

func (q *Queue) resourceHintsFit(j *Job, m *Machine) bool {
	return memoryHintsFit(j, m) && q.diskHintsFit(j, m)
}

func valueReason(h *hostValue, m *Machine) string {
	prefix := ""
	if h != nil && h.lastResort {
		prefix = "last-resort fallback: no ordinary host can admit this work now in the current plan; "
	}
	if h == nil || !h.known {
		return prefix + "host value unknown; normal admission"
	}
	return prefix + fmt.Sprintf("preserve scarce machines: host %s scarcity %v (1-host bands first), usable RAM %g GiB; currently admissible targets only", hostID(m), h.vector, h.ram)
}
func (q *Queue) recordValuePlacement(j *Job, m *Machine, values map[string]*hostValue) {
	if j != nil && q.s.Jobs[j.ID] == j {
		q.touchJob(j.ID)
	}
	reason := valueReason(values[hostID(m)], m)
	if j.Timing == nil || j.Timing.Execution.Attempt != j.Attempt {
		j.Timing = &WorkTiming{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: m.ID, Session: m.Session}
	}
	if j.Timing.PlacementReason != "" {
		reason += "; " + j.Timing.PlacementReason
	}
	j.Timing.PlacementReason = reason
}
