package myce

import (
	"maps"
	"slices"

	"mycelium/internal/planner"
)

// A placement is a read-only release projection. Only the cheapest compatible
// placement is applied, after all workers have been considered. Pending releases
// are useful capacity for planning, never authority to admit a replacement.
type placementPlan struct {
	yields           map[string]*ScarceHostYield
	reclaim          map[string]bool // lower-ranked attempts rank reclaim may move
	machine          *Machine
	jobs             []*Job
	obligations      map[string]HostObligation
	stops            int
	cost             int
	environment      *HostLaunch
	preparations     bool
	preparationCores int
	poolReclaim      bool
	poolRecheck      bool
}

// movable reports a victim this plan may stop beyond ordinary tier preemption.
func (p *placementPlan) movable(j *Job) bool { return p.yields[j.ID] != nil || p.reclaim[j.ID] }

// canStop reports whether this plan may release v for demand. A rank reclaim
// plan stops only its own same-tier resumable victims: it never widens the
// ordinary lower-tier victim set.
func (q *Queue) planCanStop(p *placementPlan, v *Job, demand Spec) bool {
	if p.reclaim != nil {
		return p.reclaim[v.ID]
	}
	return q.batchPreemptible(v, demand) || p.movable(v)
}

func (p *placementPlan) addJob(j *Job) {
	for _, old := range p.jobs {
		if old == j {
			return
		}
	}
	p.jobs = append(p.jobs, j)
	if j.State == "running" {
		p.stops++
		if !j.Spec.Resumable {
			p.cost++
		}
	}
}
func (q *Queue) releaseMoves(p *placementPlan, demand string) []planner.Move {
	var moves []planner.Move
	for _, j := range p.jobs {
		move := planner.Move{Job: j.ID, From: j.Machine, ForJob: demand, Attempt: planner.AttemptKey{Number: j.Attempt, Session: j.Session}}
		if y := p.yields[j.ID]; y != nil {
			move.Destination = &planner.Start{Job: j.ID, Machine: y.Destination}
		}
		moves = append(moves, move)
	}
	add := func(o HostObligation, machine string) {
		if p.obligations == nil {
			p.obligations = make(map[string]HostObligation)
		}
		key := obligationKey(o)
		p.obligations[key] = o
		moves = append(moves, planner.Move{Slot: key, From: machine, ForJob: demand})
	}
	if p.environment != nil {
		add(HostObligation{Launch: p.environment}, p.environment.Machine)
	}
	if p.preparations {
		for _, attempt := range slices.Sorted(maps.Keys(q.s.PreparationPlans)) {
			l := q.s.PreparationPlans[attempt]
			if l.Machine == p.machine.ID && l.Session == p.machine.Session {
				add(HostObligation{Launch: &l}, l.Machine)
			}
		}
	}
	return moves
}

func (q *Queue) applyPlacement(p *placementPlan, demand *Job, moves []planner.Move) {
	for _, move := range moves {
		if move.ForJob != demand.ID {
			continue
		}
		if move.Slot != "" {
			o, ok := p.obligations[move.Slot]
			if !ok {
				continue
			}
			if o.Launch != nil {
				q.applyPreparationRelease(p.machine, o, demand)
			} else {
				q.preemptObligation(o, demand)
			}
			continue
		}
		j := q.s.Jobs[move.Job]
		if j == nil || j.Machine != move.From || j.Session != move.Attempt.Session || j.Attempt != move.Attempt.Number {
			continue
		}
		if move.Destination == nil {
			if p.reclaim[j.ID] && !q.batchPreemptible(j, demand.Spec) {
				q.stopForRankReclaim(j, demand)
			} else {
				q.stopBatchFor(j, demand)
			}
		} else if y := p.yields[j.ID]; y != nil && y.Destination == move.Destination.Machine {
			q.stopForScarceYield(j, demand, y)
		}
	}
}

// Existing/loading engines need the same batch-tier release projection as a
// cold load before a higher-tier call or pin can promote them on tier-isolated cards.
func (q *Queue) addDeviceTierStops(p *placementPlan, demand *Job) bool {
	m := p.machine
	if !isolatesDeviceTiers(m) || demand.Spec.Needs.cpuOnly() {
		return true
	}
	for _, r := range q.s.HostReleases {
		if r.CPUOnly || !q.batchReleaseOnTarget(r, m) {
			continue
		}
		current := q.s.Jobs[r.Job]
		if current != nil && q.comparePriority(current.Spec, demand.Spec) == 0 {
			continue
		}
		if current == nil || current.Machine != r.Machine || current.Session != r.Session || current.Attempt != r.Attempt || !batchReservesCapacity(current) {
			return false // No live victim can release this retained custody.
		}
	}
	for _, r := range q.liveJobs() {
		if r.Spec.Needs.cpuOnly() || !batchOnTarget(r, m) || !batchReservesCapacity(r) || q.comparePriority(r.Spec, demand.Spec) == 0 {
			continue
		}
		if !q.batchPreemptible(r, demand.Spec) {
			return false
		}
		p.addJob(r)
	}
	return true
}

// roomPlan is shared by batches, including native groups and environment
// demands. A batch needs the worker's command slot.
func (q *Queue) roomPlan(j *Job, m *Machine) *placementPlan {
	best, yield := q.ordinaryRoomPlan(j, m)
	if yield {
		best, _ = q.scarceYieldPlan(j, m)
	}
	if yield && best == nil {
		best = q.rankReclaimPlan(j, m)
	}
	return best
}

// Ordinary release decisions depend on the resource vector and tier. Scarce
// yield decisions also belong to the exact demand, so keep that fallback out
// of the shared projection used by an immutable candidate pass.
func (q *Queue) ordinaryRoomPlan(j *Job, m *Machine) (*placementPlan, bool) {
	if m.Recovering {
		return nil, false
	}
	for _, r := range q.s.HostReleases {
		if !q.batchReleaseOnTarget(r, m) {
			continue
		}
		current := q.s.Jobs[r.Job]
		if current == nil || current.Machine != r.Machine || current.Session != r.Session || current.Attempt != r.Attempt || (current.State != "running" && current.State != "stopping") {
			// No live attempt can be preempted to release this slot.
			return nil, false
		}
	}
	best := q.roomPlanWithBatch(j, m)
	if best != nil && !q.addDeviceTierStops(best, j) {
		return nil, false
	}
	return best, best == nil
}
func (q *Queue) roomPlanWithBatch(j *Job, m *Machine, yieldPlans ...map[string]*ScarceHostYield) *placementPlan {
	var yields map[string]*ScarceHostYield
	if len(yieldPlans) > 0 {
		yields = yieldPlans[0]
	}
	return q.roomPlanWith(j, m, yields, nil)
}

func (q *Queue) roomPlanWith(j *Job, m *Machine, yields map[string]*ScarceHostYield, reclaim map[string]bool) *placementPlan {
	m = q.launchCapacityProjection(j, m)
	p := &placementPlan{machine: m, preparations: true, yields: yields, reclaim: reclaim}
	if pooledMemory(j) && !q.planPoolCustody(j, m, p) {
		return nil
	}
	need, host := j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB
	// Only preparation launches participate here. Enumerating every retained
	// execution copies the entire backlog for each candidate's resource check.
	for _, launch := range q.s.PreparationPlans {
		l := &launch
		if q.executionHost(l.Machine) != hostID(m) || l.Kind != "environment" || l.Machine != m.ID || l.Session != m.Session || !l.Started {
			continue
		}
		if q.preparationShared(m, j, l) {
			// The winning execution covers this machine's preparation core.
			// Hand it back in the projection without stopping the shared build.
			p.preparationCores = max(1, l.CPUCores)
			continue
		}
		p.preparationCores = max(1, l.CPUCores)
		if l.PriorityStop == nil {
			if p.reclaim != nil || l.Spec == nil || q.comparePriority(*l.Spec, j.Spec) <= 0 {
				return nil
			}
			if owner := q.s.Jobs[l.Demand]; owner != nil && q.preemptionProtected(owner.PreemptionCount, l.StartedAt) {
				return nil
			}
			p.stops++
			p.cost++
		}
	}
	// A card group needs its equal share free on every card.
	cards, share := []*Machine{m}, need
	if len(m.groupMembers) > 0 {
		cards, share = m.groupMembers, need/float64(len(m.groupMembers))
	}
	// Only a single-card demand shares; a group keeps every card it takes.
	// Tier-isolated cards forbid mixed tiers; planning still preserves equal-tier
	// co-tenants while requiring every lower tier's exact release below.
	_, shared := q.deviceCoTenants(m, j, !isolatesDeviceTiers(m))
	for _, card := range cards {
		if !q.cardRoom(j, card, share, shared, p) {
			return nil
		}
	}
	// Mandatory/local releases already provide RAM as well as GPU memory;
	// the host-wide plan credits them once before asking for more.
	projected := q.cpuAfterReleases(m, p.jobs, p.preparationCores)
	var pooledReclaim *placementPlan
	unifiedHost := m.UnifiedMemory || m.CapabilityProfile != nil && m.CapabilityProfile.MemoryLayout == "unified"
	if pooledMemory(j) && workerUsesMemoryPools(m) && unifiedHost && jobClass(j.Spec) == "production" {
		pooledReclaim = p
	} else if jobClass(j.Spec) == "production" {
		projected.hostReservationDebtGB -= q.unifiedReleaseDebtCredit(m, p.jobs)
	}
	releasedJobs := map[*Job]bool{}
	for _, r := range p.jobs {
		releasedJobs[r] = true
	}
	hostJobs, ok := q.hostReleasesWithVictims(&projected, need, host, cpuAdmissionSpec(j, m), releasedJobs, p.preparationCores > 0, pooledReclaim, func(v *Job) bool { return q.planCanStop(p, v, j.Spec) })
	if !ok {
		return nil
	}
	for _, r := range hostJobs {
		p.addJob(r)
	}
	return p
}

// Without a device sample, live RAM already reflects unified CUDA allocations
// while pending growth still carries their estimate (#598). Discount that
// overlap only when planning stops. Admission still requires exact releases
// and enough live RAM after they arrive.
func (q *Queue) unifiedReleaseDebtCredit(m *Machine, jobs []*Job) float64 {
	debt := m.hostReservationDebtGB
	if debt <= 0 || !hostHasUnifiedCUDA(m) {
		return 0
	}
	if allowance := q.poolAllowance(m); allowance > 0 {
		debt = max(0, debt-max(0, m.HostMemoryInUseGB-allowance))
	}
	now := q.clock.Now()
	credit := 0.0
	for _, j := range jobs {
		worker := q.s.Machines[j.Machine]
		owner := q.planningAllocationMachine(worker, j.AllocatedDevices)
		if !unifiedCUDA(owner) || j.StartedAt == nil || !batchReservesCapacity(j) {
			continue
		}
		if _, known := q.workerLiveMemoryReading(m, worker); !known {
			continue
		}
		sample := q.hostMemorySamples[j.Machine][jobKey(*j)]
		if !sample.deviceAt.IsZero() && now.Sub(sample.deviceAt) < deviceMemorySampleFreshFor {
			continue
		}
		device := max(j.Spec.Needs.MemoryGB, j.Spec.SizeHint.MemoryGB)
		if j.MemoryFallback != nil {
			device = max(device, j.MemoryFallback.MemoryGB)
		}
		_, growth := q.hostJobChargeGrowth(j)
		credit += min(growth, device)
	}
	return min(debt, credit)
}

func (q *Queue) planCardReleases(demand *Job, m *Machine, victims []*Job, room, need float64, p *placementPlan) float64 {
	if room >= need || len(victims) == 0 {
		return room
	}
	release := planner.CardRelease{FreeGB: room, RequiredGB: need, Candidates: make([]planner.ReleaseCandidate, 0, len(victims))}
	for _, v := range victims {
		release.Candidates = append(release.Candidates, planner.ReleaseCandidate{
			Move: planner.Move{Job: v.ID, From: v.Machine, ForJob: demand.ID,
				Attempt: planner.AttemptKey{Number: v.Attempt, Session: v.Session}},
			MemoryGB: q.cardReleaseCommitment(v, m), Tier: q.plannerDemand(v, q.priorityMatch(v.Spec)).Tier,
			Stopping: v.State == "stopping", Resumable: v.Spec.Resumable,
		})
	}
	for _, stop := range planner.Place(planner.Snapshot{CardRelease: &release}, q.clock).Moves {
		if v := q.s.Jobs[stop.Job]; v != nil && v.Machine == stop.From && v.Attempt == stop.Attempt.Number && v.Session == stop.Attempt.Session {
			p.addJob(v)
			room += q.cardReleaseCommitment(v, m)
		}
	}
	return room
}

// cardRoom adds the batch releases one card needs to p.
func (q *Queue) cardRoom(j *Job, m *Machine, need float64, shared bool, p *placementPlan) bool {
	if measuredXPUCard(m) && m.MemoryError != "" {
		return false
	}
	room := m.FreeMemoryGB - m.deviceReservationDebtGB
	if r, ok := q.s.BatchReleases[batchReleaseKey(m)]; !measuredXPUCard(m) && ok && r.Session == m.Session && q.clock.Now().Before(r.Until) {
		room += r.MemoryGB
	}
	// Co-tenants already hold their charge in room. Only exclusive work needs
	// every holder released; sharing stops the fewest that free enough.
	sharingRestriction := q.gpuSharingRestriction(j, m)
	var victims []*Job
	for _, r := range q.liveJobs() {
		if !batchOnTarget(r, m) || !batchReservesCapacity(r) {
			continue
		}
		if slices.Contains(p.jobs, r) {
			room += q.cardReleaseCommitment(r, m)
			continue
		}
		isolateTier := isolatesDeviceTiers(m) && !j.Spec.Needs.cpuOnly() && !r.Spec.Needs.cpuOnly() && q.comparePriority(r.Spec, j.Spec) != 0
		mustRelease := isolateTier || sharingRestriction.conflicts(r, m)
		if !q.planCanStop(p, r, j.Spec) {
			if !shared || mustRelease {
				return false
			}
			continue
		}
		if shared && !mustRelease {
			victims = append(victims, r)
		} else {
			p.addJob(r)
			room += q.cardReleaseCommitment(r, m)
		}
	}
	room = q.planCardReleases(j, m, victims, room, need, p)
	return room >= need
}
