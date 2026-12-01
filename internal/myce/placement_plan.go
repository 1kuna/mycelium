package myce

import (
	"cmp"
	"slices"
	"sort"
	"strings"
)

// A placement is a read-only release projection. Only the cheapest compatible
// placement is applied, after all workers have been considered. Pending releases
// are useful capacity for planning, never authority to admit a replacement.
type placementPlan struct {
	yields           map[string]*ScarceHostYield
	machine          *Machine
	jobs             []*Job
	slots            []*ModelSlot
	calls            []HostObligation
	stops            int
	cost             int
	preparations     bool
	preparationCores int
	poolReclaim      bool
	poolRecheck      bool
}

func (p *placementPlan) cheaper(other *placementPlan) bool {
	return other == nil || p.stops < other.stops || p.stops == other.stops && p.cost < other.cost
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
func (p *placementPlan) addSlot(s *ModelSlot) {
	for _, old := range p.slots {
		if old == s {
			return
		}
	}
	p.slots = append(p.slots, s)
	if s.State != "draining" && s.State != "unloading" {
		p.stops++
		if s.InFlight > 0 {
			p.cost++
		}
	}
}
func (q *Queue) applyPlacement(p *placementPlan, demand *Job) {
	for _, j := range p.jobs {
		if y := p.yields[j.ID]; y != nil {
			q.stopForScarceYield(j, demand, y)
		} else {
			q.stopBatchFor(j, demand)
		}
	}
	for _, s := range p.slots {
		q.preemptSlot(s, demand)
	}
	for _, c := range p.calls {
		q.preemptObligation(c, demand)
	}
	if p.preparations {
		q.preemptPreparations(p.machine, demand)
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
	for _, s := range q.s.ModelSlots {
		if !slotOnTarget(s, m) || !slotReservesMemory(s) || s.Model == demand.Spec.Needs.Model || q.comparePriority(q.slotSpec(s), demand.Spec) == 0 {
			continue
		}
		if !q.slotReclaimableFor(s, demand.Spec) {
			return false
		}
		p.addSlot(s)
	}
	return true
}

// Calls reclaim only the required request slots, preserving the ready engine
// and pin intent. The slot remains occupied until finishCall acknowledges it.
func (q *Queue) callSlotPlan(m *Machine, c *ModelCall, s *ModelSlot, limit int) *placementPlan {
	p := &placementPlan{machine: m}
	if limit == 0 || s.InFlight < limit {
		return p
	}
	var victims []HostObligation
	for _, o := range q.hostObligations(hostID(m)) {
		if o.Call == nil {
			continue
		}
		v := q.obligationCall(o.Call)
		if v != nil && v.Machine == m.ID && v.Session == s.Session && v.Attempt == s.Attempt && v.Model == s.Model && q.comparePriority(callJob(v).Spec, callJob(c).Spec) > 0 {
			victims = append(victims, o)
		}
	}
	sort.Slice(victims, func(i, j int) bool {
		a, b := q.obligationCall(victims[i].Call), q.obligationCall(victims[j].Call)
		if (a.PriorityStop != nil) != (b.PriorityStop != nil) {
			return a.PriorityStop != nil
		}
		if n := q.comparePriority(callJob(a).Spec, callJob(b).Spec); n != 0 {
			return n > 0
		}
		return a.ID < b.ID
	})
	need := s.InFlight - limit + 1
	if len(victims) < need {
		return nil
	}
	for _, o := range victims[:need] {
		p.calls = append(p.calls, o)
		if q.obligationCall(o.Call).PriorityStop == nil {
			p.stops++
			p.cost++
		}
	}
	return p
}

// roomPlan is shared by batches (including native groups and environment
// demands), model loads and pins. A batch needs the worker's command slot;
// engines can coexist with a batch when the resource vector has room.
func (q *Queue) roomPlan(j *Job, m *Machine, batch bool) *placementPlan {
	best, yield := q.ordinaryRoomPlan(j, m, batch)
	if yield {
		best, _ = q.scarceYieldPlan(j, m)
	}
	return best
}

// Ordinary release decisions depend on the resource vector and tier. Scarce
// yield decisions also belong to the exact demand, so keep that fallback out
// of the shared projection used by an immutable candidate pass.
func (q *Queue) ordinaryRoomPlan(j *Job, m *Machine, batch bool) (*placementPlan, bool) {
	if m.Recovering {
		return nil, false
	}
	if batch {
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
	}
	best := q.roomPlanWithBatch(j, m, batch, batch)
	if !batch {
		if p := q.roomPlanWithBatch(j, m, false, true); p != nil && p.cheaper(best) {
			best = p
		}
	}
	if best != nil && !q.addDeviceTierStops(best, j) {
		return nil, false
	}
	return best, best == nil && batch
}
func (q *Queue) roomPlanWithBatch(j *Job, m *Machine, batch, releaseBatch bool, yieldPlans ...map[string]*ScarceHostYield) *placementPlan {
	if batch {
	}
	m = q.launchCapacityProjection(j, m)
	p := &placementPlan{machine: m, preparations: true}
	if len(yieldPlans) > 0 {
		p.yields = yieldPlans[0]
	}
	if batch && pooledMemory(j) && !q.planPoolCustody(j, m, p) {
		return nil
	}
	need, host := j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB
	if !batch {
		model, ok := q.model(j.Spec.Needs.Model)
		if !ok || q.modelLoadDiskHeadroomReason(model, m) != "" {
			return nil
		}
		need, host = model.MemoryGB, model.HostMemoryGB
	}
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
			if l.Spec == nil || q.comparePriority(*l.Spec, j.Spec) <= 0 {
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
	shared := false
	if batch {
		// Tier-isolated cards forbid mixed tiers; planning still preserves equal-tier
		// co-tenants while requiring every lower tier's exact release below.
		_, shared = q.deviceCoTenants(m, j, !isolatesDeviceTiers(m))
	}
	for _, card := range cards {
		if !q.cardRoom(j, card, share, batch, releaseBatch, shared, p) {
			return nil
		}
	}
	// Mandatory/local releases already provide RAM as well as GPU memory;
	// the host-wide plan credits them once before asking for more.
	projected := q.cpuAfterReleases(m, p.jobs, p.slots, p.preparationCores)
	var pooledReclaim *placementPlan
	unifiedHost := m.UnifiedMemory || m.CapabilityProfile != nil && m.CapabilityProfile.MemoryLayout == "unified"
	if batch && pooledMemory(j) && workerUsesMemoryPools(m) && unifiedHost && jobClass(j.Spec) == "production" {
		pooledReclaim = p
	} else if jobClass(j.Spec) == "production" {
		projected.hostReservationDebtGB -= q.unifiedReleaseDebtCredit(m, p.jobs)
	}
	releasedJobs, releasedSlots := map[*Job]bool{}, map[*ModelSlot]bool{}
	for _, r := range p.jobs {
		releasedJobs[r] = true
	}
	for _, s := range p.slots {
		releasedSlots[s] = true
	}
	hostJobs, hostSlots, ok := q.hostReleasesWithVictims(&projected, need, host, cpuAdmissionSpec(j, m), releasedJobs, releasedSlots, p.preparationCores > 0, pooledReclaim, func(v *Job) bool { return q.batchPreemptible(v, j.Spec) || p.yields[v.ID] != nil })
	if !ok {
		return nil
	}
	for _, r := range hostJobs {
		p.addJob(r)
	}
	for _, s := range hostSlots {
		p.addSlot(s)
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

func (q *Queue) slotMemory(s *ModelSlot) float64 { model, _ := q.model(s.Model); return model.MemoryGB }

// fewestBatchVictims plans the fewest preemptible co-tenants whose release
// frees need, preferring ones already stopping, then resumable, lower-tier and
// smaller ones. If none suffice, all are planned and engines cover the rest.
func (q *Queue) fewestBatchVictims(m *Machine, victims []*Job, room, need float64, p *placementPlan) float64 {
	commitment := func(j *Job) float64 { return q.cardReleaseCommitment(j, m) }
	rank := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	slices.SortFunc(victims, func(a, b *Job) int {
		return cmp.Or(rank(a.State != "stopping")-rank(b.State != "stopping"), rank(!a.Spec.Resumable)-rank(!b.Spec.Resumable),
			q.comparePriority(b.Spec, a.Spec), cmp.Compare(commitment(a), commitment(b)), strings.Compare(a.ID, b.ID))
	})
	largest := func(skip, n int) float64 {
		shares := []float64{}
		for i, v := range victims {
			if i != skip {
				shares = append(shares, commitment(v))
			}
		}
		slices.SortFunc(shares, func(a, b float64) int { return cmp.Compare(b, a) })
		total := 0.0
		for _, s := range shares[:min(n, len(shares))] {
			total += s
		}
		return total
	}
	for room < need && len(victims) > 0 {
		count := 1
		for count < len(victims) && room+largest(-1, count) < need {
			count++
		}
		pick := 0
		for i, v := range victims {
			if room+commitment(v)+largest(i, count-1) >= need {
				pick = i
				break
			}
		}
		p.addJob(victims[pick])
		room += commitment(victims[pick])
		victims = slices.Delete(victims, pick, pick+1)
	}
	return room
}

// cardRoom adds the batch and engine releases one card needs to p.
func (q *Queue) cardRoom(j *Job, m *Machine, need float64, batch, releaseBatch, shared bool, p *placementPlan) bool {
	if measuredXPUCard(m) && m.MemoryError != "" {
		return false
	}
	room := m.FreeMemoryGB - m.modelReservationDebtGB
	if r, ok := q.s.BatchReleases[batchReleaseKey(m)]; !measuredXPUCard(m) && ok && r.Session == m.Session && q.clock.Now().Before(r.Until) {
		room += r.MemoryGB
	}
	// Co-tenants already hold their charge in room. Only exclusive work needs
	// every holder released; sharing stops the fewest that free enough.
	var sharingRestriction gpuSharingKey
	if batch {
		sharingRestriction = q.gpuSharingRestriction(j, m)
	}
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
		if !q.batchPreemptible(r, j.Spec) && p.yields[r.ID] == nil {
			if batch && !shared || mustRelease {
				return false
			}
			continue
		}
		if shared && !mustRelease {
			victims = append(victims, r)
		} else if releaseBatch || mustRelease {
			p.addJob(r)
			room += q.cardReleaseCommitment(r, m)
		}
	}
	var slots []*ModelSlot
	for _, s := range q.s.ModelSlots {
		if slotOnTarget(s, m) && slices.Contains(p.slots, s) {
			room += q.slotMemory(s)
			continue
		}
		if slotOnTarget(s, m) && slotReservesMemory(s) && isolatesDeviceTiers(m) && !j.Spec.Needs.cpuOnly() && (batch || s.Model != j.Spec.Needs.Model) && q.comparePriority(q.slotSpec(s), j.Spec) != 0 {
			if !q.slotReclaimableFor(s, j.Spec) {
				return false
			}
			p.addSlot(s)
			room += q.slotMemory(s)
			continue
		}
		if !slotOnTarget(s, m) || !q.slotReclaimableFor(s, j.Spec) {
			continue
		}
		if s.State == "draining" {
			room += q.slotMemory(s)
		} else {
			slots = append(slots, s)
		}
	}
	room = q.fewestBatchVictims(m, victims, room, need, p)
	sort.Slice(slots, func(a, b int) bool {
		if q.slotMemory(slots[a]) != q.slotMemory(slots[b]) {
			return q.slotMemory(slots[a]) > q.slotMemory(slots[b])
		}
		return slots[a].Model < slots[b].Model
	})
	possible, count := room, 0
	for _, s := range slots {
		if possible >= need {
			break
		}
		possible += q.slotMemory(s)
		count++
	}

	if possible < need {
		return false
	}
	for count > 0 && room < need {
		chosen := 0
		for i, s := range slots {
			if s.InFlight != 0 {
				continue
			}
			capacity, n := room+q.slotMemory(s), 0
			for k, other := range slots {
				if k != i && n < count-1 {
					capacity += q.slotMemory(other)
					n++
				}
			}
			if capacity >= need {
				chosen = i
				break
			}
		}
		s := slots[chosen]
		room += q.slotMemory(s)
		p.addSlot(s)
		slots = append(slots[:chosen], slots[chosen+1:]...)
		count--
	}
	return true
}
