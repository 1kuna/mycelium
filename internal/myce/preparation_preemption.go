package myce

import (
	"cmp"
	"slices"

	"mycelium/internal/planner"
)

func (q *Queue) productionPreparationRoute(j *Job, m *Machine) environmentOffer {
	if j == nil || j.State != "queued" || j.Spec.Priority != "production" || j.Pause != nil ||
		!m.EnvironmentBuilder || !q.hostLaunchAllowed(m, m.Session) || q.s.HostMaintenance[hostID(m)].SharedHost != nil ||
		!q.placementAllowed(j, m) || !q.preemptionPlacementAllows(j, m) || !jobTargetMatches(j, m) ||
		!q.checkpointReady(j, m) || q.environmentFailureBlocked(j, m) {
		return environmentOffer{}
	}
	if q.buildsAhead(j, m) {
		return q.jobEnvironmentRoute(j, m)
	}
	return environmentOffer{}
}

func (q *Queue) hasProductionHold(m *Machine) bool {
	h := q.s.Hosts[hostID(m)]
	return h != nil && h.Policy.ProductionHold
}

// Select a single release route for a cold production demand. A builder needs
// its own core, never the device. Using the command's resource vector here can
// stop work whose capacity the build does not need.
func (q *Queue) makeProductionPreparationRoom() {
	if len(q.s.Hosts) == 0 || !q.sharedFilesReady() {
		return
	}
	jobs := map[string]*Job{}
	var order []planner.Job
	for _, j := range q.liveJobs() {
		if j.State == "queued" && j.Spec.Priority == "production" &&
			(j.Spec.hasVariants() || len(j.EnvironmentRecipes) != 0 || j.CommandDiscovery != nil) {
			jobs[j.ID] = j
			order = append(order, q.plannerOrder(j))
		}
	}
	if len(order) == 0 {
		return
	}

	var targets []*Machine
	for _, m := range q.s.Machines {
		targets = append(targets, q.machineTargets(m)...)
	}
	claimed := map[string]bool{}
	for _, id := range planner.DemandOrder(order) {
		j := jobs[id]
		if q.preemptionReleasesPending(j) {
			claimed[j.PreemptionPlacement.Machine] = true
			continue
		}
		plans := map[string]*placementPlan{}
		var routes []planner.ReleaseRoute
		for _, m := range targets {
			if claimed[m.ID] {
				continue
			}
			offer := q.productionPreparationRoute(j, m)
			if offer.recipe.Key == "" {
				if environmentReady(j, m) && q.placementAllowed(j, m) && q.preemptionPlacementAllows(j, m) &&
					q.checkpointReady(j, m) && q.fits(j, m, m.FreeMemoryGB) && q.batchSlotFree(m, j) {
					routes = nil
					break // Prefer existing ready execution capacity.
				}
				continue
			}
			if q.preparationInProgress(offer) ||
				q.preparationAvailable(m, false) && !q.preparationActive(m) {
				routes = nil
				break // This demand already has a free builder.
			}
			if !q.hasProductionHold(m) {
				continue
			}
			if p := q.preparationReleasePlan(offer); p != nil {
				key := targetKey(m)
				plans[key] = p
				routes = append(routes, planner.ReleaseRoute{ID: key, Stops: p.stops, Disruptions: p.cost, Moves: q.releaseMoves(p, id)})
			}
		}
		choice := planner.Place(planner.Snapshot{ReleaseRoutes: routes}, q.clock)
		if p := plans[choice.ReleaseRoute]; p != nil {
			j = q.touchJob(id)
			j.PreemptionPlacement = &PreemptionPlacement{Machine: p.machine.ID, Session: p.machine.Session, Device: p.machine.Device}
			q.applyPlacement(p, j, choice.Moves)
			q.retainPlacementReleases(p, j)
			claimed[p.machine.ID] = true
		}
	}
}

func (q *Queue) preparationReleasePlan(offer environmentOffer) *placementPlan {
	m, demand := offer.target, offer.demand
	if q.preparationStopping(m) || m.CPUCapacityReason != "" {
		return nil
	}
	for _, s := range q.s.ModelSlots {
		if s.Machine == m.ID && (s.State == "loading" || s.InFlight > 0) {
			return nil
		}
	}

	p := &placementPlan{machine: m}
	for _, l := range q.s.PreparationPlans {
		if l.Machine != m.ID || l.Session != m.Session || l.Kind != "environment" || !l.Started {
			continue
		}
		if l.Spec == nil || q.comparePriority(*l.Spec, demand.Spec) <= 0 ||
			q.s.Jobs[l.Demand] != nil && q.preemptionProtected(q.s.Jobs[l.Demand].PreemptionCount, l.StartedAt) {
			return nil
		}
		p.environment = &l
		p.stops++
		p.cost++
	}
	var coreHolders []*Job
	for _, j := range q.liveJobs() {
		if !batchReservesCapacity(j) {
			continue
		}
		if j.Machine == m.ID && q.batchPreemptible(j, demand.Spec) {
			coreHolders = append(coreHolders, j)
		}
	}

	// Reuse the exact CPU ledger, including any separately charged launches.
	coreFits := func() bool {
		projected := q.cpuAfterReleases(m, p.jobs, nil, 0)
		if p.environment != nil {
			projected.FreeCPUCores = max(0, projected.EffectiveCPUCores-projected.CPUInUseCores+p.environment.CPUCores)
		}
		return cpuAllocationFits(&projected, 1)
	}
	slices.SortFunc(coreHolders, func(a, b *Job) int {
		if (a.State == "stopping") != (b.State == "stopping") {
			if a.State == "stopping" {
				return -1
			}
			return 1
		}
		return cmp.Or(q.comparePriority(b.Spec, a.Spec), cmp.Compare(a.ID, b.ID))
	})
	for _, j := range coreHolders {
		if coreFits() {
			break
		}
		p.addJob(j)
	}
	if len(p.jobs) == 0 && p.environment == nil || !coreFits() {
		return nil
	}
	return p
}

func (q *Queue) productionEnvironmentOffer(m *Machine) environmentOffer {
	if !q.hasProductionHold(m) || !q.sharedFilesReady() || q.preparationActive(m) {
		return environmentOffer{}
	}
	targets := q.machineTargets(m)
	var best environmentOffer
	for _, j := range q.liveJobs() {
		if j.Spec.Priority != "production" || j.State != "queued" || q.preemptionReleasesPending(j) {
			continue
		}
		if best.demand != nil && !planner.Precedes(q.plannerOrder(j), q.plannerOrder(best.demand)) {
			continue
		}
		for _, target := range targets {
			offer := q.productionPreparationRoute(j, target)
			if offer.recipe.Key != "" && q.preparationAvailable(target, false) {
				best = offer
				break
			}
		}
	}
	return best
}

func (q *Queue) preparationInProgress(offer environmentOffer) bool {
	m := offer.target
	for _, l := range q.s.PreparationPlans {
		if l.Machine == m.ID && l.Session == m.Session && l.Device == targetDevice(m) &&
			l.Kind == "environment" && l.Key == offer.recipe.Key && l.Started && l.PriorityStop == nil {
			return true
		}
	}
	return false
}

// A cold production build that a lower-tier assignment would starve of its
// core takes the check-in first (#2612). Only the selected route launches.
func (q *Queue) offerProductionPreparationBeforeAssignment(m, target *Machine, next *Job, reply *Reply) bool {
	offer := q.productionEnvironmentOffer(m)
	if offer.demand == nil || q.comparePriority(next.Spec, offer.demand.Spec) <= 0 ||
		cpuAllocationFits(target, 1+jobCPUCharge(next, target)) {
		return false
	}
	reply.EnvironmentPlan = q.issueEnvironmentOffer(offer)
	return len(reply.EnvironmentPlan) != 0
}
