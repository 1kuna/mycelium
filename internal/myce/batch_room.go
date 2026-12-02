package myce

import "mycelium/internal/planner"

func targetDevice(m *Machine) string {
	if m.Devices != nil {
		return m.Device
	}
	return ""
}

// planBatchReleases makes room for the waiting set: production preparation
// first, then one release plan per target for the batch winner there.
func (q *Queue) planBatchReleases() {
	if q.networkQuiet {
		return
	}
	q.makeProductionPreparationRoom()

	// Each target release covers one batch. An applied release changes custody,
	// so rebuild the candidate facts before planning the next stop.
	planned, handled := map[string]bool{}, map[string]bool{}
	scan := q.placementScan()
	turnsByTarget := map[string][]*Job{}
	for {
		winners := map[string]*Job{}
		var turns []planner.Job
		seen := map[string]bool{}
		for _, m := range scan.machines {
			target := targetKey(m)
			if planned[target] {
				continue
			}
			ordered, built := turnsByTarget[target]
			if !built {
				candidates := q.candidates(m, scan).jobs
				demands := make([]planner.Job, 0, len(candidates))
				byID := make(map[string]*Job, len(candidates))
				for _, j := range candidates {
					if !handled[j.ID] {
						demands = append(demands, q.plannerOrder(j))
						byID[j.ID] = j
					}
				}
				for _, id := range planner.DemandOrder(demands) {
					ordered = append(ordered, byID[id])
				}
			}
			for len(ordered) > 0 && handled[ordered[0].ID] {
				ordered = ordered[1:]
			}
			turnsByTarget[target] = ordered
			if len(ordered) == 0 {
				continue
			}
			j := ordered[0]
			winners[target] = j
			if !seen[j.ID] {
				seen[j.ID] = true
				turns = append(turns, q.plannerOrder(j))
			}
		}
		id := planner.Place(planner.Snapshot{Demands: turns}, q.clock).Turn
		if id == "" {
			break
		}
		if target, changed := q.makeBatchRoom(id, winners, scan); target != "" {
			planned[target] = true
			if changed {
				scan = q.placementScan()
				clear(turnsByTarget)
			}
		}
		handled[id] = true
	}
}

// Batch workers run one command at a time. Plan the release that makes room
// for the winner on each target and pick the best route.
func (q *Queue) makeBatchRoom(id string, winners map[string]*Job, scan *placementScan) (string, bool) {
	plans := make(map[string]*placementPlan)
	var routes []planner.ReleaseRoute
	for _, m := range scan.machines {
		target := targetKey(m)
		winner := winners[target]
		if winner == nil || winner.ID != id || q.unreported[m.ID] || !q.scanPlacementAllowed(winner, m, scan) {
			continue
		}
		if q.hasProductionHold(m) && q.productionPreparationRoute(q.s.Jobs[id], m).recipe.Key != "" {
			continue // The builder gets its own release plan before the command.
		}
		p := q.candidates(m, scan).batchPlan(winner)
		if p == nil || p.poolReclaim && (!environmentReady(winner, m) || winner.PreemptionPlacement != nil &&
			(q.preemptionReleasesPending(winner) || q.maintenance == nil || q.maintenance.memoryCheckin != m.ID)) {
			continue
		}
		plans[target] = p
		routes = append(routes, planner.ReleaseRoute{ID: target, RecheckRAM: p.poolRecheck, Stops: p.stops, Disruptions: p.cost, Moves: q.releaseMoves(p, winner.ID)})
	}
	if len(routes) > 1 {
		values := q.placementValues(scan)
		for i := range routes {
			r := &routes[i]
			m := plans[r.ID].machine
			r.Host = plannerHostValue(values[hostID(m)])
			estimate := q.completionOn(winners[r.ID], m)
			r.Completion = &estimate
		}
	}
	plan := planner.Place(planner.Snapshot{ReleaseRoutes: routes}, q.clock)
	best, selected := plans[plan.ReleaseRoute], winners[plan.ReleaseRoute]
	if best == nil {
		return "", false
	}
	// Empty release plans only reserve this target's turn in the local pass.
	// Any victim, preparation or retained placement can mutate eligibility;
	// conservatively rebuild after those, including already-stopping victims.
	changed := len(best.jobs) > 0 ||
		best.preparations && len(q.s.PreparationPlans) > 0 || q.s.Jobs[id].PreemptionPlacement != nil
	if best.stops > 0 {
		live := q.touchJob(id)
		if live.PreemptionPlacement == nil {
			live.PreemptionPlacement = &PreemptionPlacement{Machine: best.machine.ID, Session: best.machine.Session, Device: best.machine.Device}
		}
	}
	q.applyPlacement(best, selected, plan.Moves)
	if changed {
		q.retainPlacementReleases(best, q.touchJob(id))
	}
	return targetKey(best.machine), changed
}

// The caller rebuilds scan after any release changes custody, so this check
// shares the pass's planning cache, as candidate building does. Without it,
// every waiting job rescanned the live set per target (#2179).
func (q *Queue) scanPlacementAllowed(j *Job, m *Machine, scan *placementScan) bool {
	if q.memoryPlanning != nil {
		return q.placementAllowed(j, m)
	}
	if scan.memory == nil {
		scan.memory = newMemoryPlanningCache()
	}
	q.memoryPlanning = scan.memory
	defer func() { q.memoryPlanning = nil }()
	return q.placementAllowed(j, m)
}

func (q *Queue) workerIdle(m *Machine, demand *Job) bool {
	if q.launchCapacityBlocked(demand, m) || !q.batchSlotFree(m, demand) || q.untrackedPreparations(m) > 0 {
		return false
	}
	for _, l := range q.s.PreparationPlans {
		if l.Machine == m.ID && l.Session == m.Session && l.Started && !q.preparationShared(m, demand, &l) {
			return false
		}
	}
	return true
}

// Preparation offers must continue while a build runs, even though that
// worker is busy for placement steering.
func (q *Queue) workerBatchIdle(m *Machine) bool {
	return q.workerBatchIdleExcept(m, nil)
}

// Recovery may adopt its own exact custody, never a sibling or older copy's.
func (q *Queue) workerBatchIdleExcept(m *Machine, own *HostRelease) bool {
	if m.Gone || m.Leaving || q.unreported[m.ID] {
		return false
	}
	for _, j := range q.liveJobs() {
		if own != nil && j.ID == own.Job && j.Machine == own.Machine && j.Session == own.Session && j.Attempt == own.Attempt {
			continue
		}
		if batchOnTarget(j, m) && batchReservesCapacity(j) {
			return false
		}
	}
	for _, r := range q.s.HostReleases {
		if own != nil && releaseKey(r) == releaseKey(*own) {
			continue
		}
		if q.batchReleaseOnTarget(r, m) {
			return false
		}
	}
	return true
}

func (q *Queue) preferPreparationTarget(j *Job, a, b *Machine, stable bool, scan *placementScan) bool {
	values := q.placementValues(scan)
	extension := j.Spec.extensionJob()
	knownHost := plannerHostValue(values[hostID(a)]).Known || plannerHostValue(values[hostID(b)]).Known
	route := func(m *Machine) planner.PreparationRoute {
		r := planner.PreparationRoute{Host: plannerHostValue(values[hostID(m)]), NativeCPU: j.Spec.Needs.cpuOnly() && m.GPU == "cpu",
			Tenants: m.batchTenants, Completion: q.completionOn(j, m)}
		if !extension {
			r.Affinity, r.Preferred = affinity(j, m), contains(j.Spec.Needs.Platform.Preferred, m.GPU)
			r.Setup = environmentSeconds(j, m)
		} else if !r.Completion.Known && !knownHost {
			r.Completion.DeviceHost = ""
		}
		return r
	}
	return planner.PreferPreparation(route(a), route(b), stable)
}
