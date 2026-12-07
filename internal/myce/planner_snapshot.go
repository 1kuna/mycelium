package myce

import (
	"context"
	"maps"
	"slices"
	"strings"

	"mycelium/internal/placement"
)

// The plan is computed off the writer, from each commit's publication
// (status_plan.go). A request whose member ran the maintenance pass then
// applies the plan of its own commit in a second, small turn: fleet-wide
// actions only while no member has committed since that state, and a
// check-in's own machine its starts and memory stops, checked by the planner
// against the machine as it is now.

// offerTurn is a check-in's machine and what its second turn adds to the
// reply: offers, and a new directive for each attempt there it stopped.
type offerTurn struct {
	machine, session string
	offers           bool // The check-in may take new work.
	reply            Reply
}

// applyPlan waits for the plan computed from this request's commit or a later
// one, then applies it when it has anything to apply. The error is the second
// turn's; nothing it decided was published.
func (q *Queue) applyPlan(ctx context.Context, turn *offerTurn) error {
	if q.stopping.Load() {
		return nil
	}
	p := q.awaitPlan(ctx)
	if p == nil || !p.effects && (turn == nil || !p.concerns(turn.machine, turn.offers)) {
		return nil
	}
	var out Reply
	_, err := q.write(ctx, func() error {
		out = Reply{}
		running := map[string]int{}
		if turn != nil {
			for _, j := range q.liveJobs() {
				if j.State == "running" && j.Machine == turn.machine && j.Session == turn.session {
					running[j.ID] = j.Attempt
				}
			}
		}
		r := q.records
		if !q.networkQuiet && p.plan.Revision == q.placementRev && len(r.jobs)+len(r.machines)+len(r.catalogUndo) == 0 {
			q.applyPlanEffects(p)
		}
		if turn == nil {
			return nil
		}
		q.offerPlanned(p.plan, turn, &out)
		for _, id := range slices.Sorted(maps.Keys(running)) {
			switch j := q.s.Jobs[id]; {
			case j == nil || j.Attempt != running[id] || j.Machine != turn.machine || j.State != "running" && j.State != "stopping":
				out.Attempts = append(out.Attempts, AttemptDirective{Execution: Execution{ID: id, Attempt: running[id]}, Session: turn.session, Stop: true, Kill: true})
			case j.State == "stopping":
				out.Attempts = append(out.Attempts, q.stoppingAttemptDirective(j))
			}
		}
		return nil
	}, false, nil)
	if err == nil && turn != nil {
		turn.reply = out
	}
	return err
}

// mergeOfferTurn adds a second turn's offers to the check-in's reply. A
// directive for an attempt the reply already addresses replaces it.
func mergeOfferTurn(reply *Reply, add Reply) {
	for _, d := range add.Attempts {
		i := slices.IndexFunc(reply.Attempts, func(a AttemptDirective) bool {
			return d.Job == nil && a.Job == nil && a.ID == d.ID && a.Attempt == d.Attempt && a.Session == d.Session
		})
		if i < 0 {
			reply.Attempts = append(reply.Attempts, d)
		} else {
			reply.Attempts[i] = d
		}
	}
	if len(add.EnvironmentPlan) != 0 {
		reply.EnvironmentPlan = add.EnvironmentPlan
	}
}

// applyPlanEffects carries out the plan's fleet-wide actions. The caller has
// checked that the plan was made from the current committed state.
func (q *Queue) applyPlanEffects(p *publishedPlan) {
	q.applyPlacementHealth(q.placementHealth(p.plan, p.facts.snapshot))
	q.revokePreparations(p.plan)
	q.applyStops(p.plan)
	q.failDeadEnds(p.plan)
	now := q.clock.Now()
	for _, j := range q.liveJobs() {
		if waiting, ok := startCapacityWaiting(j, p.plan); ok && waiting != j.StartCapacityWaiting {
			q.updateStartCapacity(j, now, p.plan, waiting)
		}
	}
	q.settleMaintenance()
}

// planEffects reports whether applyPlanEffects would change anything. The
// caller is the plan's own detached source.
func (q *Queue) planEffects(plan placement.Plan, snapshot placement.Snapshot) bool {
	if len(plan.Stops) != 0 || len(q.revocations(plan)) != 0 || q.placementHealthChanges(q.placementHealth(plan, snapshot)) {
		return true
	}
	for _, j := range q.liveJobs() {
		if _, dead := q.deadEnd(plan, j); dead {
			return true
		}
		if waiting, ok := startCapacityWaiting(j, plan); ok && waiting != j.StartCapacityWaiting {
			return true
		}
	}
	return false
}

// concerns reports whether the plan stops memory on the machine or, when it
// may take new work, starts or prepares anything there.
func (p *publishedPlan) concerns(machine string, offers bool) bool {
	return slices.ContainsFunc(p.plan.Stops, func(s placement.Stop) bool { return s.Machine == machine && s.Cause == "memory" }) ||
		offers && (slices.ContainsFunc(p.plan.Starts, func(s placement.Start) bool { return s.Machine == machine }) ||
			slices.ContainsFunc(p.plan.Prepares, func(s placement.Prepare) bool { return s.Machine == machine }))
}

// offerPlanned makes the checking-in machine's memory stops from its current
// sample and gives it the plan's starts and preparations there. The planner
// checks them against the machine's current facts and every live attempt, so
// the plan never has to be current for the rest of the fleet.
func (q *Queue) offerPlanned(plan placement.Plan, t *offerTurn, reply *Reply) {
	m := q.s.Machines[t.machine]
	if m == nil || m.Session != t.session || q.networkQuiet {
		return
	}
	offers := t.offers && !m.Gone && !m.Leaving && !m.Recovering && workerMemoryHold(m) == nil
	candidates := map[string]bool{}
	for _, s := range plan.Starts {
		if offers && s.Machine == m.ID {
			candidates[s.Job] = true
		}
	}
	for _, p := range plan.Prepares {
		if offers && p.Machine == m.ID {
			candidates[p.Job] = true
		}
	}
	current := q.placementSnapshot(planScope{machine: m.ID, jobs: candidates})
	live := placement.Place(current.snapshot, q.clock)
	live.Stops = slices.DeleteFunc(live.Stops, func(s placement.Stop) bool { return s.Cause != "memory" || s.Machine != m.ID })
	q.applyStops(live)
	if !offers {
		return
	}
	q.applyOffers(live, m, reply)
	if !q.sharedFilesReady() {
		deferSharedFileOffers(reply)
	}
}

// placementHealth is the set of placement alerts the plan raises: work no
// enabled machine can run, and deterministic environment recipe failures.
func (q *Queue) placementHealth(plan placement.Plan, snapshot placement.Snapshot) map[string]HealthAlert {
	active := map[string]HealthAlert{}
	readable := len(snapshot.Machines) > 0
	for _, pm := range snapshot.Machines {
		m := q.s.Machines[pm.ID]
		if !pm.Gone && !pm.Disabled && (m.CapabilityProfile == nil || !m.HostMemoryMeasured) {
			readable = false
		}
	}
	for _, pj := range snapshot.Jobs {
		j := q.s.Jobs[pj.ID]
		if j == nil || j.State != "queued" || cancelled(j) {
			continue
		}
		if readable && plan.Waiting[j.ID].Kind == placement.CannotRun &&
			!slices.ContainsFunc(snapshot.Machines, func(pm placement.Machine) bool { return toolInventoryUnknown(j, q.s.Machines[pm.ID]) }) {
			active["target/"+j.ID] = HealthAlert{Kind: "job_target_unsatisfied", Project: j.Spec.Project, JobID: j.ID, Reason: "no_enabled_target"}
		}
		for id, targets := range pj.Routes {
			m := q.s.Machines[id]
			if m == nil || m.Leaving || q.maintenanceBlocked(hostID(m)) {
				continue
			}
			for _, route := range targets {
				if route.Barred.Code == "deterministically_failed" && route.FailedRecipe != "" {
					active["recipe/"+id+"/"+route.FailedRecipe] = HealthAlert{Kind: "environment_recipe_failed", Host: hostID(m), Reason: "deterministic_recipe_failure"}
				}
			}
		}
	}
	return active
}

func placementHealthKey(key string) bool {
	return strings.HasPrefix(key, "target/") || strings.HasPrefix(key, "recipe/")
}

func (q *Queue) applyPlacementHealth(active map[string]HealthAlert) {
	for key, alert := range active {
		q.observeCurrentHealth(key, true, alert)
	}
	for key := range q.s.Health.Conditions {
		if _, ok := active[key]; placementHealthKey(key) && !ok {
			q.observeCurrentHealth(key, false, HealthAlert{})
		}
	}
}

// placementHealthChanges reports whether applyPlacementHealth would change a
// condition.
func (q *Queue) placementHealthChanges(active map[string]HealthAlert) bool {
	for key := range active {
		if !q.s.Health.Conditions[key].Active {
			return true
		}
	}
	for key, c := range q.s.Health.Conditions {
		if _, ok := active[key]; placementHealthKey(key) && !ok && (len(c.Samples) == 0 || c.Active || !c.Since.IsZero()) {
			return true
		}
	}
	return false
}
