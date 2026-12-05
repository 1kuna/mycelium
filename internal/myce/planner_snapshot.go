package myce

import (
	"slices"
	"strings"

	"mycelium/internal/placement"
)

func (q *Queue) checkinPlannerOffers(m *Machine, reply *Reply) {
	if q.networkQuiet {
		return
	}
	plan, _ := q.planPlacement()
	q.revokePreparations(plan)
	q.applyStops(plan)
	q.applyOffers(plan, m, reply)
}

func (q *Queue) observePlacementHealth(plan placement.Plan, snapshot placement.Snapshot) {
	active := map[string]bool{}
	observe := func(key string, alert HealthAlert) {
		active[key] = true
		q.observeCurrentHealth(key, true, alert)
	}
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
			observe("target/"+j.ID, HealthAlert{Kind: "job_target_unsatisfied", Project: j.Spec.Project, JobID: j.ID, Reason: "no_enabled_target"})
		}
		for id, targets := range pj.Routes {
			m := q.s.Machines[id]
			if m == nil || m.Leaving || q.maintenanceBlocked(hostID(m)) {
				continue
			}
			for _, route := range targets {
				reason := route.Barred
				if reason.Code == "deterministically_failed" && reason.Recipe != "" {
					key := "recipe/" + id + "/" + reason.Recipe
					observe(key, HealthAlert{Kind: "environment_recipe_failed", Host: hostID(m), Reason: "deterministic_recipe_failure"})
				}
			}
		}
	}
	for key := range q.s.Health.Conditions {
		if (strings.HasPrefix(key, "target/") || strings.HasPrefix(key, "recipe/")) && !active[key] {
			q.observeCurrentHealth(key, false, HealthAlert{})
		}
	}
}
