package myce

import (
	"slices"
	"strings"
)

// observeCurrentHealth doesn't leave one condition per healthy retained job.
// Healthy history creates no keys; diagnostic events retain delivery IDs.
func (q *Queue) observeCurrentHealth(key string, bad bool, e HealthAlert) {
	if !bad {
		c, ok := q.s.Health.Conditions[key]
		if !ok {
			return
		}
		if len(c.Samples) == 0 {
			delete(q.s.Health.Conditions, key)
			return
		}
	}
	q.observeHealth(key, bad, 0, e)
}

// All inputs are already accepted in-memory reports, frozen intent and exact
// attempt outcomes. No filesystem probes, hashes, network or manifest reads.
// #834 owns host pressure, silence, mount health and collector diagnostics.
func (q *Queue) detectRemainingHealth() {
	seen := map[string]bool{}
	toolNeeded := map[string]bool{}
	observe := func(key string, bad bool, e HealthAlert) { seen[key] = true; q.observeCurrentHealth(key, bad, e) }
	for _, m := range q.s.Machines {
		if m.Replacement != nil {
			continue
		}
		mode := q.s.HostMaintenance[hostID(m)].Mode
		intentional := m.Leaving || mode == "disabled" || mode == "drained" || mode == "draining"
		// Positive sensor errors belong to existing host-health alerts. Omitted
		// admission reports are configuration evidence, not a pressure diagnosis.
		hostReportNeeded := m.HostMemoryBudgetGB > 0 || strings.HasPrefix(m.MemoryEnforcement, "memory ceilings enforced")
		for _, j := range q.liveJobs() {
			if !terminal(j.State) && !cancelled(j) && q.jobAllowsMachine(j, m.ID) && jobTargetMatches(j, m) && (j.Spec.Needs.HostMemoryGB > 0 || j.Spec.Needs.Memory == "auto") {
				hostReportNeeded = true
			}
			if !terminal(j.State) && !cancelled(j) && q.jobAllowsMachine(j, m.ID) && len(j.Spec.Needs.Tools) > 0 {
				toolNeeded[m.ID] = true
			}
		}
		reasons := map[string]bool{
			"cpu_capacity_report_missing":  m.CapabilityProfile == nil || m.CapabilityProfile.LogicalCPUs <= 0,
			"host_memory_report_missing":   hostReportNeeded && !m.HostMemoryMeasured && m.HostMemoryError == "",
			"device_memory_report_missing": slices.ContainsFunc(m.Devices, func(d MachineDevice) bool { return !d.MemoryMeasured && d.Reason == "" }),
		}
		for reason, bad := range reasons {
			observe("reports/"+m.ID+"/"+reason, !intentional && bad, HealthAlert{Kind: "worker_reports_missing", Host: hostID(m), Reason: reason})
		}
	}
	for _, m := range q.s.Machines {
		if m.Replacement != nil {
			continue
		}
		mode := q.s.HostMaintenance[hostID(m)].Mode
		intentional := m.Leaving || mode == "disabled" || mode == "drained" || mode == "draining"
		observe("reports/"+m.ID+"/tool_inventory_report_missing", !intentional && toolNeeded[m.ID] && m.toolInventory == nil && m.ToolInventory == nil, HealthAlert{Kind: "worker_reports_missing", Host: hostID(m), Reason: "tool_inventory_report_missing"})
	}
	for key := range q.s.Health.Conditions {
		if strings.HasPrefix(key, "reports/") && !seen[key] {
			q.observeCurrentHealth(key, false, HealthAlert{})
		}
	}
}
