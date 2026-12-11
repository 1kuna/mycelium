package core

import (
	"cmp"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func allowsEnvironment(inv *contract.Inventory, v contract.Variant) bool {
	if v.UsesWheelImages() && !inv.WheelImages || v.UsesIsolatedImages() && inv.IsolatedEnvironmentBuilds != "ready" {
		return false
	}
	if !v.UsesLockedNPM() {
		return true
	}
	lane, ok := inv.Lane(v.Target)
	return inv.ProjectNPM && ok && v.AllowsNodeTarget(v.Target.On(lane.Kind)) && (!v.ProjectNPM() || lane.SupportsReadOnlyCache())
}

// settlePreparation matches reports to the exact jobs that requested the
// build. Clearing the receipt and spending the retries in one transaction
// makes a replay harmless, including after the queue restarts.
func (q *Queue) settlePreparation(w *txn, m *store.Machine, c contract.Checkin) bool {
	p := m.Preparation
	if p == nil {
		return false
	}
	report := c.Environments[p.Key]
	if report.State != contract.EnvironmentFailed || report.PrepareID != p.ID {
		if slices.Contains(c.Ready, p.Key) || m.Leaving || m.Off != "" {
			w.machine(m.ID).Preparation = nil
			return true
		}
		return false
	}
	w.machine(m.ID).Preparation = nil
	failure := report.Cause
	if failure == nil {
		return true // resource and cache waits carry a receipt but spend no retry
	}
	fault := failure.LaunchFaultCode()
	for _, id := range p.Jobs {
		j := w.jobOr(id)
		if j == nil || j.State != contract.StateQueued || j.CancelledAt != nil {
			continue
		}
		switch {
		case fault != "":
			j = w.job(id)
			j.Cause = failure
			q.finish(w, j, contract.StateFailed, fault, cmp.Or(failure.Reason, causeText(failure))+". Fix and resubmit.")
		case failure.Code == contract.CauseEnvironmentBuildFailed:
			q.retryEnvironmentBuild(w, w.job(id), m.ID, failure)
		}
	}
	return true
}

// offerPreparation binds a receipt to the plan's selected jobs before the
// worker sees the recipe. A lost reply is sent again with the same ID.
func (q *Queue) offerPreparation(w *txn, m *store.Machine, c contract.Checkin, custodyIncomplete bool, reply *contract.CheckinReply) {
	r := q.plan.Prewarm[m.ID]
	if r == nil || !c.Prewarm || custodyIncomplete || m.Leaving || m.Off != "" ||
		slices.Contains(c.Ready, r.Key) || r.PublicPackages && !c.PublicEnvironments {
		return
	}
	state := c.Environments[r.Key]
	if state.RetryAt != nil && w.now.Before(*state.RetryAt) {
		return
	}
	p := m.Preparation
	if !contract.PreparationSlotAvailable(c.Environments, r.Key) {
		return
	}
	if state.State == contract.EnvironmentBuilding {
		reply.PrepareKey = r.Key
		return
	}
	if c.Sample.AtDiskFloor() || c.Sample.FreeCPUs < 1 || c.Sample.MemoryStale {
		return
	}
	mv := contract.MachineView{Inventory: m.Inventory, PublicEnvironments: c.PublicEnvironments}
	var jobs []string
	for _, id := range q.plan.PrewarmJobs[m.ID] {
		j := w.jobOr(id)
		if j == nil || j.State != contract.StateQueued || j.CancelledAt != nil {
			continue
		}
		if slices.ContainsFunc(q.variants[id], func(v contract.Variant) bool {
			v = v.ForInventory(m.Inventory)
			missing := v.MissingBeforeGrant(j.Spec.WorkerData == contract.WorkerDataEphemeral, &mv, c.Ready)
			return missing != nil && missing.Key == r.Key && allowsEnvironment(&m.Inventory, v)
		}) {
			jobs = append(jobs, id)
		}
	}
	if len(jobs) == 0 {
		return
	}
	// Queue-first upgrades still offer unchanged recipes to older workers.
	// Their failure reports do not identify a request or distinguish resource
	// waits, so only receipt-capable workers can debit the retry budget.
	if !c.PrewarmReceipts {
		reply.PrepareKey, reply.Recipe = r.Key, r
		return
	}
	if p == nil || p.Key != r.Key || !slices.ContainsFunc(p.Jobs, func(id string) bool {
		j := w.jobOr(id)
		return j != nil && j.State == contract.StateQueued && j.CancelledAt == nil
	}) {
		p = &store.Preparation{ID: newID(), Key: r.Key, Jobs: jobs}
		w.machine(m.ID).Preparation = p
	}
	reply.PrepareKey, reply.PrepareID, reply.Recipe = r.Key, p.ID, r
}
