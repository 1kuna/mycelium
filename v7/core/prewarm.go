package core

import (
	"cmp"
	"fmt"
	"maps"

	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// activeBuildWait joins the selected job to its own recipe's live receipt.
func (q *Queue) activeBuildWait(w *txn, p contract.Plan, j *store.Job) *store.BuildWait {
	state := p.Environments[j.ID]
	m := q.machines[state.Machine]
	r := p.Prewarm[state.Machine]
	if m == nil || r == nil || !slices.Contains(p.PrewarmJobs[state.Machine], j.ID) {
		return nil
	}
	receipt := m.rec.Preparation
	if receipt == nil || receipt.Key != r.Key || receipt.Fault != nil || receipt.Ended {
		return nil
	}
	if state.State != contract.EnvironmentBuilding ||
		receipt.ID != state.PrepareID || !w.now.Before(receipt.ProgressUntil) {
		return nil
	}
	return &store.BuildWait{Machine: m.rec.ID, Receipt: receipt.ID}
}

// recordBuildProgress extends the durable freshness bound. A report
// without progress ends it now, so a paused
// start window ends at the plan pass with credit up to this instant.
func (q *Queue) recordBuildProgress(w *txn, m *store.Machine, c contract.Checkin, allowance time.Duration) {
	p := m.Preparation
	if p == nil || p.Fault != nil || p.Ended || p.Recovering {
		return
	}
	report := c.Environments[p.Key]
	until := p.ProgressUntil
	if report.State == contract.EnvironmentBuilding && report.PrepareID == p.ID &&
		!report.RegistryWait && report.BuildElapsed != nil && *report.BuildElapsed >= 0 &&
		!c.Sample.MemoryStale && !m.Leaving && m.Off == "" && !slices.Contains(c.Ready, p.Key) {
		until = w.now.Add(allowance)
	} else if w.now.Before(until) {
		until = w.now
	}
	if until.Equal(p.ProgressUntil) {
		return
	}
	updated := *p
	updated.ProgressUntil = until
	w.machine(m.ID).Preparation = &updated
}

func allowsEnvironment(inv *contract.Inventory, v contract.Variant) bool {
	if v.UsesWheelImages() && !inv.WheelImages || v.UsesIsolatedImages() && inv.IsolatedEnvironmentBuilds != "ready" {
		return false
	}
	if !v.UsesLockedNPM() {
		return true
	}
	lane, ok := inv.Lane(v.Target)
	return ok && v.AllowsNodeTarget(v.Target.On(lane.Kind)) && (!v.ProjectNPM() || lane.SupportsReadOnlyCache())
}

// settlePreparation records a failure report on its own receipt once, or
// ends a receipt whose build is over. The next plan pass applies either to
// the jobs waiting on that build. Until then the receipt blocks another
// offer, so a replay cannot record it twice.
func (q *Queue) settlePreparation(w *txn, m *store.Machine, c contract.Checkin) bool {
	p := m.Preparation
	if p == nil {
		return false
	}
	if p.Fault != nil || p.Ended {
		return true
	}
	if !m.Inventory.RetainsData(m.InteractiveReserveGB) {
		w.machine(m.ID).Preparation = p.End(w.now)
		return true
	}
	report := c.Environments[p.Key]
	if p.Recovering || report.State != contract.EnvironmentFailed || report.PrepareID != p.ID {
		ready := slices.Contains(c.Ready, p.Key)
		if p.Recovering || ready || m.Leaving || m.Off != "" {
			ended := p.End(w.now)
			if ready && report.State == contract.EnvironmentReady && report.PrepareID == p.ID &&
				report.BuildElapsed != nil && *report.BuildElapsed > 0 && *report.BuildElapsed != contract.Unknown &&
				(!p.Recovering || c.Inventory != nil && c.LedgerComplete) &&
				p.Fingerprint != "" && p.Fingerprint == m.Inventory.Fingerprint {
				ended.BuildElapsed = *report.BuildElapsed
			}
			w.machine(m.ID).Preparation = ended
			return true
		}
		return false
	}
	failure := report.Cause
	if failure == nil {
		w.machine(m.ID).Preparation = p.End(w.now)
		return true // resource and cache waits carry a receipt but spend no retry
	}
	if !q.legacyPlacement && report.BuildElapsed != nil && *report.BuildElapsed >= 0 {
		timed := *failure
		seconds := report.BuildElapsed.Seconds()
		timed.BuildSeconds = &seconds
		failure = &timed
	}
	fault := &store.BuildFault{Cause: failure}
	if failure.Code == contract.CauseEnvironmentBuildFailed || failure.BuildSeconds != nil {
		fault.Log = fmt.Sprintf("mycelium: environment build failed%s (%s): %s\n", failure.BuildTiming(),
			cmp.Or(failure.DetailCode, failure.Code), failure.Reason)
	}
	if output := c.PreparationLog; output != nil && output.PrepareID == p.ID {
		fault.Log += output.Tail + "\n"
	}
	updated := *p
	updated.Fault = fault
	w.machine(m.ID).Preparation = &updated
	if p.Form != nil {
		w.rebuildFailed(m.ID, p.Form, failure) // before the next plan, or it asks again
	}
	return true
}

// settleBuilds clears each ended or failed receipt and applies a recorded
// failure to the jobs the last plan had waiting on that build. Spending the
// retries and clearing the receipt share one write, so a replay is harmless.
// Start windows paused on a cleared receipt end in this same pass, reading
// the committed receipt for their credit.
func (q *Queue) settleBuilds(w *txn) {
	for _, id := range slices.Sorted(maps.Keys(q.machines)) {
		p := q.machines[id].rec.Preparation
		if p == nil || p.Fault == nil && !p.Ended {
			continue
		}
		w.machine(id).Preparation = nil
		if p.BuildElapsed > 0 {
			// The plan retires this receipt once, even when several jobs
			// share it or the successful check-in was delivered twice.
			w.obs = append(w.obs, contract.Observation{Machine: id, At: w.now, Fingerprint: p.Fingerprint,
				BuildRecipe: p.Key, Setup: p.BuildElapsed})
		}
		if r := q.plan.Prewarm[id]; p.Fault == nil || p.Form != nil || r == nil || r.Key != p.Key {
			continue
		}
		failure := p.Fault.Cause
		fault := failure.LaunchFaultCode()
		for _, jid := range q.plan.PrewarmJobs[id] {
			j := w.jobOr(jid)
			if j == nil || j.State != contract.StateQueued || j.CancelledAt != nil {
				continue
			}
			if (!q.legacyPlacement || len(q.policy.ClassAllow) > 0) && !q.policyAllows(j.Spec, id) {
				continue
			}
			// Several jobs can share this build. Check the lane each selected
			// before charging a retry, retaining logs or failing the job.
			if !q.legacyPlacement && len(j.Spec.ExtensionCheck) == 0 {
				kinds := productionKinds(q.approvals, j.Spec.Project, j.Spec.EffectiveClass(), q.extensionFor(j.Spec))
				if !q.plan.PrewarmTargets[jid].ApprovedBy(kinds) {
					continue
				}
			}
			logFailure := fault != "" || failure.Code == contract.CauseEnvironmentBuildFailed || failure.BuildSeconds != nil
			if logFailure && j.Spec.Logs != "none" && p.Fault.Log != "" {
				w.log(store.LogRow{Job: jid, At: w.now, Text: p.Fault.Log})
			}
			switch {
			case fault != "":
				j = w.job(jid)
				j.Cause = failure
				q.finish(w, j, contract.StateFailed, fault, cmp.Or(failure.Reason, causeText(failure))+failure.BuildTiming()+". Fix and resubmit.")
			case failure.Code == contract.CauseIsolatedBuildUnavailable || failure.BuildDiskReservationGrew():
				// A corrected reservation or withdrawn capability changes the
				// next placement without consuming an infrastructure retry.
				if q.legacyPlacement && failure.BuildDiskReservationGrew() {
					continue
				}
				w.job(jid).Cause = failure
				w.note(jid, failure.DetailCode+": "+failure.Reason+failure.BuildTiming())
			case failure.Code == contract.CauseEnvironmentBuildFailed && failure.DetailCode == contract.BuildDiagnosticPlatform:
				q.refuseEnvironment(w, w.job(jid), id, q.variantsUsing(jid, id, p.Key), failure)
			case failure.Code == contract.CauseEnvironmentBuildFailed:
				if detail := failure.BuildRepairDetail(); detail != "" {
					w.job(jid).Cause = failure
					w.note(jid, detail+failure.BuildTiming())
				} else {
					q.retryEnvironmentBuild(w, w.job(jid), id, q.variantsUsing(jid, id, p.Key), failure)
				}
			}
		}
	}
}

// variantsUsing lists the job's variants that need the recipe on a machine.
func (q *Queue) variantsUsing(job, machine, recipe string) []string {
	var keys []string
	inv := q.machines[machine].rec.Inventory
	for _, v := range q.variants[job] {
		needs := v.ForInventory(inv)
		if needs.Environment != nil && needs.Environment.Key == recipe ||
			slices.ContainsFunc(needs.SidecarEnvironments, func(r contract.EnvironmentRecipe) bool { return r.Key == recipe }) {
			keys = append(keys, contract.VariantKeyOn(v, inv.KindFor(v.Target)))
		}
	}
	return keys
}

// Report the exact receipts whose last live claimant has gone away.
// A registration can protect cached files without reserving a builder.
func releasePreparations(c contract.Checkin, reply *contract.CheckinReply, live map[string]string) {
	for key, report := range c.Environments {
		if report.Cause != nil && report.Cause.Code == contract.CauseBuildCleanup {
			continue
		}
		if _, needed := live[key]; needed {
			continue
		}
		if reply.ReleasePreparations == nil {
			reply.ReleasePreparations = make(map[string]string)
		}
		reply.ReleasePreparations[key] = report.PrepareID
	}
}

// keepRebuild lets an environment being rebuilt for another GPU finish while
// the plan asks for it or no waiting job could use the machine, though the
// job it began for may have ended. Any other claim on the machine ends it.
func (q *Queue) keepRebuild(m *machine, c contract.Checkin, reply *contract.CheckinReply) {
	p := m.rec.Preparation
	if p == nil || p.Form == nil || c.Environments[p.Key].State != contract.EnvironmentBuilding {
		return
	}
	if r := q.plan.Prewarm[m.rec.ID]; r != nil && r.Key == p.Key || slices.Contains(q.plan.Quiet, m.rec.ID) {
		delete(reply.ReleasePreparations, p.Key)
		return
	}
	if reply.ReleasePreparations == nil {
		reply.ReleasePreparations = map[string]string{}
	}
	reply.ReleasePreparations[p.Key] = c.Environments[p.Key].PrepareID
}

// selectedPreparation checks the plan's demand and worker eligibility
// before replaying first offers. Resource admission follows in grant order.
func (q *Queue) selectedPreparation(w *txn, m *store.Machine, c contract.Checkin, custodyIncomplete bool, reply *contract.CheckinReply) (string, *contract.PrewarmDemand) {
	if !q.currentTransferPlan() {
		return "", nil
	}
	r := q.plan.Prewarm[m.ID]
	demand, ok := q.plan.PrewarmDemand[m.ID]
	if !m.Inventory.RetainsData(m.InteractiveReserveGB) || r == nil || !ok || !c.Prewarm || custodyIncomplete || m.Leaving || m.Off != "" ||
		slices.Contains(c.Ready, r.Key) || r.PublicPackages && !c.PublicEnvironments {
		return "", nil
	}
	if r.AllPlatformStagingEstimate != 0 && !m.Inventory.SupportsTargetedStaging() {
		return "", nil // The selected build budget belonged to a capable worker.
	}
	state := c.Environments[r.Key]
	if state.WaitingToRetry(w.now, c.Sample) {
		return "", nil
	}
	if state.State == contract.EnvironmentBuilding {
		reply.PrepareKey = r.Key
		return r.Key, nil
	}
	if c.Sample.DiskStale {
		return "", nil
	}
	if active := contract.OtherPreparation(c.Environments, r.Key); active != "" {
		tiers := q.recipeTiers()
		if tier, ok := tiers[r.Key]; ok && demand.Replaces == active && contract.CanReplaceBuild(tier, tiers, active) {
			return r.Key, &demand
		}
		return "", nil
	}
	if c.Sample.FreeCPUs < 1 || c.BuildCleanup || c.BuildRAM > 0 {
		return "", nil
	}
	return r.Key, &demand
}

// offerPreparation binds a receipt to the plan's recipe before the worker
// sees it. A lost reply is sent again with the same ID.
func (q *Queue) offerPreparation(w *txn, m *store.Machine, c contract.Checkin, demand *contract.PrewarmDemand, reply *contract.CheckinReply) {
	r := q.plan.Prewarm[m.ID]
	if contract.OtherPreparation(c.Environments, r.Key) != "" {
		// Yield only. Keep the previous receipt until its builder exits.
		reply.PrepareKey = r.Key
		return
	}
	reply.PrepareDiskWeight = demand.DiskWeight
	p := m.Preparation
	// Queue-first upgrades still offer unchanged recipes to older workers.
	// Their failure reports do not identify a request or distinguish resource
	// waits, so only receipt-capable workers can debit the retry budget.
	if !c.PrewarmReceipts {
		reply.PrepareKey, reply.Recipe = r.Key, r
		return
	}
	if p == nil || p.Key != r.Key {
		var id string
		if w.custody != nil {
			id = derivedID(w.custody.seed, "preparation", 0)
		} else {
			id = newID()
		}
		p = &store.Preparation{ID: id, Key: r.Key, Form: demand.Form}
		if !q.legacyPlacement {
			p.Fingerprint = m.Inventory.Fingerprint
		}
		if c.Sample.HasVolumeLedger() {
			p.DiskBytes = r.BuildDisk(c.BuildStaging)
		}
		w.machine(m.ID).Preparation = p
	}
	reply.PrepareKey, reply.PrepareID, reply.Recipe, reply.PrepareLogs = r.Key, p.ID, r, demand.Logs
}

// Only openings ahead of this recipe's lead constrain its admission.
// Staging uses the current worker evidence, including isolated copies.
func (q *Queue) builderOpeningInputs(w *txn, m *store.Machine, c contract.Checkin) ([]string, uint64) {
	recipe := q.plan.Prewarm[m.ID]
	if recipe == nil {
		return nil, 0
	}
	demand := q.plan.PrewarmDemand[m.ID]
	var heads []string
	for _, id := range q.plan.Ranked {
		if id == demand.Lead {
			break
		}
		if j := w.jobOr(id); j != nil && j.Opening != nil && j.State == contract.StateQueued {
			heads = append(heads, id)
		}
	}
	if c.Sample.HasVolumeLedger() {
		return heads, recipe.BuildDisk(c.BuildStaging)
	}
	return heads, recipe.PreparationDisk(demand.Scratch, c.BuildStaging)
}
