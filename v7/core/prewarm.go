package core

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func allowsEnvironment(inv *contract.Inventory, v contract.Variant) bool {
	if v.UsesWheelImages() && !inv.WheelImages || !inv.BuildsImages(v) {
		return false
	}
	if !v.UsesLockedNPM() {
		return true
	}
	lane, ok := inv.Lane(v.Target)
	return ok && v.AllowsNodeTarget(v.Target.On(lane.Kind)) && (!v.ProjectNPM() || lane.SupportsReadOnlyCache())
}

// settlePreparations records each failure report on its own receipt once, or
// ends a receipt whose build is over. The next plan pass applies either to
// the jobs waiting on that build. Until then the receipt blocks another
// offer, so a replay cannot record it twice.
func (q *Queue) settlePreparations(w *txn, m *store.Machine, c contract.Checkin) {
	for _, p := range m.Preparations {
		if p.Fault == nil && !p.Ended {
			q.settlePreparation(w, m, p, c)
		}
	}
}

func (q *Queue) settlePreparation(w *txn, m *store.Machine, p *store.Preparation, c contract.Checkin) {
	report := c.Environments[p.Key]
	if p.RAMBytes > 0 {
		if c.Incomplete || c.Ledger != "" && !c.LedgerComplete ||
			c.Environments["preparation/"+p.ID].State == contract.EnvironmentBuilding {
			return
		}
		if p.Recovering {
			if c.BuildCleanup || slices.ContainsFunc(slices.Collect(maps.Values(c.Environments)), func(e contract.EnvironmentPreparation) bool {
				return e.Cause != nil && e.Cause.Code == contract.CauseBuildCleanup
			}) {
				return
			}
		} else if report.PrepareID != p.ID || report.State != contract.EnvironmentReady && report.State != contract.EnvironmentFailed {
			return
		}
	}
	if !m.Inventory.RetainsData(m.InteractiveReserveGB) {
		w.machine(m.ID).SetBuild(p.End())
		return
	}
	if p.Recovering || report.State != contract.EnvironmentFailed || report.PrepareID != p.ID {
		ready := slices.Contains(c.Ready, p.Key)
		if p.Recovering || ready || p.RAMBytes > 0 || m.Leaving || m.Off != "" {
			ended := p.End()
			if ready && report.State == contract.EnvironmentReady && report.PrepareID == p.ID &&
				report.BuildElapsed != nil && *report.BuildElapsed > 0 && *report.BuildElapsed != contract.Unknown &&
				(!p.Recovering || c.Inventory != nil && c.LedgerComplete) &&
				p.Fingerprint != "" && p.Fingerprint == m.Inventory.Fingerprint {
				ended.BuildElapsed, ended.PeakRAM, ended.Platform = *report.BuildElapsed, report.PeakRAM, m.Inventory.Kind
			}
			w.machine(m.ID).SetBuild(ended)
		}
		return
	}
	failure := report.Cause
	if failure == nil {
		ended := p.End()
		if p.RAMBytes > 0 && report.LimitHit == p.RAMBytes {
			ended.LimitHit, ended.Platform = report.LimitHit, m.Inventory.Kind
		}
		w.machine(m.ID).SetBuild(ended)
		return // resource and cache waits carry a receipt but spend no retry
	}
	if report.BuildElapsed != nil && *report.BuildElapsed >= 0 {
		timed := *failure
		seconds := report.BuildElapsed.Seconds()
		timed.BuildSeconds = &seconds
		failure = &timed
	}
	build := q.plan.Build(m.ID, p.Key)
	keep := build != nil && build.Logs
	if !keep {
		failure = failure.WithoutBuildOutput()
	}
	fault := &store.BuildFault{Cause: failure}
	if keep && (failure.Code == contract.CauseEnvironmentBuildFailed || failure.BuildSeconds != nil) {
		fault.Log = fmt.Sprintf("mycelium: environment build failed%s (%s): %s\n", failure.BuildTiming(),
			cmp.Or(failure.DetailCode, failure.Code), failure.Reason)
	}
	if output := c.PreparationLog; keep && output != nil && output.PrepareID == p.ID {
		fault.Log += output.Tail + "\n"
	}
	updated := *p
	updated.Fault = fault
	w.machine(m.ID).SetBuild(&updated)
}

// settleBuilds clears each ended or failed receipt and applies a recorded
// failure to the jobs the last plan had waiting on that build. Spending the
// retries and clearing the receipt share one write, so a replay is harmless.
func (q *Queue) settleBuilds(w *txn) {
	settled := func(p *store.Preparation) bool { return p.Fault != nil || p.Ended }
	for _, id := range slices.Sorted(maps.Keys(q.machines)) {
		done := q.machines[id].rec.Preparations
		if !slices.ContainsFunc(done, settled) {
			continue
		}
		m := w.machine(id)
		m.Preparations = slices.DeleteFunc(slices.Clone(m.Preparations), settled)
		for _, p := range done {
			if settled(p) {
				q.settleBuild(w, id, p)
			}
		}
	}
}

func (q *Queue) settleBuild(w *txn, id string, p *store.Preparation) {
	if p.BuildElapsed > 0 {
		q.machines[id].noteSetUp(p.Key, w.now)
	}
	if p.BuildElapsed > 0 || p.LimitHit > 0 {
		// Retiring the receipt also consumes its observation exactly once.
		o := contract.Observation{Machine: id, At: w.now, Fingerprint: p.Fingerprint,
			BuildRecipe: p.Key, Setup: p.BuildElapsed, Platform: p.Platform, Stopped: p.LimitHit > 0}
		if peak := max(p.PeakRAM, p.LimitHit); peak > 0 {
			o.Peaks = map[string]contract.PoolPeak{"ram": {Bytes: peak, Clean: !o.Stopped}}
		}
		w.obs = append(w.obs, o)
	}
	build := q.plan.Build(id, p.Key)
	if p.Fault == nil || p.Form != nil || build == nil {
		return
	}
	for _, jid := range build.Jobs {
		j := w.jobOr(jid)
		if j == nil || j.State != contract.StateQueued || j.CancelledAt != nil {
			continue
		}
		if !q.policyAllows(j.Spec, id) {
			continue
		}
		// Several jobs can share this build. Check the lane each selected
		// before charging a retry, retaining logs or failing the job.
		if len(j.Spec.ExtensionCheck) == 0 {
			kinds := productionKinds(q.approvals, j.Spec.Project, j.Spec.EffectiveClass(), q.extensionFor(j.Spec))
			if !q.plan.PrewarmTargets[jid].ApprovedBy(kinds) {
				continue
			}
		}
		failure := p.Fault.Cause
		if j.Spec.Logs == "none" {
			failure = failure.WithoutBuildOutput()
		}
		fault := failure.LaunchFaultCode()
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
			w.job(jid).Cause = failure
			w.note(jid, failure.DetailCode+": "+failure.Reason+failure.BuildTiming())
		case failure.PackagesRefused():
			q.refuseEnvironment(w, w.job(jid), id, q.variantsUsing(jid, id, p.Key), failure)
		case failure.Code == contract.CauseEnvironmentBuildFailed:
			if detail := failure.BuildRepairDetail(); detail != "" {
				w.job(jid).Cause = failure
				w.note(jid, detail+failure.BuildTiming())
			} else {
				q.retryEnvironmentBuild(w, w.job(jid), id, p.Key, q.variantsUsing(jid, id, p.Key), failure)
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

// shareBuilds tells a worker which builds under way are now for a job of another
// share than the one they have. An older worker reports none.
func (q *Queue) shareBuilds(c contract.Checkin, reply *contract.CheckinReply) {
	for _, b := range q.plan.Builds[c.Machine] {
		if r := c.Environments[b.Recipe.Key]; b.Lead != "" && r.State == contract.EnvironmentBuilding && r.Share > 0 && r.Share != b.DiskWeight {
			if reply.BuildShares == nil {
				reply.BuildShares = map[string]int{}
			}
			reply.BuildShares[b.Recipe.Key] = b.DiskWeight
		}
	}
}

// A fallback is unnecessary if any builder discounted by this plan has
// returned with the recipe ready or still under way.
func (q *Queue) builderReturned(lost []contract.LostBuilder) bool {
	for _, b := range lost {
		if m := q.machines[b.Machine]; m != nil && !m.lost {
			state := m.environments[b.Key].State
			if state == contract.EnvironmentBuilding || state == contract.EnvironmentReady || slices.Contains(m.ready, b.Key) {
				return true
			}
		}
	}
	return false
}

func buildWait(state contract.EnvironmentPreparation, reserved bool) contract.EnvironmentPreparation {
	if reserved {
		state.RetryRAM = nil
	}
	return state
}

// selectedBuilds lists the plan's builds this worker could begin now, in
// rank order. Resource admission follows in grant order.
func (q *Queue) selectedBuilds(w *txn, m *store.Machine, c contract.Checkin, custodyIncomplete bool) []*contract.Build {
	if !q.currentTransferPlan() || !m.Inventory.RetainsData(m.InteractiveReserveGB) || !c.Prewarm || custodyIncomplete || m.Leaving || m.Off != "" ||
		c.Sample.DiskStale || c.Sample.LauncherPending || c.BuildRAM > 0 {
		return nil
	}
	var builds []*contract.Build
	for _, b := range q.plan.Builds[m.ID] {
		r, state, receipt := b.Recipe, c.Environments[b.Recipe.Key], m.Build(b.Recipe.Key)
		switch {
		case q.builderReturned(b.LostBuilders):
		case r.Key == q.plan.Yields[m.ID]: // a job is waiting for the disk it had
		case b.Lead == "" || slices.Contains(c.Ready, r.Key) || r.PublicPackages && !c.PublicEnvironments:
		case r.UnhashedImage && r.IsolatedImage() && !m.Inventory.UnhashedImages: // an older worker replaced the one it was planned for
		case r.AllPlatformStagingEstimate != 0 && !m.Inventory.SupportsTargetedStaging(): // its size was worked out for a capable worker
		case state.State == contract.EnvironmentBuilding:
		case c.ReserveBuildRAM && receipt == nil && b.RAM == 0 && b.Replaces == "":
		case buildWait(state, c.ReserveBuildRAM).WaitingToRetry(w.now, c.Sample):
		case receipt != nil && (receipt.Fault != nil || receipt.Ended): // the next plan settles it first
		default:
			builds = append(builds, b)
		}
	}
	return builds
}

// canReplace says whether the build b was planned to take over from is still
// under way and still less urgent.
func (q *Queue) canReplace(b *contract.Build, c contract.Checkin) bool {
	tiers := q.recipeTiers()
	tier, ok := tiers[b.Recipe.Key]
	return ok && b.Replaces != "" && slices.Contains(contract.ActiveBuilds(c.Environments), b.Replaces) &&
		contract.ReplaceableBuild(tier, tiers, []string{b.Replaces}) != ""
}

// yields says whether the build a job needs the disk of is still under way,
// and no production job has come to wait for it since.
func (q *Queue) yields(key string, c contract.Checkin) bool {
	return !c.Incomplete && slices.Contains(contract.ActiveBuilds(c.Environments), key) &&
		contract.ReplaceableBuild(contract.JobTier("production", "low"), q.recipeTiers(), []string{key}) != ""
}

// chargeBuilds projects durable offers into the same RAM ledger as jobs.
// The worker can credit only a footprint measured for that exact receipt.
func chargeBuilds(v *contract.MachineView, m *store.Machine) {
	for _, p := range m.Preparations {
		if p.RAMBytes == 0 || p.Ended || p.Fault != nil {
			continue
		}
		r := v.Environments[p.Key]
		b := contract.BuildMemory{Cap: p.RAMBytes}
		if r.PrepareID == p.ID && r.ReservedRAM == p.RAMBytes && r.State == contract.EnvironmentBuilding {
			b.Stopping = r.Stopping
			if !v.Sample.MemoryStale {
				b.Footprint = r.HeldRAM
			}
		}
		if cleanup := v.Environments["preparation/"+p.ID]; cleanup.ReservedRAM > 0 {
			b.Stopping = true
			// Older queues still need the worker's aggregate cleanup report.
			v.BuildRAM -= min(v.BuildRAM, cleanup.ReservedRAM)
		}
		if v.BuildMemory == nil {
			v.BuildMemory = make(map[string]contract.BuildMemory)
		}
		v.BuildMemory[p.Key] = b
	}
}

// offerPreparation binds a receipt to the plan's recipe before the worker
// sees it. A lost reply is sent again with the same ID.
func (q *Queue) offerPreparation(w *txn, m *store.Machine, c contract.Checkin, b *contract.Build, reply *contract.CheckinReply) {
	r := b.Recipe
	reply.PrepareDiskWeight = b.DiskWeight
	// Queue-first upgrades still offer unchanged recipes to older workers.
	// Their failure reports do not identify a request or distinguish resource
	// waits, so only receipt-capable workers can debit the retry budget.
	if !c.PrewarmReceipts {
		reply.PrepareKey, reply.Recipe = r.Key, r
		return
	}
	p := m.Build(r.Key)
	if p == nil {
		p = &store.Preparation{ID: newID(), Key: r.Key}
		if c.ReserveBuildRAM {
			p.RAMBytes = b.RAM
		}
		p.Fingerprint = m.Inventory.Fingerprint
		if c.Sample.HasVolumeLedger() {
			p.DiskBytes = r.BuildDisk(c.BuildStaging)
		}
		rec := w.machine(m.ID)
		// An offer the worker never took up is forgotten once unplanned.
		rec.Preparations = slices.DeleteFunc(slices.Clone(rec.Preparations), func(old *store.Preparation) bool {
			_, reported := c.Environments[old.Key]
			return old.RAMBytes == 0 && !reported && old.Fault == nil && !old.Ended && !old.Recovering && q.plan.Build(m.ID, old.Key) == nil
		})
		rec.SetBuild(p)
	}
	reply.PrepareRAM = p.RAMBytes
	reply.PrepareKey, reply.PrepareID, reply.Recipe, reply.PrepareLogs = r.Key, p.ID, r, b.Logs
}

// builderOpenings names the openings ahead of b's lead. Only those
// constrain its admission.
func (q *Queue) builderOpenings(w *txn, b *contract.Build) []string {
	var heads []string
	for _, id := range q.plan.Ranked {
		if id == b.Lead {
			break
		}
		if j := w.jobOr(id); j != nil && j.Opening != nil && j.State == contract.StateQueued {
			heads = append(heads, id)
		}
	}
	return heads
}
