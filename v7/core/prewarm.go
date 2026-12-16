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
// The first receipt for a key fixes the job's cutoff for that key, including
// when the job joins a build already offered to other jobs.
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
	if !w.now.Before(rememberBuildPause(w, j, receipt)) || state.State != contract.EnvironmentBuilding ||
		receipt.ID != state.PrepareID || !w.now.Before(receipt.ProgressUntil) {
		return nil
	}
	return &store.BuildWait{Machine: m.rec.ID, Receipt: receipt.ID}
}

func rememberBuildPause(w *txn, j *store.Job, p *store.Preparation) time.Time {
	if deadline, ok := j.BuildPauseDeadlines[p.Key]; ok {
		return deadline
	}
	j = w.job(j.ID)
	deadlines := maps.Clone(j.BuildPauseDeadlines)
	if deadlines == nil {
		deadlines = make(map[string]time.Time)
	}
	deadlines[p.Key] = p.Deadline
	j.BuildPauseDeadlines = deadlines
	return p.Deadline
}

// recordBuildProgress extends one durable freshness bound, capped by the
// queue's deadline. A report without progress ends it now, so a paused
// start window ends at the plan pass with credit up to this instant.
func (q *Queue) recordBuildProgress(w *txn, m *store.Machine, c contract.Checkin, allowance time.Duration) {
	p := m.Preparation
	if p == nil || p.Fault != nil || p.Ended {
		return
	}
	report := c.Environments[p.Key]
	until := p.ProgressUntil
	if report.State == contract.EnvironmentBuilding && report.PrepareID == p.ID &&
		report.BuildElapsed != nil && *report.BuildElapsed >= 0 && w.now.Before(p.Deadline) &&
		!c.Sample.MemoryStale && !c.Sample.DiskFull() && !m.Leaving && m.Off == "" && !slices.Contains(c.Ready, p.Key) {
		until = w.now.Add(allowance)
		if until.After(p.Deadline) {
			until = p.Deadline
		}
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
	return inv.ProjectNPM && ok && v.AllowsNodeTarget(v.Target.On(lane.Kind)) && (!v.ProjectNPM() || lane.SupportsReadOnlyCache())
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
	if report.State != contract.EnvironmentFailed || report.PrepareID != p.ID {
		if slices.Contains(c.Ready, p.Key) || m.Leaving || m.Off != "" {
			w.machine(m.ID).Preparation = p.End(w.now)
			return true
		}
		return false
	}
	failure := report.Cause
	if failure == nil {
		w.machine(m.ID).Preparation = p.End(w.now)
		return true // resource and cache waits carry a receipt but spend no retry
	}
	fault := &store.BuildFault{Cause: failure}
	if failure.Code == contract.CauseEnvironmentBuildFailed {
		fault.Log = fmt.Sprintf("mycelium: environment build failed (%s): %s\n",
			cmp.Or(failure.DetailCode, failure.Code), failure.Reason)
		if output := c.PreparationLog; output != nil && output.PrepareID == p.ID {
			fault.Log += output.Tail + "\n"
		}
	}
	updated := *p
	updated.Fault = fault
	w.machine(m.ID).Preparation = &updated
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
		if r := q.plan.Prewarm[id]; p.Fault == nil || r == nil || r.Key != p.Key {
			continue
		}
		failure := p.Fault.Cause
		fault := failure.LaunchFaultCode()
		for _, jid := range q.plan.PrewarmJobs[id] {
			j := w.jobOr(jid)
			if j == nil || j.State != contract.StateQueued || j.CancelledAt != nil {
				continue
			}
			switch {
			case fault != "":
				j = w.job(jid)
				j.Cause = failure
				q.finish(w, j, contract.StateFailed, fault, cmp.Or(failure.Reason, causeText(failure))+". Fix and resubmit.")
			case failure.Code == contract.CauseEnvironmentBuildFailed:
				if j.Spec.Logs != "none" {
					w.log(store.LogRow{Job: jid, At: w.now, Text: p.Fault.Log})
				}
				if !failure.BuildDiskReservationGrew() {
					q.retryEnvironmentBuild(w, w.job(jid), id, failure)
				}
			case failure.Code == contract.CauseIsolatedBuildUnavailable:
				w.job(jid).Cause = failure
				w.note(jid, failure.DetailCode+": "+failure.Reason)
			}
		}
	}
}

// Report the exact receipts whose last live claimant has gone away.
// A registration can protect cached files without reserving a builder.
func releasePreparations(c contract.Checkin, reply *contract.CheckinReply, live map[string]string) {
	for key, report := range c.Environments {
		if _, needed := live[key]; needed {
			continue
		}
		if reply.ReleasePreparations == nil {
			reply.ReleasePreparations = make(map[string]string)
		}
		reply.ReleasePreparations[key] = report.PrepareID
	}
}

// selectedPreparation checks the plan's demand and worker eligibility
// before replaying first offers. Resource admission follows in grant order.
func (q *Queue) selectedPreparation(w *txn, m *store.Machine, c contract.Checkin, custodyIncomplete bool, reply *contract.CheckinReply) (string, *contract.PrewarmDemand) {
	r := q.plan.Prewarm[m.ID]
	demand, ok := q.plan.PrewarmDemand[m.ID]
	if !m.Inventory.RetainsData(m.InteractiveReserveGB) || r == nil || !ok || !c.Prewarm || custodyIncomplete || m.Leaving || m.Off != "" ||
		slices.Contains(c.Ready, r.Key) || r.PublicPackages && !c.PublicEnvironments {
		return "", nil
	}
	state := c.Environments[r.Key]
	if state.RetryAt != nil && w.now.Before(*state.RetryAt) {
		return "", nil
	}
	if state.State == contract.EnvironmentBuilding {
		reply.PrepareKey = r.Key
		return r.Key, nil
	}
	if c.Sample.DiskStale || c.Sample.DiskFull() {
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
	if p == nil || p.Key != r.Key || !w.now.Before(p.Deadline) {
		var id string
		if w.custody != nil {
			id = derivedID(w.custody.seed, "preparation", 0)
		} else {
			id = newID()
		}
		p = &store.Preparation{ID: id, Key: r.Key, Deadline: w.now.Add(contract.EnvironmentBuildLimit)}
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
