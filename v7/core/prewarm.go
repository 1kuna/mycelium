package core

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

// activeBuildWait joins the selected job to its own recipe's live receipt.
func (q *Queue) activeBuildWait(w *txn, p contract.Plan, j *store.Job) *store.BuildWait {
	state := p.Environments[j.ID]
	m := q.machines[state.Machine]
	r := p.Prewarm[state.Machine]
	if state.State != contract.EnvironmentBuilding || m == nil || r == nil || !slices.Contains(p.PrewarmJobs[state.Machine], j.ID) {
		return nil
	}
	receipt := m.rec.Preparation
	if receipt == nil || receipt.Key != r.Key || receipt.ID != state.PrepareID || !w.now.Before(receipt.ProgressUntil) {
		return nil
	}
	// A job can join a build already offered to other jobs. It inherits
	// that offer's cutoff when this is its first offer for this key.
	if !w.now.Before(rememberBuildPause(w, j, receipt)) {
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
// queue's deadline. A gap ends the old pause before a new report can resume it.
func (q *Queue) recordBuildProgress(w *txn, m *store.Machine, c contract.Checkin, period time.Duration) {
	p := m.Preparation
	if p == nil {
		return
	}
	report := c.Environments[p.Key]
	var until time.Time
	if report.State == contract.EnvironmentBuilding && report.PrepareID == p.ID &&
		report.BuildElapsed != nil && *report.BuildElapsed >= 0 && w.now.Before(p.Deadline) &&
		!c.Sample.MemoryStale && !c.Sample.AtDiskFloor() && !m.Leaving && m.Off == "" && !slices.Contains(c.Ready, p.Key) {
		until = w.now.Add(3 * max(period, busyPeriod))
		if until.After(p.Deadline) {
			until = p.Deadline
		}
	}
	if until.Equal(p.ProgressUntil) {
		return
	}
	if until.IsZero() || w.now.After(p.ProgressUntil) {
		q.endBuildWaits(w, m)
	}
	updated := *p
	updated.ProgressUntil = until
	w.machine(m.ID).Preparation = &updated
}

// Fold in accrued pause time before the receipt or its continuous progress
// interval goes away. Job rows change at these transitions only.
func (q *Queue) endBuildWaits(w *txn, m *store.Machine) {
	p := m.Preparation
	if p == nil || p.ProgressUntil.IsZero() {
		return
	}
	build := store.BuildWait{Machine: m.ID, Receipt: p.ID}
	for id := range q.jobs {
		if j := w.jobOr(id); j != nil && j.StartBuildWait != nil && *j.StartBuildWait == build {
			q.endStartWait(w.job(id), w.now)
		}
	}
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
	var buildLog string
	if failure.Code == contract.CauseEnvironmentBuildFailed {
		buildLog = fmt.Sprintf("mycelium: environment build failed (%s): %s\n",
			cmp.Or(failure.DetailCode, failure.Code), failure.Reason)
		if output := c.PreparationLog; output != nil && output.PrepareID == p.ID {
			buildLog += output.Tail + "\n"
		}
	}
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
			if j.Spec.Logs != "none" {
				// Commit attempt-zero logs and spend the receipt together.
				// A replay cannot duplicate the tail or give it to a later job.
				w.extra = append(w.extra, func(tx *store.Tx) error {
					_, err := tx.Append(store.Logs, store.LogRow{Job: id, At: w.now, Text: buildLog}, id, w.now.UnixNano())
					return err
				})
			}
			if failure.DetailCode != contract.BuildDiagnosticDiskLimit || failure.Class != contract.BuildReservationGrew {
				q.retryEnvironmentBuild(w, w.job(id), m.ID, failure)
			}
		case failure.Code == contract.CauseIsolatedBuildUnavailable:
			w.job(id).Cause = failure
			w.note(id, failure.DetailCode+": "+failure.Reason)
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
	// Keep the incumbent until the replacement clears the live resource
	// checks. An empty key means the offer itself was withdrawn.
	active := contract.OtherPreparation(c.Environments, r.Key)
	reply.PrepareKey = active
	state := c.Environments[r.Key]
	if state.RetryAt != nil && w.now.Before(*state.RetryAt) {
		return
	}
	p := m.Preparation
	if state.State == contract.EnvironmentBuilding {
		reply.PrepareKey = r.Key
		return
	}
	shared := m.InteractiveReserveGB > 0 || m.Inventory.Role == "interactive"
	if c.Sample.AtDiskFloor() || shared && !c.SupportsSharedHost {
		return
	}
	if !shared && !q.preparationRAM(w, m, c.Sample) {
		return
	}
	room := c.Sample.DiskRoom()
	claims := c.Sample.DiskClaims(c.Cached, c.Ready)
	for id := range q.attempts {
		a := w.attemptOr(id)
		if a.Machine == m.ID && a.Live() {
			room = chargeAttemptDisk(room, claims, c.Sample, a)
		}
	}
	mv := contract.MachineView{Inventory: m.Inventory, PublicEnvironments: c.PublicEnvironments,
		Cached: c.Cached, Ready: c.Ready, BuildStaging: c.BuildStaging}
	var jobs []string
	for _, id := range q.plan.PrewarmJobs[m.ID] {
		j := w.jobOr(id)
		if j == nil || j.State != contract.StateQueued || j.CancelledAt != nil {
			continue
		}
		view := diskView(j)
		if slices.ContainsFunc(q.variants[id], func(v contract.Variant) bool {
			v = v.ForInventory(m.Inventory)
			missing := v.MissingBeforeGrant(view.Ephemeral, &mv, c.Ready)
			return missing != nil && missing.Key == r.Key && allowsEnvironment(&m.Inventory, v) &&
				contract.ChargeDisk(room, missing.PreparationDisk(claims.Need(view.DiskBudget(v, &mv)), c.BuildStaging)) >= 0
		}) {
			jobs = append(jobs, id)
		}
	}
	if len(jobs) == 0 {
		return
	}
	if active != "" {
		if slices.ContainsFunc(jobs, func(id string) bool {
			return w.jobOr(id).Spec.Class == "production"
		}) && q.neededKeys(false)[active] != "production" {
			// Yield only. Keep the previous receipt until its builder exits.
			reply.PrepareKey = r.Key
		}
		return
	}
	if c.Sample.FreeCPUs < 1 {
		return
	}
	if shared {
		// Pending starts already own their expected growth, including offers
		// the worker has not yet received. Reserve only what remains.
		var running []contract.RunningAttempt
		for id := range q.attempts {
			a := w.attemptOr(id)
			if a.Machine == m.ID && a.Live() {
				running = append(running, contract.RunningAttempt{Ref: a.Ref, Expected: a.Expected})
			}
		}
		ram := plan.PreparationRAM(c.Sample, running)
		if staged := w.machines[m.ID]; staged != nil {
			m = staged
		}
		if ram == 0 || awaitingRAM(m, c.Sample) {
			return
		}
		reply.PrepareLimits = &contract.PreparationLimits{ReserveBytes: m.InteractiveReserveGB << 30, GrantBytes: ram}
	}
	// Queue-first upgrades still offer unchanged recipes to older workers.
	// Their failure reports do not identify a request or distinguish resource
	// waits, so only receipt-capable workers can debit the retry budget.
	if !c.PrewarmReceipts {
		reply.PrepareKey, reply.Recipe = r.Key, r
		return
	}
	if p == nil || p.Key != r.Key || !w.now.Before(p.Deadline) || !slices.ContainsFunc(p.Jobs, func(id string) bool {
		j := w.jobOr(id)
		return j != nil && j.State == contract.StateQueued && j.CancelledAt == nil
	}) {
		p = &store.Preparation{ID: newID(), Key: r.Key, Jobs: jobs, Deadline: w.now.Add(contract.EnvironmentBuildLimit)}
		w.machine(m.ID).Preparation = p
	}
	for _, id := range jobs {
		j := w.jobOr(id)
		if j.Spec.Class == "production" && j.StartBy != nil && j.Spec.StartBy == nil && j.Starts == 0 {
			rememberBuildPause(w, j, p)
		}
	}
	reply.PrepareKey, reply.PrepareID, reply.Recipe = r.Key, p.ID, r
	reply.PrepareLogs = slices.ContainsFunc(p.Jobs, func(id string) bool {
		j := w.jobOr(id)
		return j != nil && j.State == contract.StateQueued && j.CancelledAt == nil && j.Spec.Logs != "none"
	})
}

// A builder needs positive uncommitted RAM. Recheck the sample that would
// deliver the preparation order, including grants made since the plan.
func (q *Queue) preparationRAM(w *txn, m *store.Machine, s contract.Sample) bool {
	if rec := w.machines[m.ID]; rec != nil {
		m = rec
	}
	if !m.MemoryStopAt.IsZero() && !s.At.After(m.MemoryStopAt) {
		return false
	}
	var builder contract.AttemptRef
	expected := map[contract.AttemptRef]map[string]uint64{builder: {"ram": 1}}
	for id := range q.attempts {
		a := w.attemptOr(id)
		if a.Machine == m.ID && a.Live() {
			expected[a.Ref] = a.Expected
		}
	}
	return s.PoolsRoom(builder, expected, nil)
}
