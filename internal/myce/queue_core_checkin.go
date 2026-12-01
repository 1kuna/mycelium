//go:build queuecore

package myce

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"time"

	"mycelium/internal/planner"
	core "mycelium/internal/queue"
)

type coreCheckinConfig struct {
	corePlanningConfig
	clock          Clock
	checkpointRoot string
	fileTransport  bool
	bundles        *FileStore
}

func checkinCore(ctx context.Context, writer *core.Queue[coreRecord], config coreCheckinConfig, input Checkin) (Reply, error) {
	hash, err := coreCheckinHash(input)
	if err != nil {
		return Reply{}, err
	}
	c, err := prepareCoreContact(input, config.clock.Now())
	if err != nil {
		return Reply{}, err
	}
	tools, err := prepareCheckinToolInventory(c)
	if err != nil {
		return Reply{}, err
	}
	c.Machine.ToolInventory, c.Machine.toolInventory = nil, nil
	progresses := prepareCoreAttemptProgress(ctx, writer.View(), c)
	reply := queueCheckinReply(config.checkpointRoot, config.fileTransport)
	machine := c.Machine.ID
	plan := writer.CurrentPlan()
	var waitForPlacement bool
	err = writer.Write(ctx, func(tx *coreTx) error {
		old, _ := tx.Get(coreMachineKey(machine))
		if old != nil && old.machine.Session != c.Machine.Session && !old.machine.Gone {
			for id := range tx.MachineJobs(machine) {
				record, _ := tx.Get(coreJobKey(id))
				if coreSessionOwnsCopy(record.job, machine, old.machine.Session) {
					return sharedQueueControlRetry()
				}
			}
		}
		previous, _ := tx.Get(coreReportKey(machine))
		var previousMachine *Machine
		if previous != nil {
			previousMachine = previous.machine
		}
		root, _ := tx.Get(coreRootKey)
		inventory := &Queue{}
		inventory.s.ToolInventories = make(map[string]toolInventoryFence, 1)
		inventory.s.ToolInventories[machine] = root.root.ToolInventories[machine]
		if err := inventory.acceptToolInventory(c, &c.Machine, previousMachine, tools, &reply); err != nil {
			return err
		}
		if fence := inventory.s.ToolInventories[machine]; fence != root.root.ToolInventories[machine] {
			root = tx.Edit(coreRootKey)
			if root.root.ToolInventories == nil {
				root.root.ToolInventories = make(map[string]toolInventoryFence)
			}
			root.root.ToolInventories[machine] = fence
		}
		allowance := coreContactAllowance(old, c, tx.Now())
		changed := previous == nil || previous.reportHash != hash || previous.machine.toolInventory != c.Machine.toolInventory
		if err := acceptCoreContact(tx, c, allowance, allowance, changed); err != nil {
			return err
		}
		current := tx.Edit(coreReportKey(machine))
		current.reportHash = hash
		if changed {
			// Sibling workers and other projects can share the same host
			// pools and fleet caps. Their old allocations need a new plan.
			tx.InvalidateAllPlans()
		}
		cleanup := reconcileCoreCheckin(tx, config, c, progresses, &reply)
		current, _ = tx.Get(coreMachineKey(machine))
		if !coreCanOffer(current.machine) || cleanup || allowance == 0 {
			return nil
		}
		if !plan.CurrentFor(machine, tx.PlanRevision(machine), tx.Now()) {
			waitForPlacement = true
			return nil
		}
		return applyCoreOffers(tx, config, plan, machine, &reply)
	})
	if err != nil {
		return Reply{}, err
	}
	if _, waiting := firstCoreWaiter(writer.View()); waitForPlacement && waiting {
		plan, err = writer.WaitForPlan(ctx, machine, writer.View().PlanRevision(machine))
		if err != nil {
			return Reply{}, err
		}
		err = writer.Write(ctx, func(tx *coreTx) error {
			current, _ := tx.Get(coreMachineKey(machine))
			if current == nil || current.machine.Session != c.Machine.Session {
				return ErrStale
			}
			return applyCoreOffers(tx, config, plan, machine, &reply)
		})
		if err != nil {
			return Reply{}, err
		}
	}
	for i := range reply.Attempts {
		if job := reply.Attempts[i].Job; job != nil {
			out := cloneJob(job)
			out.LedgerEntries = nil
			if err := config.bundles.hydrateJob(&out); err != nil {
				return Reply{}, err
			}
			reply.Attempts[i].Job = &out
		}
	}
	return reply, nil
}

func firstCoreWaiter(view *core.View[coreRecord]) (string, bool) {
	for id := range view.Waiting() {
		return id, true
	}
	return "", false
}

func coreCheckinHash(c Checkin) ([32]byte, error) {
	report, err := json.Marshal([]any{c.Machine, c.ToolInventoryHash, c.ToolInventoryVersion, c.ephemeralRefusal, c.fleetProofIssue})
	return sha256.Sum256(report), err
}

func coreContactAllowance(old *coreRecord, c Checkin, now time.Time) time.Duration {
	if c.period > 0 {
		return 2 * c.period
	}
	if old != nil && old.machine.Session == c.Machine.Session && !old.machine.Gone && !old.contact.Seen.IsZero() {
		return max(old.contact.Allowance, 2*now.Sub(old.contact.Seen))
	}
	return 0
}

func coreSessionOwnsCopy(j *Job, machine, session string) bool {
	if j.Machine == machine && j.Session == session && batchReservesCapacity(j) {
		return true
	}
	for _, copy := range j.Copies {
		if copy.Machine == machine && copy.Session == session && !copy.ReleaseConfirmed {
			return true
		}
	}
	return false
}

func reconcileCoreCheckin(tx *coreTx, config coreCheckinConfig, c Checkin, progresses []attemptProgress, reply *Reply) bool {
	machine, _ := tx.Get(coreMachineKey(c.Machine.ID))
	m := machine.machine
	cleanup := false
	var editor *Queue
	loadEditor := func() *Queue {
		if editor == nil {
			root := tx.Edit(coreRootKey).root
			editor = coreAttemptEditor(tx, root.state, nil, machine)
			editor.root, editor.nasAvailable, editor.detachedRead = config.checkpointRoot, config.nasAvailable, true
		}
		return editor
	}
	seen := make(map[attemptKey]bool, len(c.Attempts))
	for i, report := range c.Attempts {
		key := coreJobKey(report.ID)
		current, _ := tx.Get(key)
		a := AttemptDirective{Execution: report.Execution, Session: report.Session, Stop: true, Kill: true}
		if current != nil {
			before := current.job
			j := tx.Edit(key).job
			editor := loadEditor()
			editor.s.Jobs[j.ID] = j
			a = editor.reconcileAttemptReport(m, &report, progresses[i])
			if j.State != before.State || j.Attempt != before.Attempt || j.ReleaseConfirmed != before.ReleaseConfirmed {
				tx.InvalidateAllPlans()
			}
		}
		reply.Attempts = append(reply.Attempts, a)
		seen[attemptKey{a.ID, a.Attempt, a.Session}] = true
		owned := current != nil && current.job.Machine == m.ID && current.job.Session == a.Session &&
			current.job.Attempt == a.Attempt && current.job.State == "stopping"
		cleanup = cleanup || a.Stop && a.Kill && !owned
	}
	active := len(c.Attempts) != 0
	for _, id := range slices.Sorted(tx.MachineJobs(m.ID)) {
		record, _ := tx.Get(coreJobKey(id))
		j := record.job
		if j.Machine == m.ID && j.Session == m.Session && !j.ReleaseConfirmed {
			active = active || batchReservesCapacity(j)
			if !seen[jobKey(*j)] {
				switch {
				case j.State == "stopping":
					reply.Attempts = append(reply.Attempts, coreAttemptEditor(tx, state{}, nil, machine).stoppingAttemptDirective(j))
				case j.State == "running" && !c.Recovering && !m.Leaving && workerDataFits(j.Spec, m) && sharedInputsFit(j.Spec, m):
					reply.Attempts = append(reply.Attempts, attemptOffer(j))
				}
			}
		}
		for _, copy := range j.Copies {
			key := attemptKey{j.ID, copy.Attempt, copy.Session}
			if copy.Machine == m.ID && copy.Session == m.Session && !copy.ReleaseConfirmed && !seen[key] &&
				(key != jobKey(*j) || !batchReservesCapacity(j)) {
				reply.Attempts = append(reply.Attempts, AttemptDirective{Execution: Execution{ID: j.ID, Attempt: copy.Attempt},
					Session: copy.Session, Stop: true, Kill: true, UserCancel: cancelled(j), MoveReason: copy.MoveReason})
				seen[key] = true
				active = true
			}
		}
	}
	if editor != nil {
		editor.s.Jobs, editor.s.Machines = nil, nil
		tx.Edit(coreRootKey).root.state = editor.s
	}
	if m.Leaving && !active && len(m.Models) == 0 {
		tx.Edit(coreMachineKey(m.ID)).machine.Gone = true
		reply.Leave = true
		tx.InvalidateAllPlans()
	}
	return cleanup
}

func applyCoreOffers(tx *coreTx, config coreCheckinConfig, plan *core.Plan, machine string, reply *Reply) error {
	if !plan.CurrentFor(machine, tx.PlanRevision(machine), tx.Now()) || len(plan.StartsFor(machine)) == 0 {
		return nil
	}
	projection := plan.Inputs.Offers.(coreProjection)
	record, _ := tx.Get(coreMachineKey(machine))
	host := hostID(record.machine)
	hostJobs, hostCap := projection.hostJobs[host], projection.hostCaps[host]
	projectUse := make(map[string]coreProjectUse)
	assigned := false
	err := corePlannedStarts(tx, plan, machine, plan.Inputs.Snapshot, func(current *Job, offer plannerOffer, _ planner.Start) (bool, error) {
		root, _ := tx.Get(coreRootKey)
		project := current.Spec.Project
		use, seen := projectUse[project]
		if !seen {
			use = projection.projects[project]
		}
		if hostCap > 0 && hostJobs >= hostCap || !use.fits(root.root.Policies[project], offer.job, projection.totalGPU) {
			return false, nil
		}
		if offer.prepare {
			if len(reply.EnvironmentPlan) == 0 {
				edit := tx.Edit(coreRootKey).root
				editor := coreAttemptEditor(tx, edit.state, nil, record)
				editor.models, editor.environments = config.models, config.environments
				reply.EnvironmentPlan = editor.issueEnvironmentOffer(editor.jobEnvironmentRoute(offer.job, offer.target))
				editor.s.Jobs, editor.s.Machines = nil, nil
				edit.state = editor.s
			}
			return false, nil
		}
		j := tx.Edit(coreJobKey(current.ID)).job
		selected := cloneJob(offer.job)
		editor := coreAttemptEditor(tx, root.root.state, j, record)
		editor.models, editor.environments = config.models, config.environments
		editor.assignAttemptFacts(j, &selected, offer.target)
		if !j.Spec.Needs.cpuOnly() {
			edit := tx.Edit(coreRootKey).root
			editor.s.DeviceUse = edit.DeviceUse
			editor.recordDeviceUse(offer.target)
			edit.DeviceUse = editor.s.DeviceUse
		}
		editor.appendJobLedger(j, ledgerAttempt(j, "assigned", "scheduled"))
		reply.Attempts = append(reply.Attempts, attemptOffer(j))
		projectUse[project], hostJobs = use.add(j), hostJobs+1
		assigned = true
		return true, nil
	})
	if assigned || len(reply.EnvironmentPlan) != 0 {
		tx.InvalidateAllPlans()
	}
	return err
}

// Only a recoverable legacy attempt can require a NAS progress read.
func prepareCoreAttemptProgress(ctx context.Context, view *core.View[coreRecord], c Checkin) []attemptProgress {
	progresses := make([]attemptProgress, len(c.Attempts))
	for i, report := range c.Attempts {
		if ctx.Err() != nil {
			break
		}
		record, _ := view.Get(coreJobKey(report.ID))
		if record == nil {
			continue
		}
		j := record.job
		if j.FileTransport || !j.Spec.Resumable || j.Attempt == report.Attempt || knownBelowCheckpointFloor(j, report.Progress) {
			continue
		}
		for _, copy := range j.Copies {
			if copy.Recoverable && copy.Attempt == report.Attempt && copy.Machine == c.Machine.ID && copy.Session == report.Session {
				path := attemptCheckpoint(*j)
				progress, err := checkpointProgress(path)
				progresses[i] = attemptProgress{path: path, durable: progress, err: err}
				break
			}
		}
	}
	return progresses
}
