//go:build queuecore

package myce

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"mycelium/internal/planner"
	core "mycelium/internal/queue"
)

type coreCheckinConfig struct {
	corePlanningConfig
	clock            Clock
	checkpointRoot   string
	checkpointShards bool
	fileTransport    bool
	bundles          *FileStore
	nasProgress      *checkpointProgressReader
	liveness         coreLiveness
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
	before := writer.View()
	progresses := prepareCoreAttemptProgress(ctx, before, config, c)
	healthyThrough := coreFleetContactUntil(before)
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
		if !healthyThrough.IsZero() && !tx.Now().Before(healthyThrough) && root.root.NetworkRecoveryAt.IsZero() {
			tx.Edit(coreRootKey).root.NetworkRecoveryAt = tx.Now()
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
	if err := confirmCoreLosses(ctx, writer, config.liveness, config.clock.Now()); err != nil {
		return Reply{}, err
	}
	if err := recordCoreLaunchBaselines(ctx, writer, config, c.Machine.ID, c.Machine.Session); err != nil {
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

// A refusal received before a worker reports after queue restart has no
// baseline. Establish one from the first available committed host facts.
// Concurrent custody or telemetry changes leave the refusal held for retry.
func recordCoreLaunchBaselines(ctx context.Context, writer *core.Queue[coreRecord], config coreCheckinConfig, machine, session string) error {
	view := writer.View()
	type baseline struct {
		id, target, evidence string
	}
	var pending []baseline
	for id := range view.MachineJobs(machine) {
		record, _ := view.Get(coreJobKey(id))
		job := record.job
		if slices.ContainsFunc(job.Copies, func(copy Copy) bool { return !copy.ReleaseConfirmed }) {
			continue
		}
		for target, h := range job.LaunchCapacityWait {
			if h.Machine == machine && h.Session == session && h.Evidence == "" {
				pending = append(pending, baseline{id: id, target: target})
			}
		}
	}
	if len(pending) == 0 {
		return nil
	}
	s, _ := corePlacementInputs(view)
	m := s.Machines[machine]
	if m == nil || m.Session != session || m.Gone {
		return nil
	}
	q := &Queue{s: s, clock: config.clock, memoryEvidence: config.memory, models: config.models, detachedRead: true}
	q.refreshHostMemory()
	m = q.s.Machines[machine]
	for i := range pending {
		p := &pending[i]
		job := s.Jobs[p.id]
		device, _ := strings.CutPrefix(p.target, machine+"/")
		target := m
		if job.Spec.Needs.cpuOnly() {
			target = cpuMachineView(m)
		} else if device != "" {
			target = allocationMachine(m, strings.Split(device, ","))
		}
		if target != nil && targetKey(target) == p.target {
			p.evidence = q.launchCapacityEvidence(job, target)
		}
	}
	return writer.Write(ctx, func(tx *coreTx) error {
		if !tx.UnchangedSince(view.Sequence()) {
			return nil
		}
		for _, p := range pending {
			if p.evidence == "" {
				continue
			}
			j := tx.Edit(coreJobKey(p.id)).job
			h := j.LaunchCapacityWait[p.target]
			h.Evidence = p.evidence
			j.LaunchCapacityWait[p.target] = h
			markCoreJobChange(tx, j)
		}
		return nil
	})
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
			a.UserCancel = cancelled(current.job)
		}
		if current != nil && coreReportHasCustody(current.job, m.ID, report) {
			before := current.job
			state, attempt, released := before.State, before.Attempt, before.ReleaseConfirmed
			j := tx.Edit(key).job
			editor := loadEditor()
			editor.s.Jobs[j.ID] = j
			progress := progresses[i]
			path, event := coreRecoveryProgress(before, c.Machine.ID, report)
			if path != "" && (path != progress.path || event != progress.event) {
				progress = attemptProgress{err: errCoreRecoveryChanged}
			}
			a = editor.reconcileAttemptReport(m, &report, progress)
			if j.State != state || j.Attempt != attempt || j.ReleaseConfirmed != released {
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

func coreReportHasCustody(j *Job, machine string, report AttemptReport) bool {
	if j.Machine == machine && jobKey(*j) == (attemptKey{report.ID, report.Attempt, report.Session}) &&
		(j.State == "running" || j.State == "stopping") {
		return true
	}
	for _, c := range j.Copies {
		if c.Machine == machine && c.Session == report.Session && c.Attempt == report.Attempt && !c.ReleaseConfirmed {
			return true
		}
	}
	return false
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
		var child *Job
		if selected.Spec.childFanOut() {
			if selected.Batch == nil || j.FanOut == nil ||
				j.FanOut.Next+len(selected.Batch.Pieces) > len(j.Spec.FanOut.Pieces) {
				return false, nil
			}
			editor.root, editor.fileCheckpoints = config.checkpointRoot, config.fileTransport
			editor.shards.ready.Store(config.checkpointShards)
			placement := j.PreemptionPlacement
			j.PreemptionPlacement = nil
			child = editor.assignFanOut(&selected, offer.target)
			child.PreemptionPlacement = placement
			j, selected = child, *child
		}
		editor.assignAttemptFacts(j, &selected, offer.target)
		if !j.Spec.Needs.cpuOnly() {
			edit := tx.Edit(coreRootKey).root
			editor.s.DeviceUse = edit.DeviceUse
			editor.recordDeviceUse(offer.target)
			edit.DeviceUse = editor.s.DeviceUse
		}
		editor.appendJobLedger(j, ledgerAttempt(j, "assigned", "scheduled"))
		if child != nil {
			child.preparePlanningIdentities()
			tx.Set(coreJobKey(child.ID), &coreRecord{job: child})
		}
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
func prepareCoreAttemptProgress(ctx context.Context, view *core.View[coreRecord], config coreCheckinConfig, c Checkin) []attemptProgress {
	progresses := make([]attemptProgress, len(c.Attempts))
	for i, report := range c.Attempts {
		if ctx.Err() != nil {
			break
		}
		record, _ := view.Get(coreJobKey(report.ID))
		if record == nil {
			continue
		}
		path, event := coreRecoveryProgress(record.job, c.Machine.ID, report)
		if path == "" {
			continue
		}
		progress := attemptProgress{path: path, event: event}
		if reader := config.nasProgress; reader != nil {
			progress.durable, progress.err = reader.event(config.clock, event, path, func() (int64, error) {
				if reader.scan != nil {
					return reader.scan(path)
				}
				return checkpointProgress(path)
			})
		} else {
			progress.err = errors.New("legacy checkpoint reader unavailable")
		}
		if errors.Is(progress.err, os.ErrNotExist) {
			progress.durable, progress.err = 0, nil
		}
		progresses[i] = progress
	}
	return progresses
}

var errCoreRecoveryChanged = errors.New("checkpoint recovery evidence changed during check-in")

func coreRecoveryProgress(j *Job, machine string, report AttemptReport) (path, event string) {
	if j.FileTransport || !j.Spec.Resumable || j.Attempt == report.Attempt ||
		(j.State != "queued" && j.State != "running" && j.State != "stopping") || knownBelowCheckpointFloor(j, report.Progress) {
		return "", ""
	}
	for _, copy := range j.Copies {
		if copy.Recoverable && copy.Attempt == report.Attempt && copy.Machine == machine && copy.Session == report.Session {
			return attemptCheckpoint(*j), fmt.Sprintf("recovery:%d:%d:%s:%d", j.Attempt, report.Attempt, report.Session, report.Progress)
		}
	}
	return "", ""
}
