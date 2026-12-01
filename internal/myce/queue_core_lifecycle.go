//go:build queuecore

package myce

import (
	"context"
	"errors"
	"fmt"
	"time"

	core "mycelium/internal/queue"
)

type coreLiveness struct {
	restartUntil       time.Time
	workerRestartGrace time.Duration
	lossMinimums       [3]time.Duration
	productionRetries  int
}

func coreFleetContactUntil(view *core.View[coreRecord]) time.Time {
	var until time.Time
	for _, record := range view.Records(core.Machine) {
		m, contact := record.machine, record.contact
		if m.Gone || m.Leaving || contact.ArrivalAllowance <= 0 {
			continue
		}
		until = maxTime(until, contact.Seen.Add(contact.ArrivalAllowance))
	}
	return until
}

// A silence timer can withhold offers. Confirming loss also requires a peer
// that the queue has served, so a storage outage cannot duplicate custody.
// The first accepted report after fleet-wide silence starts a fresh window.
func confirmCoreLosses(ctx context.Context, writer *core.Queue[coreRecord], config coreLiveness, now time.Time) error {
	view := writer.View()
	if !now.Before(coreFleetContactUntil(view)) {
		return nil
	}
	root, _ := view.Get(coreRootKey)
	recovery := root.root.NetworkRecoveryAt
	type loss struct {
		id       string
		evidence contactEvidence
		timeout  time.Duration
	}
	var confirmed []loss
	recoveryPending := false
	for id, record := range view.Records(core.Machine) {
		m, contact := record.machine, record.contact
		if m.Gone {
			continue
		}
		seen := contact.Seen
		recoveryPending = recoveryPending || !m.Leaving && seen.Before(recovery)
		if !m.Suspect || contact.Allowance <= 0 {
			continue
		}
		report, _ := view.Get(coreReportKey(id))
		if (report == nil || report.machine.Session != m.Session) && now.Before(config.restartUntil) {
			continue
		}
		if handover, ok := root.root.WorkerHandovers[id]; ok && handover.Session == m.Session {
			continue
		}
		if notice := root.root.WorkerRestarts[id]; notice.Session == m.Session && now.Before(notice.At.Add(config.workerRestartGrace)) {
			continue
		}
		minimum := time.Duration(-1)
		for jobID := range view.MachineJobs(id) {
			row, _ := view.Get(coreJobKey(jobID))
			j := row.job
			if j.Machine == id && j.Session == m.Session && (j.State == "running" || j.State == "stopping") {
				d := config.lossMinimums[min(2, legacyRank(j.Spec.Priority))]
				if minimum < 0 || d < minimum {
					minimum = d
				}
			}
		}
		if minimum < 0 {
			minimum = config.lossMinimums[2]
		}
		timeout := max(contact.Allowance, contact.ArrivalAllowance, minimum)
		seen = maxTime(seen, recovery)
		if !now.Before(seen.Add(timeout)) {
			confirmed = append(confirmed, loss{id, contact, timeout})
		}
	}
	clearRecovery := !recovery.IsZero() && !recoveryPending
	if len(confirmed) == 0 && !clearRecovery {
		return nil
	}
	return writer.Write(ctx, func(tx *coreTx) error {
		if !tx.UnchangedSince(view.Sequence()) {
			return nil
		}
		if clearRecovery {
			tx.Edit(coreRootKey).root.NetworkRecoveryAt = time.Time{}
		}
		for _, loss := range confirmed {
			reason := fmt.Sprintf("machine quiet for %s", loss.timeout)
			if err := applyCoreWorkerLoss(tx, loss.id, loss.evidence, reason, config.productionRetries); err != nil {
				return err
			}
		}
		return nil
	})
}

// coreAttemptEditor borrows the explicitly supplied machine and private job.
// The caller also owns root if a transition writes a durable root field.
func coreAttemptEditor(tx *coreTx, root state, job *Job, m *coreRecord) *Queue {
	q := &Queue{clock: observationClock{tx.Now()}, s: root}
	q.s.Jobs, q.s.Machines = make(map[string]*Job, 1), make(map[string]*Machine, 1)
	if job != nil {
		q.s.Jobs[job.ID] = job
	}
	if m != nil {
		worker := m.machine
		q.s.Machines[worker.ID] = worker
		q.contacts = map[string]*workerContact{
			worker.ID: {session: worker.Session, processed: m.contact.Seen, processedArrival: m.contact.Seen,
				allowance: m.contact.Allowance, arrivalAllowance: m.contact.ArrivalAllowance},
		}
	}
	return q
}

func leaveCoreWorker(ctx context.Context, writer *core.Queue[coreRecord], id string, immediate bool) (bool, error) {
	var waiting bool
	err := writer.Write(ctx, func(tx *coreTx) error {
		key := coreMachineKey(id)
		record, _ := tx.Get(key)
		if record == nil || record.machine.Gone {
			return errors.New("machine is not in the fleet")
		}
		tx.Edit(key).machine.Leaving = true
		tx.InvalidatePlan(id)
		for jobID := range tx.MachineJobs(id) {
			jobKey := coreJobKey(jobID)
			entry, _ := tx.Get(jobKey)
			j := entry.job
			if j.Machine != id || j.Session != record.machine.Session || j.State != "running" {
				continue
			}
			if !j.Spec.Resumable && !immediate {
				waiting = true
				continue
			}
			j = tx.Edit(jobKey).job
			coreAttemptEditor(tx, state{}, j, record).requestMove(j, moveLeave, "machine leaving")
		}
		return nil
	})
	return waiting && err == nil, err
}

func scheduleCoreContactDeadline(tx *coreTx, key core.Key, record *coreRecord) {
	timer := core.TimerKey{Record: key, Event: "worker_suspect"}
	if record == nil || record.machine.Gone || record.contact.Allowance <= 0 {
		tx.CancelTimer(timer)
		return
	}
	evidence := record.contact
	at := evidence.Seen.Add(max(evidence.Allowance, evidence.ArrivalAllowance))
	tx.Schedule(timer, at, func(tx *coreTx) error {
		current, _ := tx.Get(key)
		if current == nil || current.machine.Gone || current.contact != evidence {
			return nil
		}
		// Expiring wall arrival evidence withholds starts. Loss is applied
		// separately using corroborating continuity and custody evidence.
		tx.Edit(key).machine.Suspect = true
		tx.InvalidatePlan(key.ID)
		return nil
	})
}

// applyCoreWorkerLoss settles only the named session and its indexed jobs.
// The caller establishes confirmed silence and supplies the contact it saw.
func applyCoreWorkerLoss(tx *coreTx, id string, evidence contactEvidence, reason string, productionRetries int) error {
	key := coreMachineKey(id)
	record, _ := tx.Get(key)
	if record == nil || record.machine.Gone || record.contact != evidence {
		return ErrStale
	}
	root := tx.Edit(coreRootKey).root
	m := tx.Edit(key).machine
	m.Gone, m.Suspect, m.Models = true, false, nil
	tx.InvalidateAllPlans()
	for jobID := range tx.MachineJobs(id) {
		jobKey := coreJobKey(jobID)
		entry, _ := tx.Get(jobKey)
		j := entry.job
		if j.Machine != id || j.Session != m.Session || (j.State != "running" && j.State != "stopping") {
			continue
		}
		j = tx.Edit(jobKey).job
		editor := coreAttemptEditor(tx, root.state, j, record)
		editor.productionInfrastructureRetries = productionRetries
		if cancelled(j) {
			editor.finishCancellation(j)
		} else if editor.launchCapacityPending(j) {
			for i := range j.Copies {
				j.Copies[i].Recoverable = false
			}
			editor.retainRelease(j)
		} else {
			if c := currentAttemptCopy(j); c != nil {
				c.Recoverable = j.State == "running"
			}
			if j.State == "running" {
				if reason != queueRestartLossReason {
					editor.recordHostRun(j, m.LastSeen, true)
				}
				j.Losses++
				editor.chargeLoss(j)
			}
			editor.retry(j, reason)
		}
		editor.s.Jobs, editor.s.Machines = nil, nil
		root.state = editor.s
		if terminal(j.State) {
			if err := settleCoreJobRelations(tx, j); err != nil {
				return err
			}
		}
	}
	return nil
}

func scheduleCoreJobDeadlines(tx *coreTx, key core.Key, record *coreRecord) {
	start := core.TimerKey{Record: key, Event: "command_start"}
	giveUp := core.TimerKey{Record: key, Event: "give_up"}
	pause := core.TimerKey{Record: key, Event: "pause"}
	wall := core.TimerKey{Record: key, Event: "wall_time"}
	tx.CancelTimer(start)
	tx.CancelTimer(giveUp)
	tx.CancelTimer(pause)
	tx.CancelTimer(wall)
	if record == nil {
		return
	}
	j := record.job
	if due := coreCommandDeadline(j); due != nil {
		tx.Schedule(start, *due, func(tx *coreTx) error { return expireCoreCommand(tx, key) })
	}
	if coreCanGiveUp(j) && j.Spec.GiveUpAt != nil {
		at := *j.Spec.GiveUpAt
		tx.Schedule(giveUp, at, func(tx *coreTx) error {
			record, _ := tx.Get(key)
			if record == nil || !coreCanGiveUp(record.job) || !expired(record.job.Spec.GiveUpAt, tx.Now()) {
				return nil
			}
			j := tx.Edit(key).job
			now := tx.Now()
			j.State, j.Reason, j.FinishedAt = "failed", "give-up time reached", &now
			markCoreJobChange(tx, j)
			return settleCoreJobRelations(tx, j)
		})
	}
	if j.State == "paused" && j.Pause != nil && j.Pause.Parent == "" && j.Pause.Until != nil {
		revision := j.PauseRevision
		tx.Schedule(pause, *j.Pause.Until, func(tx *coreTx) error {
			row, _ := tx.Get(key)
			if row == nil || row.job.State != "paused" || row.job.Pause == nil || row.job.Pause.Parent != "" ||
				row.job.PauseRevision != revision || !expired(row.job.Pause.Until, tx.Now()) {
				return nil
			}
			root, _ := tx.Get(coreRootKey)
			j := tx.Edit(key).job
			editor := coreAttemptEditor(tx, root.root.state, j, nil)
			editor.resumeJob(j)
			if j.FanOut != nil {
				for _, id := range j.FanOut.Children {
					childKey := coreJobKey(id)
					child, _ := tx.Get(childKey)
					if child != nil && child.job.State == "paused" && child.job.Pause != nil && child.job.Pause.Parent == j.ID {
						child := tx.Edit(childKey).job
						editor.resumeJob(child)
						markCoreJobChange(tx, child)
					}
				}
			}
			markCoreJobChange(tx, j)
			return nil
		})
	}
	if at := wallTimeDeadline(j); at != nil && j.State == "running" && !cancelled(j) {
		execution, machine, session := jobKey(*j), j.Machine, j.Session
		tx.Schedule(wall, *at, func(tx *coreTx) error {
			record, _ := tx.Get(key)
			if record == nil || record.job.State != "running" || cancelled(record.job) ||
				jobKey(*record.job) != execution || record.job.Machine != machine || !wallTimeExpired(record.job, tx.Now()) {
				return nil
			}
			j := tx.Edit(key).job
			m, _ := tx.Get(coreMachineKey(j.Machine))
			coreAttemptEditor(tx, state{}, j, m).stop(j, wallTimeLimit)
			j.ExecutionCause = wallTimeCause()
			if copy := currentAttemptCopy(j); copy != nil && copy.Session == session {
				copy.StopCause, copy.Recoverable = wallTimeLimit, false
			}
			markCoreJobChange(tx, j)
			return nil
		})
	}
}

func coreCommandDeadline(j *Job) *time.Time {
	if terminal(j.State) || cancelled(j) {
		return nil
	}
	if check := j.Spec.ExtensionCheck; check != nil && check.Timeout != "" && j.StartedAt != nil {
		if timeout, err := time.ParseDuration(check.Timeout); err == nil {
			until := j.StartedAt.Add(timeout)
			return &until
		}
	}
	if j.StartedAt == nil || j.State == "queued" {
		return j.Spec.StartBy
	}
	return nil
}

func expireCoreCommand(tx *coreTx, key core.Key) error {
	row, _ := tx.Get(key)
	if row == nil || !expired(coreCommandDeadline(row.job), tx.Now()) {
		return nil
	}
	j := row.job
	m, _ := tx.Get(coreMachineKey(j.Machine))
	root, _ := tx.Get(coreRootKey)
	editor := coreAttemptEditor(tx, root.root.state, j, m)
	if j.FanOut != nil {
		for _, id := range j.FanOut.Children {
			if child, _ := tx.Get(coreJobKey(id)); child != nil {
				editor.s.Jobs[id] = child.job
			}
		}
	}
	executionExpired := j.StartedAt != nil && j.Spec.ExtensionCheck != nil
	if !executionExpired && (!editor.startupPending(j) || j.State == "running" && absoluteStartBy(j) && recordedStartRefusal(j) != "") {
		return nil
	}
	// The timer has no placement scan. The recorded launch refusal and
	// current plan remain the source for route-specific explanations.
	reason := recordedStartRefusal(j)
	if reason == "" {
		reason = "command did not start in time"
	}
	edit := tx.Edit(coreRootKey).root
	editor.s.HostReleases, editor.s.Health = edit.HostReleases, edit.Health
	j = tx.Edit(key).job
	editor.s.Jobs[j.ID] = j
	editor.finishStartDeadline(j, tx.Now(), reason, true, false, executionExpired)
	edit.HostReleases, edit.Health = editor.s.HostReleases, editor.s.Health
	markCoreJobChange(tx, j)
	return settleCoreJobRelations(tx, j)
}

func coreCanGiveUp(j *Job) bool {
	return (j.State == "queued" || j.State == "paused") &&
		!(j.Spec.childFanOut() && j.FanOut != nil && j.FanOut.Next > 0)
}
