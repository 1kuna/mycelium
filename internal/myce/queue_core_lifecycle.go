//go:build queuecore

package myce

import (
	"context"
	"errors"

	core "mycelium/internal/queue"
)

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
	}
	return nil
}

func scheduleCoreJobDeadlines(tx *coreTx, key core.Key, record *coreRecord) {
	giveUp := core.TimerKey{Record: key, Event: "give_up"}
	wall := core.TimerKey{Record: key, Event: "wall_time"}
	tx.CancelTimer(giveUp)
	tx.CancelTimer(wall)
	if record == nil {
		return
	}
	j := record.job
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

func coreCanGiveUp(j *Job) bool {
	return (j.State == "queued" || j.State == "paused") &&
		!(j.Spec.childFanOut() && j.FanOut != nil && j.FanOut.Next > 0)
}
