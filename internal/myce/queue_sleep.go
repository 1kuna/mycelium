package myce

import (
	"context"
	"errors"
)

const workerSleepingReason = "worker going to sleep"

func (q *Queue) acceptWorkerPowerEpoch(m *Machine, old *Machine, c Checkin) error {
	if c.powerEpoch.sleeping() {
		return ErrStale
	}
	epoch := q.s.WorkerPowerEpochs[m.ID]
	if old != nil && old.Session == m.Session {
		if c.powerEpoch == (workerPowerEpoch{}) && epoch.Transition == 0 {
			return nil // A previous-release worker can keep custody before any power transition.
		}
		if c.powerEpoch.before(epoch) {
			return ErrStale
		}
	} else if epoch.sleeping() && old != nil && !(c.Fresh && c.PreviousSession == old.Session) {
		// A lost name alone does not authorize replacing a sleeping session.
		return ErrStale
	}
	if c.powerEpoch == (workerPowerEpoch{}) {
		delete(q.s.WorkerPowerEpochs, m.ID)
	} else if epoch != c.powerEpoch {
		q.setWorkerPowerEpoch(m.ID, c.powerEpoch)
	}
	return nil
}

func (q *Queue) setWorkerPowerEpoch(machine string, epoch workerPowerEpoch) {
	if q.s.WorkerPowerEpochs == nil {
		q.s.WorkerPowerEpochs = map[string]workerPowerEpoch{}
	}
	q.s.WorkerPowerEpochs[machine] = epoch
}

func (q *Queue) workerSleeping(ctx context.Context, notice workerSleepNotice) error {
	if notice.Machine == "" || notice.Session == "" || notice.Epoch.Incarnation == 0 || !notice.Epoch.sleeping() {
		return errors.New("sleep notice requires the machine, session and sleep epoch")
	}
	return q.updateRequest(ctx, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		m := q.s.Machines[notice.Machine]
		if m == nil || m.Session != notice.Session {
			return ErrStale
		}
		epoch := q.s.WorkerPowerEpochs[m.ID]
		if notice.Epoch.before(epoch) {
			return ErrStale
		}
		if notice.Epoch == epoch {
			return nil // A repeated notice has already fenced this session.
		}
		q.setWorkerPowerEpoch(m.ID, notice.Epoch)
		q.touchMachine(m.ID)
		m.Gone, m.Models, m.AdmissionReason = true, nil, workerSleepingReason
		delete(q.unreported, m.ID)
		q.discontinueContactCadence(m.ID)
		q.clearPreemptionPlacements(m.ID, m.Session)

		now := q.clock.Now()
		for _, j := range q.liveJobs() {
			// Earlier quiet detection may have left a recoverable copy on
			// this session. A planned sleep moves from accepted progress.
			for i, c := range j.Copies {
				if c.Machine == m.ID && c.Session == m.Session && c.Recoverable {
					q.touchJob(j.ID)
					j.Copies[i].Recoverable = false
				}
			}
			if j.Machine != m.ID || j.Session != m.Session || (j.State != "running" && j.State != "stopping") {
				continue
			}
			q.touchJob(j.ID)
			if j.State == "running" {
				q.recordHostRun(j, now, true)
			}
			// Logical requeue can happen now. Keep physical custody charged
			// until the old execution acknowledges its own release.
			j.StopAt = &now
			q.retainRelease(j)
			switch {
			case cancelled(j):
				q.finishCancellation(j)
			case wallTimeStopped(j) || wallTimeExpired(j, now):
				q.finishWallTime(j)
			case q.launchCapacityPending(j):
				q.requeueLaunchCapacity(j)
			default:
				q.requeue(j, workerSleepingReason, false)
			}
		}
		for _, call := range q.calls {
			if call.Machine == m.ID && call.Session == m.Session && call.Error == "" {
				call.Error = workerSleepingReason
			}
		}
		for _, slot := range q.s.ModelSlots {
			if slot.Machine == m.ID && slot.Session == m.Session && (slot.State == "loading" || slot.State == "ready") {
				slot.State = "draining"
			}
		}
		return nil
	}, nil)
}
