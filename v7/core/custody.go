package core

import (
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

const machineLossGrace = contract.MachineLossGrace

var contactExpired = &contract.Cause{Operation: "machine", Class: "lost", Code: "contact_expired"}

func (q *Queue) expireGrant(w *txn, a *store.Attempt) {
	j := w.jobOr(a.Ref.Job)
	if a.Unsent {
		a.Released = true
		q.endAttempt(w, a, contract.OutcomePlanned, contactExpired, nil, nil)
		q.afterRelease(w, a.Ref.Job)
		return
	}
	if j == nil || a.Stop != nil || j.CancelledAt != nil || j.Trial != nil {
		// Settle the current job first, then record expiry so a peer offer
		// can retire the lost machine's inventory even for an ordered stop.
		q.endAttempt(w, a, q.stopOutcome(a), contactExpired, nil, nil)
		a.ExpiredAt = a.EndedAt
		return
	}
	a.ExpiredAt = tptr(w.now)
	j = w.job(j.ID)
	j.CutOff = true
	if m := q.machines[a.Machine]; m != nil && a.StartedAt != nil && a.Expected["ram"] > 0 && a.PeakSamples["ram"] > a.Expected["ram"] {
		j.LostOverRAM = j.LostOverRAM || slices.ContainsFunc(m.rec.Inventory.Devices, func(d contract.Device) bool {
			return d.Unified && slices.Contains(a.Devices, d.ID)
		})
	}
	if j.Checkpoint.Whole() {
		j.CarryTo = ""
		if j.Checkpoint == q.standbySaves[j.ID] {
			j.CarryTo = q.plan.Standby[j.ID] // it has most of this copy
		}
	}
	q.requeue(w, j, "worker contact expired")
}

func (q *Queue) settleExpiry(w *txn, a *store.Attempt) {
	if a.ExpiredAt != nil {
		q.endAttempt(w, a, q.stopOutcome(a), contactExpired, nil, nil)
	}
}

func expiryOverdue(a *store.Attempt, now time.Time) bool {
	return a.ExpiredAt != nil && a.EndedAt == nil && !now.Before(a.ExpiredAt.Add(machineLossGrace))
}

func (q *Queue) settleOverdueExpiry(w *txn, a *store.Attempt) bool {
	if !expiryOverdue(a, w.now) {
		return false
	}
	q.settleExpiry(w, w.attempt(store.AttemptID(a.Ref)))
	return true
}

func recoveryProof(r contract.AttemptReport) bool {
	return r.Phase == contract.PhaseExited || r.LiveTree &&
		(r.Phase == contract.PhaseRunning || r.Phase == contract.PhaseFrozen || r.Phase == contract.PhaseSaving)
}

// tryRecover can take back an unoffered replacement. Any later start
// offer closes the original in that same write, so an ended attempt can
// never become eligible again, regardless of subsequent retries.
func (q *Queue) tryRecover(w *txn, a *store.Attempt, r contract.AttemptReport) {
	if q.settleOverdueExpiry(w, a) || a.Unsent || a.ExpiredAt == nil || a.EndedAt != nil || !recoveryProof(r) {
		return
	}
	j := w.jobOr(a.Ref.Job)
	if j == nil || j.CancelledAt != nil || j.Pause != nil {
		return
	}
	if j.Attempt != a.Ref.Attempt {
		id := store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})
		if next := w.attemptOr(id); next != nil && next.Executable() {
			if !next.Unsent {
				return
			}
			next = w.attempt(id)
			next.Released = true
			next.EndedAt, next.Outcome = tptr(w.now), contract.OutcomePlanned
		}
	}
	job := w.job(j.ID)
	recovered := w.attempt(store.AttemptID(a.Ref))
	job.LastGranted = max(job.LastGranted, job.Attempt)
	job.Attempt, job.State, job.Cause, job.CutOff = a.Ref.Attempt, contract.StateRunning, nil, false
	if a.Stop != nil {
		job.State = contract.StateStopping
		stop := *a.Stop
		stop.At = w.now
		recovered.Stop = &stop
	}
	recovered.ExpiredAt = nil
	w.note(j.ID, "recovered attempt custody")
}
