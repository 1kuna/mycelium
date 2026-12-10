package core

import (
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// A deploy has taken 50 seconds. Leave five of the longest check-in
// periods for the worker to report once the queue is reachable again.
const machineLossGrace = 50*time.Second + 5*idlePeriod

var contactExpired = &contract.Cause{Operation: "machine", Class: "lost", Code: "contact_expired"}

func (q *Queue) expireGrant(w *txn, a *store.Attempt) {
	j := w.jobOr(a.Ref.Job)
	if a.Resident != nil {
		replica := w.attemptOr(store.AttemptID(*a.Resident))
		if replica != nil && replica.StopKind() != "" {
			q.endAttempt(w, a, contract.OutcomePlanned, contactExpired, nil)
			a.ExpiredAt = a.EndedAt
			return
		}
	}
	if a.Unsent {
		a.Released = true
		q.endAttempt(w, a, contract.OutcomePlanned, contactExpired, nil)
		q.afterRelease(w, a.Ref.Job)
		return
	}
	resident := q.isResident(a)
	if j == nil || a.Stop != nil || resident && a.StopKind() != "" ||
		j.CancelledAt != nil || chargedOnLoss(a) && lossExhausted(j) {
		// Settle the current job first, then record expiry so a peer offer
		// can retire the lost machine's inventory even for an ordered stop.
		q.endAttempt(w, a, q.stopOutcome(a, resident), contactExpired, nil)
		a.ExpiredAt = a.EndedAt
		return
	}
	a.ExpiredAt = tptr(w.now)
	q.requeue(w, w.job(j.ID), "worker contact expired")
}

func (q *Queue) settleExpiry(w *txn, a *store.Attempt) {
	if a.ExpiredAt != nil {
		q.endAttempt(w, a, q.stopOutcome(a, q.isResident(a)), contactExpired, nil)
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
	if a.Resident != nil {
		member := j.PipelineMember
		if p := w.view(member.Pipeline); p == nil || pipelineRoom(p, member.Index, w.view) == 0 {
			q.settleExpiry(w, w.attempt(store.AttemptID(a.Ref)))
			return
		}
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
	job.Attempt, job.State, job.Cause = a.Ref.Attempt, contract.StateRunning, nil
	if a.Stop != nil {
		job.State = contract.StateStopping
		if !isReplica(j) {
			stop := *a.Stop
			stop.At = w.now
			recovered.Stop = &stop
		}
	}
	if job.InteractiveTurn != a.Machine {
		job.InteractiveTurn = ""
	}
	recovered.ExpiredAt = nil
	w.note(j.ID, "recovered attempt custody")
}
