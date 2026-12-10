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
	if a.Unsent {
		a.Released = true
		q.endAttempt(w, a, contract.OutcomePlanned, contactExpired, nil)
		q.afterRelease(w, a.Ref.Job)
		return
	}
	if j == nil || a.Stop != nil || j.CancelledAt != nil || a.StartedAt != nil && lossExhausted(j) {
		q.endAttempt(w, a, q.stopOutcome(a), contactExpired, nil)
		return
	}
	a.ExpiredAt = tptr(w.now)
	q.requeue(w, w.job(j.ID), "worker contact expired")
}

func (q *Queue) settleExpiry(w *txn, a *store.Attempt) {
	if a.ExpiredAt != nil {
		q.endAttempt(w, a, contract.OutcomeHostFault, contactExpired, nil)
	}
}

// tryRecover can take back an unoffered replacement. Any later start
// offer closes the original in that same write, so an ended attempt can
// never become eligible again, regardless of subsequent retries.
func (q *Queue) tryRecover(w *txn, a *store.Attempt, r contract.AttemptReport, session string) {
	live := r.LiveTree && (r.Phase == contract.PhaseRunning || r.Phase == contract.PhaseFrozen || r.Phase == contract.PhaseSaving)
	if !live && (r.Phase != contract.PhaseExited || r.StartedAt == nil && a.StartedAt == nil) {
		return
	}
	j := w.jobOr(a.Ref.Job)
	if j == nil || j.CancelledAt != nil || j.Pause != nil || a.Stop != nil {
		return
	}
	if j.Attempt != a.Ref.Attempt {
		id := store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})
		if next := w.attemptOr(id); next != nil && next.Executable() {
			if !next.Unsent || next.Stop != nil {
				return
			}
			next = w.attempt(id)
			next.Released = true
			next.EndedAt, next.Outcome = tptr(w.now), contract.OutcomePlanned
		}
	}
	job := w.job(j.ID)
	job.LastGranted = max(job.LastGranted, job.Attempt)
	job.Attempt, job.State, job.Cause = a.Ref.Attempt, contract.StateRunning, nil
	if job.InteractiveTurn != a.Machine {
		job.InteractiveTurn = ""
	}
	recovered := w.attempt(store.AttemptID(a.Ref))
	recovered.Session = session
	recovered.ExpiredAt = nil
	w.note(j.ID, "recovered attempt custody")
}
