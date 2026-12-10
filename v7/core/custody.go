package core

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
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
		q.endAttempt(w, a, q.stopOutcome(a), contactExpired, nil)
	}
}

func recoveryProof(r contract.AttemptReport) bool {
	return r.Phase == contract.PhaseExited || r.LiveTree &&
		(r.Phase == contract.PhaseRunning || r.Phase == contract.PhaseFrozen || r.Phase == contract.PhaseSaving)
}

// tryRecover can take back an unoffered replacement. Any later start
// offer closes the original in that same write, so an ended attempt can
// never become eligible again, regardless of subsequent retries.
func (q *Queue) tryRecover(w *txn, a *store.Attempt, r contract.AttemptReport) {
	if a.Unsent || a.ExpiredAt == nil || a.EndedAt != nil || !recoveryProof(r) {
		return
	}
	j := w.jobOr(a.Ref.Job)
	if j == nil || j.CancelledAt != nil || j.Pause != nil {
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
	recovered := w.attempt(store.AttemptID(a.Ref))
	job.LastGranted = max(job.LastGranted, job.Attempt)
	job.Attempt, job.State, job.Cause = a.Ref.Attempt, contract.StateRunning, nil
	if a.Stop != nil {
		job.State = contract.StateStopping
		stop := *a.Stop
		stop.At = w.now
		recovered.Stop = &stop
	}
	if job.InteractiveTurn != a.Machine {
		job.InteractiveTurn = ""
	}
	recovered.ExpiredAt = nil
	w.note(j.ID, "recovered attempt custody")
}

func reimageReport(m *machine, now time.Time) bool {
	return m.rec.Off != "" && !m.lost && !m.lastSeen.IsZero() && now.Sub(m.lastSeen) <= m.allowance() && m.reported == 0
}

func reimageCandidate(m *machine, a *store.Attempt) bool {
	return !a.Unsent && !a.Executable() && a.Session != m.rec.Session
}

// The revision lets an operator name both custody sessions without sharing
// session IDs, which workers use as evidence of succession.
func reimageRevision(m *machine, a *store.Attempt) string {
	h := sha256.New()
	fmt.Fprintf(h, "%q\n%q\n%q\n%q\n", m.rec.ID, m.rec.Session, a.Session, store.AttemptID(a.Ref))
	for _, at := range []*time.Time{a.ExpiredAt, a.EndedAt} {
		if at != nil {
			fmt.Fprint(h, at.UnixNano())
		}
		fmt.Fprintln(h)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// ReleaseHostReservation accepts an operator's exact physical evidence when
// the old ledger was lost. The reservation is fenced and released together.
func (q *Queue) ReleaseHostReservation(ctx context.Context, r contract.HostRelease) (contract.HostState, error) {
	if !r.TreeGone || r.Revision == "" || r.Ref.Job == "" || r.Ref.Attempt < 1 {
		return contract.HostState{}, fieldErr(contract.CodeRequestInvalid, "reimage_release", "name an exact custody revision and verify the old tree is gone after reimaging")
	}
	r.ClearedDevices = slices.Clone(r.ClearedDevices)
	slices.Sort(r.ClearedDevices)
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contract.HostState{}, err
	}
	m := q.machines[r.Machine]
	if m == nil {
		return contract.HostState{}, apiErr(404, contract.CodeMachineUnknown, "machine is unknown")
	}
	id := store.AttemptID(r.Ref)
	if err := q.tx(func(w *txn) error {
		a := w.attemptOr(id)
		if a == nil {
			w.extra = append(w.extra, func(tx *store.Tx) error {
				var stored store.Attempt
				found, err := tx.Get(store.Attempts, id, &stored)
				if err != nil {
					return err
				}
				if found && stored.Machine == r.Machine && stored.ReimageRelease != nil &&
					stored.ReimageRelease.Revision == r.Revision && slices.Equal(stored.ReimageRelease.ClearedDevices, r.ClearedDevices) {
					return nil // replay after a committed release
				}
				return contract.ErrStale
			})
			return nil
		}
		if a.Machine != r.Machine || !reimageCandidate(m, a) || r.Revision != reimageRevision(m, a) {
			return contract.ErrStale
		}
		if !reimageReport(m, w.now) {
			return apiErr(409, "reimage_report_required", "take the host off and wait for a fresh empty custody report from the reimaged worker")
		}
		if !slices.Equal(r.ClearedDevices, slices.Sorted(slices.Values(a.Devices))) {
			return fieldErr(contract.CodeRequestInvalid, "cleared_devices", "verify every device held by this reservation")
		}
		a = w.attempt(id)
		a.ReimageRelease = &r
		q.releaseAttempt(w, a, nil)
		return nil
	}); err != nil {
		return contract.HostState{}, err
	}
	return q.hostState(r.Machine), nil
}
