package myce

import (
	"log"
	"time"
)

// The ledger binds the refusal to exact attempt custody and persists it in the
// same transaction as the fence decision. A later observation cannot erase it.
func (q *Queue) recordStartRefusal(j *Job, predicate string) {
	if j == nil || j.State != "running" || j.ReleaseConfirmed || cancelled(j) {
		return
	}
	log.Printf("event=start_fence_rejected job=%s attempt=%d predicate=%s", j.ID, j.Attempt, predicate)
	if recordedStartRefusal(j) != predicate {
		q.appendJobLedger(j, ledgerAttempt(j, "start_refused", predicate))
	}
}

// Started authorizes a gate; it does not prove that main executed. After that
// authorization, only a typed refusal and positive exact-attempt no-main proof
// can use the queue's recorded admission decision instead of charging a loss.
func startRefusalBeforeMain(j *Job, r Result) bool {
	if recordedStartRefusal(j) == "" {
		return false
	}
	if j.StartedAt == nil {
		return true // Preserve the existing pre-Started/legacy worker path.
	}
	e := safeExecutionEvidence(r.ExecutionEvidence, r.Attempt)
	return r.Interrupted && r.ExecutionCause != nil && r.ExecutionCause.Class == "admission_changed" &&
		e != nil && e.Main == executionNotStarted
}

// A queue restart can refuse a dial before any execution was possible. Exact
// no-execution proof avoids charging that recovery as lost work. Only the
// existing restart window forgives it: persistent connectivity failures still
// spend normal loss/retry budgets after recovery grace ends.
func (q *Queue) restartControlBeforeExecution(r Result) bool {
	c := r.ExecutionCause
	e := safeExecutionEvidence(r.ExecutionEvidence, r.Attempt)
	return r.Interrupted && c != nil && (c.Operation == "start_authorization" || c.Operation == "start_handoff") &&
		c.Class == "control_unreachable" && e != nil && e.Main == executionNotStarted &&
		e.Sidecars == executionNotStarted && e.EnvironmentPreparation == executionNotStarted &&
		q.inRestartGrace(q.clock.Now())
}

// #1299: the queue's own admission withdrew this attempt before main ran, so
// it is an admission requeue, not an execution start or an interrupted attempt.
// The attempt number stays spent (AdmissionRequeues keeps the high-water mark),
// so stale reports from it are still rejected.
func (q *Queue) requeueStartRefusal(j *Job) {
	q.touchJob(j.ID)
	deadline, caller, assigned := j.Spec.StartBy, absoluteStartBy(j), j.AssignedAt
	attempt, machine, session := j.Attempt, j.Machine, j.Session
	for i := range j.Copies {
		j.Copies[i].Recoverable = false
	}
	q.requeue(j, "requeued: start placement refused ("+recordedStartRefusal(j)+")", false)
	if caller {
		j.Spec.StartBy = refusedStartBy(deadline, assigned, q.clock.Now())
	}
	if !refundStart(j) {
		return // Cancelled or failed by requeue: keep the recorded ending.
	}
	for i := range j.AttemptHistory {
		if h := &j.AttemptHistory[i]; h.Attempt == attempt && h.Machine == machine && h.Session == session {
			admissionRequeueOutcome(h)
		}
	}
}

// refundStart gives back the start of a requeued attempt that the queue's own
// admission took back. It reports whether the job is queued again.
func refundStart(j *Job) bool {
	if j.State != "queued" {
		return false
	}
	if j.Starts > 0 {
		j.Starts--
		j.AdmissionRequeues++
	}
	return true
}

func admissionRequeueOutcome(o *AttemptOutcome) {
	o.Interrupted, o.AdmissionRequeue = false, true
}

// The queue's own admission refused this attempt before main ran, so its
// assignment-to-refusal span must not spend a caller's cutoff. The remainder
// the caller had at assignment becomes relative to the requeue, as a relative
// window renews from requeue. Repeated exact refusals never exhaust it; time
// spent queued afterwards still counts. Never shortens the cutoff.
func refusedStartBy(deadline, assigned *time.Time, now time.Time) *time.Time {
	if deadline == nil || assigned == nil || now.Before(*assigned) {
		return deadline
	}
	restored := now.Add(deadline.Sub(*assigned))
	if !restored.After(*deadline) {
		return deadline
	}
	return &restored
}

func recordedStartRefusal(j *Job) string {
	for i := len(j.LedgerEntries) - 1; i >= 0; i-- {
		e := j.LedgerEntries[i]
		if e.Attempt != j.Attempt || e.Machine != j.Machine || e.Session != j.Session {
			continue // Late releases from older attempts may be interleaved.
		}
		switch e.Kind {
		case "start_refused":
			return e.Reason
		case "assigned", "start_authorized":
			return ""
		}
	}
	return ""
}

// A successful retry of the fence supersedes its refusal. A real failure after
// that permission must still spend the normal loss/retry budget.
func (q *Queue) clearStartRefusal(j *Job) {
	if recordedStartRefusal(j) != "" {
		q.appendJobLedger(j, ledgerAttempt(j, "start_authorized", "start_fence_passed"))
	}
}
