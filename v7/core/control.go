package core

import (
	"context"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Cancel cancels a job by ID or unique prefix. It is idempotent.
func (q *Queue) Cancel(ctx context.Context, id string) (contract.Cancellation, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	j, err := q.find(id)
	if err != nil {
		return contract.Cancellation{}, err
	}
	if err := q.tx(func(w *txn) error { q.cancel(w, w.job(j.ID), "cancel requested"); return nil }); err != nil {
		return contract.Cancellation{}, err
	}
	return q.cancellation(q.lookup(j.ID)), nil
}

// CancelKey cancels the job bound to (project, key), or reserves an unseen
// key as cancelled so a later submit under it never runs.
func (q *Queue) CancelKey(ctx context.Context, project, key string) (contract.Cancellation, error) {
	if !keyPattern.MatchString(key) {
		return contract.Cancellation{}, &contract.APIError{Status: 400, Code: contract.CodeSubmissionInvalid, Message: "submission key must be 1-128 characters from A-Z, a-z, 0-9, dot, underscore, colon or hyphen"}
	}
	if project == "" {
		return contract.Cancellation{}, fieldErr(contract.CodeRequestInvalid, "project", "project is required")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	sub := q.submission(project, key)
	if sub != nil && sub.Job != "" {
		if err := q.tx(func(w *txn) error { q.cancel(w, w.job(sub.Job), "cancel requested"); return nil }); err != nil {
			return contract.Cancellation{}, err
		}
		return q.cancellation(q.lookup(sub.Job)), nil
	}
	at := q.clock.Now().UTC()
	if sub == nil {
		sub = &store.Submission{Project: project, Key: key, CancelledAt: &at}
		err := q.tx(func(w *txn) error {
			w.extra = append(w.extra, func(tx *store.Tx) error { return tx.PutSubmission(sub) })
			return nil
		})
		if err != nil {
			return contract.Cancellation{}, err
		}
	}
	na := "not_applicable"
	acked := sub.CancelledAt.UTC()
	return contract.Cancellation{Project: project, SubmissionKey: &key, State: "absent", WillNotRun: true, Release: &na, AcknowledgedAt: &acked}, nil
}

// cancellation is the cancel-ack for a job.
func (q *Queue) cancellation(j *store.Job) contract.Cancellation {
	id := j.ID
	c := contract.Cancellation{JobID: &id, Project: j.Spec.Project, State: string(j.State), WillNotRun: j.CancelledAt != nil || j.State.Terminal()}
	if j.Spec.SubmissionKey != "" {
		k := j.Spec.SubmissionKey
		c.SubmissionKey = &k
	}
	// r6.77's acknowledged_at: the stored first cancellation time, echoed
	// on retries; for a job that had finished before its first cancel, when
	// that cancel arrived (cancel records it).
	for _, at := range []*time.Time{j.CancelledAt, j.CancelAcked} {
		if at != nil {
			t := at.UTC()
			c.AcknowledgedAt = &t
			break
		}
	}
	r := q.release(j)
	c.Release = &r
	return c
}

// release is "pending" while any attempt of the job (or its pieces) may
// hold a machine, "confirmed" once all are proven released, and
// "not_applicable" when it never ran.
func (q *Queue) release(j *store.Job) string {
	for _, a := range q.attempts {
		if a.Ref.Job == j.ID || slices.Contains(j.Children, a.Ref.Job) {
			return "pending"
		}
	}
	if q.ran(j) {
		return "confirmed"
	}
	return "not_applicable"
}

// ran reports whether a job or any of its pieces ever started, from memory
// and the job's own row: a live fan-out's finished pieces are tallied, its
// live pieces are in memory, and a finished fan-out recorded the answer.
// Caller holds q.mu.
func (q *Queue) ran(j *store.Job) bool {
	if j.Attempt > 0 || j.PiecesRan || q.pieces[j.ID].ran {
		return true
	}
	for _, id := range j.Children {
		if c := q.jobs[id]; c != nil && c.Attempt > 0 {
			return true
		}
	}
	return false
}

// Pause pauses a queued job, or with Yield stops a running one through the
// save path and pauses it once its attempt ends.
func (q *Queue) Pause(ctx context.Context, id string, r contract.PauseJobRequest) (contract.Job, error) {
	return q.replied(q.pauseJob(id, r))
}

func (q *Queue) pauseJob(id string, r contract.PauseJobRequest) (string, error) {
	if strings.TrimSpace(r.Reason) == "" {
		return "", fieldErr("job_pause_invalid", "reason", "pause requires a reason")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	j, err := q.find(id)
	if err != nil {
		return "", err
	}
	now := q.clock.Now()
	switch {
	case j.State.Terminal() || j.CancelledAt != nil:
		return "", apiErr(409, "job_pause_conflict", "only queued jobs can pause")
	case r.Project != "" && r.Project != j.Spec.Project:
		return "", apiErr(403, "job_project_mismatch", "job belongs to another project")
	case r.Yield && (r.Project == "" || r.IfAttempt == nil):
		return "", fieldErr("job_pause_invalid", "yield", "yield requires project and if_attempt")
	case r.IfAttempt != nil && *r.IfAttempt != j.Attempt:
		return "", contract.ErrStale
	case r.Until != nil && !r.Until.After(now):
		return "", fieldErr("job_pause_invalid", "until", "until must be a future absolute time")
	case j.State != contract.StateQueued && !(r.Yield && (j.State == contract.StateRunning || j.State == contract.StateStopping)):
		return "", apiErr(409, "job_pause_conflict", "only queued jobs can pause; use --yield to stop a running job")
	case j.State != contract.StateQueued && !j.Spec.Resumable && !r.ConfirmRestart:
		return "", apiErr(409, "job_yield_confirmation_required", "non-resumable work loses progress; confirm_restart is required")
	}
	pause := contract.JobPause{Reason: r.Reason, Until: r.Until}
	err = q.tx(func(w *txn) error {
		wj := w.job(j.ID)
		if wj.State == contract.StateQueued {
			q.pause(w, wj, pause)
			return nil
		}
		wj.Pause = &pause
		wj.PauseRevision++
		a := w.attempt(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}))
		if a != nil && a.Executable() {
			q.stop(w, a, contract.StopPause)
		}
		w.note(j.ID, "yield requested")
		return nil
	})
	if err != nil {
		return "", err
	}
	return j.ID, nil
}

// pause pauses a queued job. A fan-out's pause holds all of its pieces: the
// queued ones pause with it now, and requeue pauses any that return later.
// Its live pieces are in memory; finished ones are never read.
func (q *Queue) pause(w *txn, j *store.Job, p contract.JobPause) {
	endStartWait(j, w.now) // the pause takes over; resume moves the deadline on by it
	j.State, j.Pause, j.PausedAt = contract.StatePaused, &p, tptr(w.now)
	j.PauseRevision++
	w.note(j.ID, "paused: "+p.Reason)
	for _, id := range w.liveChildren(j) {
		if c := w.jobOr(id); c != nil && c.State == contract.StateQueued {
			q.pause(w, w.job(id), *store.PieceHold(j))
		}
	}
}

// Resume resumes a directly paused job at its current pause revision, or
// reopens a job that failed on infrastructure with a retained checkpoint.
func (q *Queue) Resume(ctx context.Context, id string, r contract.ResumeJobRequest) (contract.Job, error) {
	return q.replied(q.resumeJob(id, r))
}

func (q *Queue) resumeJob(id string, r contract.ResumeJobRequest) (string, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	j, err := q.find(id)
	if err != nil {
		return "", err
	}
	reopen := j.State == contract.StateFailed && j.Diagnostic == "infrastructure_retries_exhausted" && j.Checkpoint != nil && j.CancelledAt == nil
	switch {
	case j.PauseRevision != r.IfRevision:
		return "", apiErr(409, "job_pause_revision_conflict", "resume requires the current revision")
	case reopen && q.release(j) == "pending":
		return "", apiErr(409, "job_pause_conflict", "resume requires the failed attempt to release first")
	case !reopen && (j.State != contract.StatePaused || j.Pause == nil || j.Pause.Parent != ""):
		return "", apiErr(409, "job_pause_revision_conflict", "resume requires a direct pause or a recoverable failed checkpoint; pieces resume with their parent")
	}
	err = q.tx(func(w *txn) error {
		wj := w.job(j.ID)
		if reopen {
			wj.FinishedAt, wj.Diagnostic, wj.Reason, wj.Losses, wj.InfraRetries = nil, "", "", 0, 0
			wj.PauseRevision++
			q.requeue(w, wj, "reopened")
			return nil
		}
		q.resume(w, wj)
		return nil
	})
	if err != nil {
		return "", err
	}
	return j.ID, nil
}

func (q *Queue) resume(w *txn, j *store.Job) {
	if j.PausedAt != nil && j.StartBy != nil && j.Spec.StartBy == nil {
		j.StartBy = tptr(j.StartBy.Add(w.now.Sub(*j.PausedAt))) // paused time never counts
	}
	j.State, j.Pause, j.PausedAt, j.NeedsYou, j.WaitingSince = contract.StateQueued, nil, nil, "", w.now
	j.PauseRevision++
	w.note(j.ID, "resumed")
	for _, id := range w.liveChildren(j) {
		if c := w.jobOr(id); c != nil && c.State == contract.StatePaused && c.Pause != nil && c.Pause.Parent == j.ID {
			q.resume(w, w.job(id))
		}
	}
}

// grace is a stop's bound: the measured save time plus one control window,
// or 15 minutes before the first measured save.
func (q *Queue) grace(j *store.Job, machine string) time.Duration {
	if !j.Spec.Resumable && !isReplica(j) {
		return q.window(machine)
	}
	if c := j.Checkpoint; c != nil && c.SaveSeconds > 0 {
		return time.Duration(c.SaveSeconds*float64(time.Second)) + q.window(machine)
	}
	return contract.FirstSaveWindow
}

// Leave stops new work on a machine at once and moves its running work.
// Without now, non-saving work finishes where it is.
func (q *Queue) Leave(ctx context.Context, machine string, now bool) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.machines[machine] == nil {
		return false, apiErr(404, contract.CodeMachineUnknown, "machine is unknown")
	}
	if q.departed(machine) {
		// Forget the inventory only. Any surviving reservation still
		// belongs to this ID and needs exact release if it ever returns.
		err := q.tx(func(w *txn) error {
			w.extra = append(w.extra, func(tx *store.Tx) error { return tx.Delete(store.Machines, machine) })
			w.kick = true
			return nil
		})
		if err == nil {
			delete(q.machines, machine)
			q.contactMu.Lock()
			delete(q.contacts, machine)
			q.contactMu.Unlock()
		}
		return false, err
	}
	var waiting bool
	err := q.tx(func(w *txn) error {
		waiting = q.leave(w, machine, now)
		return nil
	})
	return waiting, err
}

// departed reports a silent machine with no work left to retry. Caller holds q.mu.
func (q *Queue) departed(machine string) bool {
	m := q.machines[machine]
	if m == nil || !q.machineView(m, q.clock.Now(), nil).Silent {
		return false
	}
	for _, a := range q.attempts {
		if a.Machine == machine && (!m.lost || !a.PeerOffered) {
			return false
		}
	}
	return true
}

func (q *Queue) leave(w *txn, machine string, now bool) bool {
	w.machine(machine).Leaving = true
	waiting := false
	for id, a := range q.attempts {
		if a.Resident != nil || a.Machine != machine || !a.Executable() || a.Stop != nil {
			continue
		}
		j := q.jobs[a.Ref.Job]
		if j == nil {
			continue
		}
		if !j.Spec.Resumable && !isReplica(j) && !now {
			waiting = true
			continue
		}
		q.stop(w, w.attempt(id), contract.StopLeave)
	}
	return waiting
}

// stop commits a move-path stop for one attempt.
func (q *Queue) stop(w *txn, a *store.Attempt, cause contract.StopCause) {
	j := w.job(a.Ref.Job)
	q.orderStop(a, store.StopOrder{Cause: cause, Save: j.Spec.Resumable || isReplica(j), Grace: q.grace(j, a.Machine), At: w.now})
	if a.Unsent {
		q.releaseAttempt(w, a, nil)
		return
	}
	if a.Executable() && !j.State.Terminal() && j.Attempt == a.Ref.Attempt {
		j.State = contract.StateStopping
		w.note(j.ID, "stop: "+string(cause))
	}
}

func (q *Queue) orderStop(a *store.Attempt, order store.StopOrder) {
	if q.isResident(a) {
		at, by := q.residentStopWindow(a)
		switch {
		case order.Cause == contract.StopCancel && a.Stop != nil:
			// Keep the issued stop's timing and requester when cancelling.
			cancel := *a.Stop
			cancel.Cause = contract.StopCancel
			cancel.At, cancel.By = at, by
			order = cancel
		case !by.IsZero():
			if !at.IsZero() {
				order.At = at
			}
			order.By = by
		default:
			order.By = order.At.Add(max(order.Grace, q.window(a.Machine)))
		}
	} else if order.OverdueYield {
		order.By = order.At.Add(max(order.Grace, q.window(a.Machine)))
	} else if a.Stop != nil && a.Stop.OverdueYield {
		// Preserve the waiter's prediction even when an ordinary stop is
		// replaced. The ordinary directive still uses its own timing.
		order.For, order.By, order.OverdueYield = a.Stop.For, a.Stop.By, true
	}
	a.Stop = &order
}

// SetHostOff turns a machine or one device off or on for maintenance. With
// Stop, current work moves through the move path.
func (q *Queue) SetHostOff(ctx context.Context, r contract.HostOff) (contract.HostState, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.machines[r.Machine] == nil {
		return contract.HostState{}, apiErr(404, "machine_unknown", "machine is unknown")
	}
	reason := r.Reason
	if r.Off && reason == "" {
		reason = "maintenance"
	}
	err := q.tx(func(w *txn) error {
		m := w.machine(r.Machine)
		if r.Device == "" {
			m.Off, m.ExpectedReturn = "", nil
			if r.Off {
				m.Off, m.ExpectedReturn = reason, r.ExpectedReturn
			}
		} else {
			off := map[string]string{}
			for k, v := range m.DevicesOff {
				off[k] = v
			}
			delete(off, r.Device)
			if r.Off {
				off[r.Device] = reason
			}
			m.DevicesOff = off
		}
		w.kick = true
		if !r.Off || !r.Stop {
			return nil
		}
		for id, a := range q.attempts {
			if a.Resident == nil && a.Machine == r.Machine && a.EndedAt == nil && a.Stop == nil && (r.Device == "" || containsString(a.Devices, r.Device)) {
				q.stop(w, w.attempt(id), contract.StopOff)
			}
		}
		return nil
	})
	if err != nil {
		return contract.HostState{}, err
	}
	return q.hostState(r.Machine), nil
}

// HostState reports maintenance and whether a fresh report shows the
// machine holds no known work or cleanup.
func (q *Queue) HostState(ctx context.Context, machine string) (contract.HostState, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.machines[machine] == nil {
		return contract.HostState{}, apiErr(404, "machine_unknown", "machine is unknown")
	}
	return q.hostState(machine), nil
}

func (q *Queue) hostState(id string) contract.HostState {
	m := q.machines[id]
	s := contract.HostState{Machine: id, Role: m.rec.Inventory.Role, SliceGB: m.rec.Inventory.SliceGB, SliceCores: m.rec.Inventory.SliceCores, Off: m.rec.Off, DevicesOff: m.rec.DevicesOff}
	now := q.clock.Now()
	for _, a := range q.attempts {
		if a.Machine == id {
			s.Running = append(s.Running, a.Ref)
		}
	}
	fresh := !m.lastSeen.IsZero() && now.Sub(m.lastSeen) <= m.allowance()
	s.Quiescent = fresh && len(s.Running) == 0 && m.reported == 0
	return s
}

func containsString(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
