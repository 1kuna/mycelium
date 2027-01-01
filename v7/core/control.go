package core

import (
	"context"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// A repeat must leave even an expired or acknowledged delivery alone.
func checkAttachment(j *store.Job, r contract.AttachNotifyRequest, projectMatches, bound, same bool, now time.Time, retention time.Duration) error {
	if r.Project == "" || !projectMatches {
		return apiErr(403, "job_project_mismatch", "specify the owning project")
	}
	if !contract.ValidReceiverName(r.Target) {
		return fieldErr("completion_target_invalid", "target", "specify a registered receiver name")
	}
	if j.Parent != "" {
		return apiErr(409, "completion_piece", "attach to the parent job")
	}
	if bound {
		if !same {
			return apiErr(409, "completion_target_conflict", "job already has another completion receiver")
		}
		return nil
	}
	if retention <= 0 {
		retention = DefaultFileRetention
	}
	if j.State.Terminal() && (j.FinishedAt == nil || !j.FinishedAt.After(now.Add(-min(retention, contract.WebhookRetention)))) {
		return apiErr(410, contract.CodeResultExpired, "the completion delivery window has expired")
	}
	return nil
}

func supersededCompletion() error {
	return apiErr(409, "completion_superseded", "this job's completion was superseded; attach to the replacement job")
}

func (q *Queue) AttachNotify(ctx context.Context, id string, r contract.AttachNotifyRequest) (string, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	j, err := q.find(id)
	if err != nil {
		return "", err
	}
	if err := checkAttachment(j, r, r.Project == j.Spec.Project, j.Notify != "", j.Notify == r.Target, q.clock.Now(), q.resultRetention()); err != nil {
		return "", err
	}
	if j.Notify == "" {
		cutoff := q.clock.Now().Add(-max(q.resultRetention(), contract.WebhookRetention))
		if err := q.read(func(tx *store.Tx) error {
			replaced, err := tx.CompletionSuperseded(j.ID, cutoff)
			if err != nil {
				return err
			}
			if replaced {
				return supersededCompletion()
			}
			return nil
		}); err != nil {
			return "", err
		}
		if err := q.checkCompletionTarget(j.Spec.Project, r.Target); err != nil {
			return "", err
		}
		if err := q.tx(func(w *txn) error {
			w.edit(j).Notify = r.Target
			return nil
		}); err != nil {
			return "", err
		}
	}
	return contract.CompletionID(j.ID), nil
}

// Cancel cancels a job by ID or unique prefix. It is idempotent.
func (q *Queue) Cancel(ctx context.Context, id string) (contract.Cancellation, error) {
	return q.CancelInProject(ctx, id, "")
}

// CancelInProject checks the project together with the cancellation decision.
// An empty project preserves the legacy ID route.
func (q *Queue) CancelInProject(ctx context.Context, id, project string) (contract.Cancellation, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	j, err := q.find(id)
	if err != nil {
		return contract.Cancellation{}, err
	}
	if project != "" && j.Spec.Project != project {
		return contract.Cancellation{}, apiErr(403, "job_project_mismatch", "specify the owning project")
	}
	return q.cancelJob(j)
}

// CancelKey cancels the job bound to (project, key), or reserves an unseen
// key as cancelled so a later submit under it never runs.
func (q *Queue) CancelKey(ctx context.Context, project, key string) (contract.Cancellation, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.cancelKey(project, key)
}

func (q *Queue) cancelKey(project, key string) (contract.Cancellation, error) {
	if !contract.ValidSubmissionKey(key) {
		return contract.Cancellation{}, &contract.APIError{Status: 400, Code: contract.CodeSubmissionInvalid, Message: "submission key must be 1-128 characters from A-Z, a-z, 0-9, dot, underscore, colon or hyphen"}
	}
	if project == "" {
		return contract.Cancellation{}, fieldErr(contract.CodeRequestInvalid, "project", "project is required")
	}
	sub, j, err := q.submission(project, key)
	if err != nil {
		return contract.Cancellation{}, err
	}
	if j != nil {
		return q.cancelJob(j)
	}
	if sub == nil {
		at := q.clock.Now().UTC()
		sub = &store.Submission{Project: project, Key: key, CancelledAt: &at}
		err := q.tx(func(w *txn) error {
			w.extra = append(w.extra, func(tx *store.Tx) error { return tx.PutSubmission(sub) })
			return nil
		})
		if err != nil {
			return contract.Cancellation{}, err
		}
	}
	return absentCancellation(*sub), nil
}

func absentCancellation(sub store.Submission) contract.Cancellation {
	na := "not_applicable"
	acked := sub.CancelledAt.UTC()
	return contract.Cancellation{Project: sub.Project, SubmissionKey: &sub.Key, State: "absent", WillNotRun: true, Release: &na, AcknowledgedAt: &acked}
}

// cancelJob records only the first request. A repeat still reports current
// release evidence, even if a worker returned since the last acknowledgement.
func (q *Queue) cancelJob(j *store.Job) (contract.Cancellation, error) {
	if firstCancellation(j) {
		err := q.tx(func(w *txn) error {
			j = w.edit(j)
			q.cancel(w, j, cancelRequested)
			return nil
		})
		if err != nil {
			return contract.Cancellation{}, err
		}
	}
	return q.cancellation(j), nil
}

func firstCancellation(j *store.Job) bool {
	return j.CancelledAt == nil && (!j.State.Terminal() || j.CancelAcked == nil)
}

// cancellation is the cancel-ack for a job.
func (q *Queue) cancellation(j *store.Job) contract.Cancellation {
	return cancellationAck(j, q.release(j))
}

func cancellationAck(j *store.Job, release string) contract.Cancellation {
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
	c.Release = &release
	return c
}

// release is "pending" while any attempt of the job (or its pieces) may
// hold a machine, "confirmed" once all are proven released, and
// "not_applicable" when it never ran.
func (q *Queue) release(j *store.Job) string {
	if q.holdsPipelineItem(nil, j) {
		return releaseStatus(true, true)
	}
	for _, id := range j.Children {
		if q.holdsPipelineItem(nil, q.jobs[id]) {
			return releaseStatus(true, true)
		}
	}
	for _, a := range q.attempts {
		if a.Ref.Job == j.ID || a.PipelineParent == j.ID || slices.Contains(j.Children, a.Ref.Job) {
			return releaseStatus(true, true)
		}
	}
	return releaseStatus(false, q.ran(j))
}

func releaseStatus(held, ran bool) string {
	if held {
		return "pending"
	}
	if ran {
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

func (q *Queue) Reprioritize(ctx context.Context, id string, r contract.PriorityRequest) (contract.Job, error) {
	q.mu.Lock()
	return q.readJob(q.reprioritize(id, r))
}

func (q *Queue) reprioritize(id string, r contract.PriorityRequest) (*store.Job, error) {
	j, err := q.find(id)
	if err != nil {
		return nil, err
	}
	if r.Project == "" || r.Project != j.Spec.Project {
		return nil, apiErr(403, "job_project_mismatch", "specify the owning project")
	}
	if j.State.Terminal() || j.CancelledAt != nil || j.Parent != "" {
		return nil, apiErr(409, "job_priority_conflict", "change priority on a live job or its live fan-out parent")
	}
	if err := j.Spec.ValidatePriority(r.Priority); err != nil {
		return nil, err
	}
	if j.Priority == r.Priority {
		return j, nil
	}
	err = q.tx(func(w *txn) error {
		j = w.edit(j)
		w.setPriority(j, r.Priority)
		w.walkPieces(j, priorityChild)
		return nil
	})
	return j, err
}

func (w *txn) setPriority(j *store.Job, level string) {
	j.Priority = level
	j.Opening = nil
	w.note(j.ID, "priority changed to "+level)
}

// Pause pauses a queued job, or with Yield stops a running one through the
// save path and pauses it once its attempt ends.
func (q *Queue) Pause(ctx context.Context, id string, r contract.PauseJobRequest) (contract.Job, error) {
	q.mu.Lock()
	return q.readJob(q.pauseJob(id, r))
}

func (q *Queue) pauseJob(id string, r contract.PauseJobRequest) (*store.Job, error) {
	if strings.TrimSpace(r.Reason) == "" {
		return nil, fieldErr("job_pause_invalid", "reason", "pause requires a reason")
	}
	j, err := q.find(id)
	if err != nil {
		return nil, err
	}
	now := q.clock.Now()
	paused := j.State == contract.StatePaused
	switch {
	case j.State.Terminal() || j.CancelledAt != nil:
		return nil, apiErr(409, "job_pause_conflict", "only queued jobs can pause")
	case r.Project != "" && r.Project != j.Spec.Project:
		return nil, apiErr(403, "job_project_mismatch", "job belongs to another project")
	case r.Yield && (r.Project == "" || r.IfAttempt == nil):
		return nil, fieldErr("job_pause_invalid", "yield", "yield requires project and if_attempt")
	case r.IfAttempt != nil && *r.IfAttempt != j.Attempt:
		return nil, contract.ErrStale
	case paused && j.Pause == nil:
		return nil, apiErr(409, "job_pause_conflict", "this pause requires resolving the job's recorded blocker")
	case j.Pause != nil && j.Pause.Parent == "" && j.Pause.Reason == r.Reason && sameTime(j.Pause.Until, r.Until):
		return j, nil // the original reply may have been lost
	case r.IfRevision != nil && *r.IfRevision != j.PauseRevision:
		return nil, apiErr(409, "job_pause_revision_conflict", "the pause changed; read the job before changing it again")
	case r.Until != nil && !r.Until.After(now):
		return nil, fieldErr("job_pause_invalid", "until", "until must be a future absolute time")
	case !paused && j.State != contract.StateQueued && !(r.Yield && (j.State == contract.StateRunning || j.State == contract.StateStopping)):
		return nil, apiErr(409, "job_pause_conflict", "use --yield to pause a running job")
	case !paused && j.State != contract.StateQueued && !saves(j, q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]) && !r.ConfirmRestart:
		return nil, apiErr(409, "job_yield_confirmation_required", "non-resumable work loses progress; confirm_restart is required")
	}
	pause := contract.JobPause{Reason: r.Reason, Until: r.Until}
	err = q.tx(func(w *txn) error {
		j = w.edit(j)
		if paused || j.State == contract.StateQueued {
			q.pause(w, j, pause)
			return nil
		}
		j.Pause = &pause
		j.PauseRevision++
		a := w.attempt(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}))
		if a != nil && a.Executable() {
			q.stop(w, a, contract.StopPause)
		}
		w.note(j.ID, "yield requested")
		return nil
	})
	return j, err
}

func sameTime(a, b *time.Time) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Equal(*b)
}

// pause starts or updates a pause. Queued pieces inherit the parent's pause
// now, and requeue pauses any that return later.
// Its live pieces are in memory; finished ones are never read.
func (q *Queue) pause(w *txn, j *store.Job, p contract.JobPause) {
	q.endStartWait(j, w.now) // the pause takes over; resume moves the deadline on by it
	j.Opening = nil
	if j.State != contract.StatePaused || j.PausedAt == nil {
		j.PausedAt = tptr(w.now)
	}
	j.State, j.Pause = contract.StatePaused, &p
	j.PauseRevision++
	w.note(j.ID, "paused: "+p.Reason)
	w.walkPieces(j, pauseChild)
}

func (q *Queue) pausePiece(w *txn, j *store.Job, id string) {
	c := w.jobOr(id)
	if c == nil {
		return
	}
	switch c.State {
	case contract.StateQueued:
		q.pause(w, w.job(id), *store.PieceHold(j))
	case contract.StatePaused:
		if c.Pause != nil && c.Pause.Parent == j.ID {
			q.pause(w, w.job(id), *store.PieceHold(j))
		}
	case contract.StateRunning:
		a := w.attemptOr(store.AttemptID(contract.AttemptRef{Job: c.ID, Attempt: c.Attempt}))
		if a != nil && a.Unsent && a.Stop == nil {
			q.stop(w, w.attempt(store.AttemptID(a.Ref)), contract.StopPause)
		}
	}
}

func parentPauseConflict(p contract.JobPause) error {
	return apiErr(409, "job_pause_revision_conflict", "parent "+p.Parent+" holds this piece: "+p.Reason+"; change or resume the parent")
}

// Resume resumes a directly paused job at its current pause revision, or
// reopens a job that failed on infrastructure with a retained checkpoint.
func (q *Queue) Resume(ctx context.Context, id string, r contract.ResumeJobRequest) (contract.Job, error) {
	q.lockForPlan() // it needs every verdict there is
	return q.readJob(q.resumeJob(id, r))
}

func recoverableCheckpoint(j *store.Job) bool {
	return j.State == contract.StateFailed && j.Diagnostic == "infrastructure_retries_exhausted" && j.NewestSave() != nil && !j.NewestSave().Whole() && j.CancelledAt == nil
}

func (q *Queue) resumeJob(id string, r contract.ResumeJobRequest) (*store.Job, error) {
	j, err := q.find(id)
	if err != nil {
		return nil, err
	}
	reopen := recoverableCheckpoint(j)
	switch {
	case j.PauseRevision != r.IfRevision:
		return nil, apiErr(409, "job_pause_revision_conflict", "resume requires the current revision")
	case reopen && q.expired(j):
		return nil, apiErr(410, contract.CodeResultExpired, "the checkpoint retention window has expired; resubmit the job")
	case reopen && q.release(j) == "pending":
		return nil, apiErr(409, "job_pause_conflict", "resume requires the failed attempt to release first")
	case !reopen && (j.State != contract.StatePaused || j.Pause == nil):
		return nil, apiErr(409, "job_pause_revision_conflict", "resume requires a direct pause or a recoverable failed checkpoint")
	case !reopen && j.Pause.Parent != "":
		return nil, parentPauseConflict(*j.Pause)
	}
	err = q.tx(func(w *txn) error {
		j = w.edit(j)
		if reopen {
			if out := q.pieces[j.Parent]; out.done[j.ID] {
				w.pieces[j.Parent] = out.reopen(j)
			}
			j.FinishedAt, j.Diagnostic, j.Reason, j.Losses, j.InfraRetries, j.OutputLosses = nil, "", "", 0, 0, 0
			j.PauseRevision++
			// A refusal drops the saves of live jobs. This one was not.
			if est := q.estimatesAt(w.now); est != nil {
				for form, s := range j.FormSaves {
					if slices.ContainsFunc(s.RebuiltBy, func(r contract.RebuiltBy) bool { return est.Refused(r) != "" }) {
						w.dropFormSave(j, form)
					}
				}
			}
			q.requeue(w, j, "reopened")
			return nil
		}
		q.resume(w, j)
		return nil
	})
	return j, err
}

func (q *Queue) resume(w *txn, j *store.Job) {
	// A piece's own timer or resume only clears its own pause. Convert it
	// to the parent's pause in the same write, keeping the start window frozen.
	if h := store.PieceHold(w.jobOr(j.Parent)); h != nil {
		j.NeedsYou = ""
		q.pause(w, j, *h)
		return
	}
	if j.PausedAt != nil && j.StartBy != nil && j.Spec.StartBy == nil {
		j.StartBy = tptr(j.StartBy.Add(w.now.Sub(*j.PausedAt))) // paused time never counts
	}
	j.State, j.WaitingSince = contract.StateQueued, w.now
	j.Pause, j.PausedAt, j.NeedsYou, j.Reason = nil, nil, "", ""
	j.PauseRevision++
	w.note(j.ID, "resumed")
	w.walkPieces(j, resumeChild)
}

func (q *Queue) resumePiece(w *txn, j *store.Job, id string) {
	if c := w.jobOr(id); c != nil && c.State == contract.StatePaused && c.Pause != nil && c.Pause.Parent == j.ID {
		q.resume(w, w.job(id))
	}
}

// grace is the stop allowance sent to the worker and used to forecast
// release. Exact release still comes from the worker.
func (q *Queue) grace(j *store.Job, a *store.Attempt) time.Duration {
	machine := a.Machine
	if !saves(j, a) {
		return q.window(machine)
	}
	if !j.Spec.Resumable {
		return contract.FirstSaveGrace // it saves its memory now, whatever an earlier save took
	}
	if c := j.NewestSave(); c != nil && c.SaveSeconds > 0 {
		return time.Duration(c.SaveSeconds*float64(time.Second)) + q.window(machine)
	}
	return contract.FirstSaveGrace
}

// saves reports whether stopping a keeps what it has done: the job saves
// itself, or its machine can save it whole.
func saves(j *store.Job, a *store.Attempt) bool {
	return j.Spec.Resumable || a != nil && a.CanMove == contract.MoveProgram
}

// Leave stops new work on a machine at once and moves its running work.
// Without now, non-saving work finishes where it is.
func (q *Queue) Leave(ctx context.Context, machine string, now bool) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.leave(machine, now)
}

func (q *Queue) leave(machine string, now bool) (bool, error) {
	if q.machines[machine] == nil {
		return false, apiErr(404, contract.CodeMachineUnknown, "machine is unknown")
	}
	if q.departed(machine) {
		// Any surviving reservation still belongs to this ID and needs
		// exact release if it ever returns.
		var waived []string
		err := q.tx(func(w *txn) error {
			w.reportFence = machine
			w.extra = append(w.extra, func(tx *store.Tx) (err error) {
				waived, err = tx.DeleteMachine(machine)
				return err
			})
			w.kick = true
			return nil
		})
		if err == nil {
			for _, id := range waived {
				if current := q.attempts[id]; current != nil {
					a := *current
					a.DeletionWaived = true
					q.attempts[id] = &a
				}
			}
			delete(q.machines, machine)
			q.contactMu.Lock()
			delete(q.contacts, machine)
			q.contactMu.Unlock()
		}
		return false, err
	}
	var waiting bool
	err := q.tx(func(w *txn) error {
		m := w.machine(machine)
		m.Leaving = true
		m.RAMFault = store.RAMReadingFault{Reading: m.RAMFault.Reading}
		waiting = q.stopMachine(w, machine, "", contract.StopLeave, now, nil)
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
		if a.Machine == machine && a.EndedAt == nil && (!m.lost || !a.PeerOffered) {
			return false
		}
	}
	return true
}

// Leave and maintenance both cover expired offers until settlement. A
// returning worker must see the stop, and a move spends no loss or retry.
func (q *Queue) stopMachine(w *txn, machine, device string, cause contract.StopCause, now bool, hold *contract.HostHold) bool {
	waiting := false
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		a := q.attempts[id]
		if a.Machine != machine || a.EndedAt != nil || a.Stop != nil {
			continue
		}
		if device != "" && !slices.Contains(a.Devices, device) {
			continue
		}
		j := w.jobOr(a.Ref.Job)
		if j == nil || hold != nil && !hold.Blocks(j.Spec.Project, j.Spec.EffectiveClass()) {
			continue
		}
		// An unsent grant has no worker custody to drain. Maintenance
		// without --stop leaves every already offered attempt alone.
		if !now && !a.Unsent && cause == contract.StopOff {
			continue
		}
		if !now && !a.Unsent && !saves(j, a) {
			waiting = true
			continue
		}
		q.stop(w, w.attempt(id), cause)
	}
	return waiting
}

// stop commits a move-path stop for one attempt.
func (q *Queue) stop(w *txn, a *store.Attempt, cause contract.StopCause) {
	j := w.job(a.Ref.Job)
	w.orderStop(a, store.StopOrder{Cause: cause, Save: saves(j, a), Grace: q.grace(j, a)})
	if a.Unsent {
		q.releaseAttempt(w, a, nil)
		return
	}
	if a.Executable() && !j.State.Terminal() && j.Attempt == a.Ref.Attempt {
		j.State = contract.StateStopping
		w.note(j.ID, "stop: "+string(cause))
	}
}

// SetHostOff turns a machine or one device off or on for maintenance. With
// Stop, current work moves through the move path.
func (q *Queue) SetHostOff(ctx context.Context, r contract.HostOff) (contract.HostState, error) {
	st, err := q.setHostOff(r)
	if h := st.LiftedMaintenance; h != nil {
		log.Printf("queue: %q lifted maintenance %q on %q (device %q), held by %q for %q", r.Owner, h.ID, r.Machine, h.Device, h.Owner, h.Reason)
	}
	return st, err
}

func (q *Queue) setHostOff(r contract.HostOff) (contract.HostState, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.machines[r.Machine] == nil {
		return contract.HostState{}, apiErr(404, "machine_unknown", "machine is unknown")
	}
	if len(r.Owner) > 256 || strings.TrimSpace(r.Owner) != r.Owner {
		return contract.HostState{}, fieldErr("host_control_invalid", "owner", "invalid maintenance owner")
	}
	if r.Hold != nil || r.Lift != "" || r.Yes || r.Action == "hold" || r.Action == "lift" {
		return q.changeHold(r)
	}
	if r.Action != "" || r.InteractiveReserveGB != 0 {
		return q.setHostProfile(r)
	}
	holds := maintenance(&q.machines[r.Machine].rec)
	i := slices.IndexFunc(holds, func(h contract.MaintenanceHold) bool {
		return h.Owner == r.Owner && h.Device == r.Device
	})
	return q.setMaintenance(r, holds, i)
}

// Older queues stored just one reason per scope. Treat each as a separate
// hold so an older request can still manage it without clearing new holds.
func maintenance(m *store.Machine) []contract.MaintenanceHold {
	if len(m.Maintenance) != 0 {
		return m.Maintenance
	}
	var holds []contract.MaintenanceHold
	if m.Off != "" {
		holds = append(holds, contract.MaintenanceHold{ID: "legacy", Reason: m.Off, ExpectedReturn: m.ExpectedReturn})
	}
	for _, device := range slices.Sorted(maps.Keys(m.DevicesOff)) {
		holds = append(holds, contract.MaintenanceHold{ID: "legacy:" + device, Device: device, Reason: m.DevicesOff[device]})
	}
	return holds
}

func (q *Queue) setMaintenance(r contract.HostOff, holds []contract.MaintenanceHold, index int) (contract.HostState, error) {
	if !r.Off && index < 0 {
		return q.hostState(r.Machine), nil
	}
	holds = slices.Clone(holds)
	var lifted *contract.MaintenanceHold
	if r.Off {
		reason := r.Reason
		if reason == "" {
			reason = "maintenance"
		}
		if index < 0 {
			holds = append(holds, contract.MaintenanceHold{ID: newID(), Owner: r.Owner, Device: r.Device, Reason: reason, Since: q.clock.Now(), ExpectedReturn: r.ExpectedReturn})
		} else {
			if !r.Stop && holds[index].Reason == reason && sameTime(holds[index].ExpectedReturn, r.ExpectedReturn) {
				return q.hostState(r.Machine), nil
			}
			holds[index].Reason, holds[index].ExpectedReturn = reason, r.ExpectedReturn
		}
	} else {
		if r.Lift != "" {
			h := holds[index]
			lifted = &h
		}
		holds = slices.Delete(holds, index, index+1)
	}
	err := q.tx(func(w *txn) error {
		m := w.machine(r.Machine)
		m.Maintenance = holds
		m.Off, m.ExpectedReturn, m.DevicesOff = "", nil, nil
		var hostHolds int
		deviceHolds := make(map[string]int)
		for _, h := range holds {
			if h.Device == "" {
				hostHolds++
				if m.Off == "" {
					m.Off, m.ExpectedReturn = h.Reason, h.ExpectedReturn
				}
				continue
			}
			if m.DevicesOff == nil {
				m.DevicesOff = make(map[string]string)
			}
			deviceHolds[h.Device]++
			if m.DevicesOff[h.Device] == "" {
				m.DevicesOff[h.Device] = h.Reason
			}
		}
		// The legacy summary must not look like one specific hold when
		// several apply. Older Mac helpers compare it to their own reason.
		if hostHolds > 0 && len(holds) > 1 {
			m.Off, m.ExpectedReturn = fmt.Sprintf("%d maintenance holds", len(holds)), nil
		}
		for device, count := range deviceHolds {
			if count > 1 {
				m.DevicesOff[device] = fmt.Sprintf("%d maintenance holds", count)
			}
		}
		w.kick = true
		if r.Off {
			if r.Device == "" {
				m.RAMFault = store.RAMReadingFault{Reading: m.RAMFault.Reading}
			}
			q.stopMachine(w, r.Machine, r.Device, contract.StopOff, r.Stop, nil)
		}
		return nil
	})
	if err != nil {
		return contract.HostState{}, err
	}
	st := q.hostState(r.Machine)
	st.MaintenanceReleased = !r.Off && r.Lift == ""
	st.LiftedMaintenance = lifted
	return st, nil
}

func (q *Queue) setHostProfile(r contract.HostOff) (contract.HostState, error) {
	if r.Device != "" || r.Off || r.Stop || r.ExpectedReturn != nil || r.Reason != "" {
		return contract.HostState{}, apiErr(400, "host_control_invalid", "a profile cannot change maintenance")
	}
	m := q.machines[r.Machine]
	switch r.Action {
	case "profile":
		if r.InteractiveReserveGB == 0 || r.InteractiveReserveGB > m.rec.Inventory.RAMBytes>>30 {
			return contract.HostState{}, apiErr(400, "host_control_invalid", "set a positive reserve within the host's RAM")
		}
	case "agents", "clear_agents":
		if r.InteractiveReserveGB != 0 {
			return contract.HostState{}, apiErr(400, "host_control_invalid", "change the reserve separately")
		}
		// A placement preference changes no worker limits or existing grants.
		if err := q.tx(func(w *txn) error { w.machine(r.Machine).AgentHost = r.Action == "agents"; w.kick = true; return nil }); err != nil {
			return contract.HostState{}, err
		}
		return q.hostState(r.Machine), nil
	case "clear_profile":
		if r.InteractiveReserveGB != 0 {
			return contract.HostState{}, apiErr(400, "host_control_invalid", "omit the reserve when removing a profile")
		}
	default:
		return contract.HostState{}, apiErr(400, "host_control_invalid", "unknown host profile action")
	}
	// Switching shared mode changes worker launch and retention behavior.
	// A reserve edit within shared mode only changes admission for future offers.
	if r.Action == "clear_profile" || m.rec.InteractiveReserveGB == 0 {
		st := q.hostState(r.Machine)
		if st.Off == "" || !st.Quiescent {
			return contract.HostState{}, apiErr(409, "host_not_drained", "take the host off and wait for it to become quiescent")
		}
		if len(st.DiskCleanup) > 0 {
			return contract.HostState{}, apiErr(409, "host_not_drained", "clear pending disk cleanup before changing the host's retention profile")
		}
	}
	if r.Action == "profile" {
		if !m.supportsSharedHost {
			return contract.HostState{}, apiErr(409, "worker_upgrade_required", "the worker must support shared host profiles")
		}
		sample := m.sample.WithInteractiveReserve(r.InteractiveReserveGB)
		fresh := !m.lastSeen.IsZero() && q.clock.Now().Sub(m.lastSeen) <= m.allowance()
		if !fresh || sample.MemoryStale || !slices.ContainsFunc(sample.Pools, func(p contract.Pool) bool {
			return p.Name == "ram" && p.Ceiling() > 0
		}) {
			return contract.HostState{}, apiErr(400, "host_control_invalid", "need a current RAM reading with capacity above the reserves")
		}
	}
	if err := q.tx(func(w *txn) error {
		w.machine(r.Machine).InteractiveReserveGB = r.InteractiveReserveGB
		w.kick = true
		return nil
	}); err != nil {
		return contract.HostState{}, err
	}
	return q.hostState(r.Machine), nil
}

// HostState reports maintenance and whether a fresh report shows the
// machine holds no known work or unresolved process custody.
func (q *Queue) HostState(ctx context.Context, machine string) (contract.HostState, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.readHostState(machine)
}

func (q *Queue) readHostState(machine string) (contract.HostState, error) {
	if q.machines[machine] == nil {
		return contract.HostState{}, apiErr(404, "machine_unknown", "machine is unknown")
	}
	return q.hostState(machine), nil
}

// Cleanup remains with the worker until there is a reported stop failure.
// Only a new report can release the RAM.
func (m *machine) buildCleanupHold() *contract.BuildCleanupHold {
	var pending *contract.BuildCleanupHold
	reserved := m.buildRAM
	for _, key := range slices.Sorted(maps.Keys(m.environments)) {
		report := m.environments[key]
		if report.Cause == nil || report.Cause.Code != contract.CauseBuildCleanup {
			continue
		}
		reserved += report.CleanupRAM
		hold := &contract.BuildCleanupHold{Cause: *report.Cause, Owner: contract.OwnerMycelium}
		if report.Cause.DetailCode == contract.BuildCleanupStopFailed {
			hold.Owner = contract.OwnerOperator
			hold.Next = "Drain the host and inspect the failed installer stop in worker logs. Confirm cleanup before resuming."
		}
		if pending == nil || pending.Owner != contract.OwnerOperator && hold.Owner == contract.OwnerOperator {
			pending = hold
		}
	}
	if pending != nil {
		pending.ReservedBytes = reserved
	}
	return pending
}

func (q *Queue) hostState(id string) contract.HostState {
	m := q.machines[id]
	s := contract.HostState{Machine: id, AgentHost: m.rec.AgentHost, InteractiveReserveGB: m.rec.InteractiveReserveGB, Role: m.rec.Inventory.Role, SliceGB: m.rec.Inventory.SliceGB, SliceCores: m.rec.Inventory.SliceCores, Off: m.rec.Off, DevicesOff: m.rec.DevicesOff}
	now := q.clock.Now()
	s.Holds = q.hostHolds[id].Active(now)
	s.Maintenance = maintenance(&m.rec)
	s.BuildCleanup = m.buildCleanupHold()
	for _, key := range slices.Sorted(maps.Keys(q.attempts)) {
		a := q.attempts[key]
		if a.Machine == id {
			s.Running = append(s.Running, a.Ref)
		}
	}
	fresh := !m.lastSeen.IsZero() && now.Sub(m.lastSeen) <= m.allowance()
	if !fresh {
		s.WaitingFor = append(s.WaitingFor, "A fresh worker check-in")
	}
	if len(s.Running) > 0 {
		s.WaitingFor = append(s.WaitingFor, "Running jobs or confirmation that their processes have exited")
	}
	if m.preparing {
		s.WaitingFor = append(s.WaitingFor, "An environment build or its cleanup")
	}
	if m.custodyIncomplete {
		s.WaitingFor = append(s.WaitingFor, "The worker to verify its local job records")
	}
	if m.inFlight {
		s.WaitingFor = append(s.WaitingFor, "The worker to finish its check-in")
	}
	if m.reported > len(m.diskCleanup) {
		s.WaitingFor = append(s.WaitingFor, "The worker to finish reporting or settling attempts")
	}
	s.Quiescent = len(s.WaitingFor) == 0
	s.DiskCleanup = m.diskCleanup
	return s
}

// Keep holds independent of worker inventory. Leave and older queue
// versions can delete or rewrite machine records without losing them.
const hostHoldsSetting = "core.host_holds"

func (w *txn) setHostHolds(id string, active contract.HostHolds) {
	if w.hostHolds == nil {
		w.hostHolds = make(map[string]contract.HostHolds, len(w.q.hostHolds))
		maps.Copy(w.hostHolds, w.q.hostHolds)
		w.extra = append(w.extra, func(tx *store.Tx) error { return tx.Put(store.Settings, hostHoldsSetting, w.hostHolds) })
	}
	if len(active) == 0 {
		delete(w.hostHolds, id)
	} else {
		w.hostHolds[id] = active
	}
	w.kick = true
}

// A first offer, a replay and a resident taking another batch all start
// new work. Already reported attempts and issued leases keep custody.
func (q *Queue) hostOpen(m *store.Machine, s contract.Spec, now time.Time) bool {
	return !m.Leaving && m.Off == "" && q.hostHolds[m.ID].Active(now).Blocking(s.Project, s.EffectiveClass()) == nil
}

// changeHold adds a timed hold or lifts one named hold.
func (q *Queue) changeHold(r contract.HostOff) (contract.HostState, error) {
	invalid := apiErr(400, "host_control_invalid", "use a future --until, a reason and optional project, project/class or */class exceptions, or lift one hold by ID")
	if r.Device != "" || r.ExpectedReturn != nil || r.InteractiveReserveGB != 0 || r.Off || r.Reason != "" {
		return contract.HostState{}, invalid
	}
	lift := r.Action == "lift" && r.Lift != "" && r.Hold == nil && !r.Stop && !r.Yes
	if lift {
		holds := maintenance(&q.machines[r.Machine].rec)
		i := slices.IndexFunc(holds, func(h contract.MaintenanceHold) bool { return h.ID == r.Lift })
		if i >= 0 {
			return q.setMaintenance(r, holds, i)
		}
	}
	err := q.tx(func(w *txn) error {
		active := slices.Clone(q.hostHolds[r.Machine].Active(w.now))
		switch {
		case lift:
			i := slices.IndexFunc(active, func(h contract.HostHold) bool { return h.ID == r.Lift })
			if i < 0 {
				return apiErr(404, "hold_unknown", "no active hold with that ID on this machine")
			}
			active = slices.Delete(active, i, i+1)
		case r.Action == "hold" && r.Lift == "" && r.Hold != nil:
			h := *r.Hold
			if !h.Valid() || !h.Until.After(w.now) || h.ID != "" {
				return invalid
			}
			if h.BlockProduction && !r.Yes {
				return apiErr(409, "production_hold", "this may block a project's only production machine ("+r.Machine+"). Repeat with --yes to block new production work")
			}
			h.ID, h.Until, h.Only = newID(), h.Until.UTC(), slices.Clone(h.Only)
			active = append(active, h)
			slices.SortStableFunc(active, func(a, b contract.HostHold) int { return a.Until.Compare(b.Until) })
			q.stopMachine(w, r.Machine, "", contract.StopOff, r.Stop, &h)
		default:
			return invalid
		}
		w.setHostHolds(r.Machine, active)
		return nil
	})
	if err != nil {
		return contract.HostState{}, err
	}
	return q.hostState(r.Machine), nil
}
