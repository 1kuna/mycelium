package core

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

// firstSaveGrace bounds a saving job's stop before its first measured save.
const firstSaveGrace = 15 * time.Minute

// Cancel cancels a job by ID or unique prefix. It is idempotent.
func (q *Queue) Cancel(ctx context.Context, id string) (contract.Cancellation, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.local().cancelID(id)
}

func (q decision) cancelID(id string) (contract.Cancellation, error) {
	j, err := q.find(id)
	if err != nil {
		return contract.Cancellation{}, err
	}
	return q.cancelJob(j)
}

// CancelKey cancels the job bound to (project, key), or reserves an unseen
// key as cancelled so a later submit under it never runs.
func (q *Queue) CancelKey(ctx context.Context, project, key string) (contract.Cancellation, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.local().cancelKey(project, key)
}

func (q decision) cancelKey(project, key string) (contract.Cancellation, error) {
	if !keyPattern.MatchString(key) {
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
		err := q.change(func(w *txn) error {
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

// cancelJob records only the first request. A repeat still reports current
// release evidence, even if a worker returned since the last acknowledgement.
func (q decision) cancelJob(j *store.Job) (contract.Cancellation, error) {
	if j.CancelledAt == nil && (!j.State.Terminal() || j.CancelAcked == nil) {
		err := q.change(func(w *txn) error {
			j = w.edit(j)
			q.cancel(w, j, "cancel requested")
			return nil
		})
		if err != nil {
			return contract.Cancellation{}, err
		}
	}
	return q.cancellation(j), nil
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
	q.mu.Lock()
	return q.local().readJob(q.local().pauseJob(id, r))
}

func (q decision) pauseJob(id string, r contract.PauseJobRequest) (*store.Job, error) {
	if strings.TrimSpace(r.Reason) == "" {
		return nil, fieldErr("job_pause_invalid", "reason", "pause requires a reason")
	}
	j, err := q.find(id)
	if err != nil {
		return nil, err
	}
	now := q.clock.Now()
	switch {
	case j.State.Terminal() || j.CancelledAt != nil:
		return nil, apiErr(409, "job_pause_conflict", "only queued jobs can pause")
	case r.Project != "" && r.Project != j.Spec.Project:
		return nil, apiErr(403, "job_project_mismatch", "job belongs to another project")
	case r.Yield && (r.Project == "" || r.IfAttempt == nil):
		return nil, fieldErr("job_pause_invalid", "yield", "yield requires project and if_attempt")
	case r.IfAttempt != nil && *r.IfAttempt != j.Attempt:
		return nil, contract.ErrStale
	case r.Until != nil && !r.Until.After(now):
		return nil, fieldErr("job_pause_invalid", "until", "until must be a future absolute time")
	case j.State != contract.StateQueued && !(r.Yield && (j.State == contract.StateRunning || j.State == contract.StateStopping)):
		return nil, apiErr(409, "job_pause_conflict", "only queued jobs can pause; use --yield to stop a running job")
	case j.State != contract.StateQueued && !j.Spec.Resumable && !r.ConfirmRestart:
		return nil, apiErr(409, "job_yield_confirmation_required", "non-resumable work loses progress; confirm_restart is required")
	}
	pause := contract.JobPause{Reason: r.Reason, Until: r.Until}
	err = q.change(func(w *txn) error {
		j = w.edit(j)
		if j.State == contract.StateQueued {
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

// pause pauses a queued job. A fan-out's pause holds all of its pieces: the
// queued ones pause with it now, and requeue pauses any that return later.
// Its live pieces are in memory; finished ones are never read.
func (q *Queue) pause(w *txn, j *store.Job, p contract.JobPause) {
	q.endStartWait(j, w.now) // the pause takes over; resume moves the deadline on by it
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
	q.mu.Lock()
	return q.local().readJob(q.local().resumeJob(id, r))
}

func (q decision) resumeJob(id string, r contract.ResumeJobRequest) (*store.Job, error) {
	j, err := q.find(id)
	if err != nil {
		return nil, err
	}
	reopen := j.State == contract.StateFailed && j.Diagnostic == "infrastructure_retries_exhausted" && j.Checkpoint != nil && j.CancelledAt == nil
	switch {
	case j.PauseRevision != r.IfRevision:
		return nil, apiErr(409, "job_pause_revision_conflict", "resume requires the current revision")
	case reopen && q.release(j) == "pending":
		return nil, apiErr(409, "job_pause_conflict", "resume requires the failed attempt to release first")
	case !reopen && (j.State != contract.StatePaused || j.Pause == nil || j.Pause.Parent != ""):
		return nil, apiErr(409, "job_pause_revision_conflict", "resume requires a direct pause or a recoverable failed checkpoint; pieces resume with their parent")
	}
	err = q.change(func(w *txn) error {
		j = w.edit(j)
		if reopen {
			j.FinishedAt, j.Diagnostic, j.Reason, j.Losses, j.InfraRetries = nil, "", "", 0, 0
			j.PauseRevision++
			q.requeue(w, j, "reopened")
			return nil
		}
		q.resume(w, j)
		return nil
	})
	return j, err
}

func (q *Queue) resume(w *txn, j *store.Job) {
	if j.PausedAt != nil && j.StartBy != nil && j.Spec.StartBy == nil {
		j.StartBy = tptr(j.StartBy.Add(w.now.Sub(*j.PausedAt))) // paused time never counts
	}
	j.State, j.WaitingSince = contract.StateQueued, w.now
	j.Pause, j.PausedAt, j.NeedsYou, j.Reason = nil, nil, "", ""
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
	if !j.Spec.Resumable {
		return q.window(machine)
	}
	if c := j.Checkpoint; c != nil && c.SaveSeconds > 0 {
		return time.Duration(c.SaveSeconds*float64(time.Second)) + q.window(machine)
	}
	return firstSaveGrace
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
			q.endBuildWaits(w, &q.machines[machine].rec)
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
		w.machine(machine).Leaving = true
		waiting = q.stopMachine(w, machine, "", contract.StopLeave, now)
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

// Leave and maintenance both cover expired offers until settlement. A
// returning worker must see the stop, and a move spends no loss or retry.
func (q *Queue) stopMachine(w *txn, machine, device string, cause contract.StopCause, now bool) bool {
	waiting := false
	for id, a := range q.attempts {
		if a.Machine != machine || a.EndedAt != nil || a.Stop != nil {
			continue
		}
		if device != "" && !slices.Contains(a.Devices, device) {
			continue
		}
		j := w.jobOr(a.Ref.Job)
		if j == nil {
			continue
		}
		if !now && !j.Spec.Resumable {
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
	w.orderStop(a, store.StopOrder{Cause: cause, Save: j.Spec.Resumable, Grace: q.grace(j, a.Machine)})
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
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.machines[r.Machine] == nil {
		return contract.HostState{}, apiErr(404, "machine_unknown", "machine is unknown")
	}
	if r.Action == "reserve" || r.Action == "unreserve" || r.Reservation != nil {
		return q.setReservation(r)
	}
	if r.Action != "" || r.InteractiveReserveGB != 0 {
		return q.setHostProfile(r)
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
		if r.Off && r.Stop {
			q.stopMachine(w, r.Machine, r.Device, contract.StopOff, true)
		}
		return nil
	})
	if err != nil {
		return contract.HostState{}, err
	}
	return q.hostState(r.Machine), nil
}

// Set the claim before the operator yields any lender. Both this change
// and grants commit under q.mu, so there is no gap to race an admission.
func (q *Queue) setReservation(r contract.HostOff) (contract.HostState, error) {
	claim := r.Reservation
	if claim == nil || r.Off || r.Device != "" || r.Stop || r.Reason != "" || r.ExpectedReturn != nil || r.InteractiveReserveGB != 0 {
		return contract.HostState{}, apiErr(400, "host_control_invalid", "reservation changes require only a host, action and reservation")
	}
	err := q.tx(func(w *txn) error {
		current := q.machines[r.Machine].rec.Reservation
		switch r.Action {
		case "reserve":
			if claim.ID != "" || !claim.Active(w.now) {
				return apiErr(400, "reservation_invalid", "provide queued jobs and a future expiry")
			}
			if current.Active(w.now) {
				return apiErr(409, "reservation_conflict", "the host already has a reservation")
			}
			jobs, err := w.reservationJobs(q.machines[r.Machine], claim.Jobs)
			if err != nil {
				return err
			}
			w.machine(r.Machine).Reservation = &contract.Reservation{ID: newID(), Jobs: jobs, Until: claim.Until.UTC()}
		case "unreserve":
			if !current.Active(w.now) || claim.ID != current.ID {
				return apiErr(409, "reservation_conflict", "the reservation is no longer current")
			}
			w.machine(r.Machine).Reservation = nil
		default:
			return apiErr(400, "host_control_invalid", "expected reserve or unreserve")
		}
		w.kick = true
		return nil
	})
	if err != nil {
		return contract.HostState{}, err
	}
	// The previous plan may offer a build that would take the reserved
	// RAM. Let the next plan choose among the currently eligible jobs.
	if q.plan.Prewarm[r.Machine] != nil {
		q.plan.Prewarm = maps.Clone(q.plan.Prewarm)
		delete(q.plan.Prewarm, r.Machine)
	}
	return q.hostState(r.Machine), nil
}

// Resolve from the live set only. A fan-out runs through its pieces, in
// declaration order. No retained job or attempt rows need to be loaded.
func (w *txn) reservationJobs(host *machine, ids []string) ([]string, error) {
	mv := staticMachine(host)
	taken := map[string]bool{}
	for _, m := range w.q.machines {
		if r := m.rec.Reservation; r.Active(w.now) {
			for _, id := range r.Jobs {
				taken[id] = true
			}
		}
	}
	var jobs []string
	for _, id := range ids {
		pieces := []string{id}
		if j := w.q.jobs[id]; j != nil && len(j.Children) > 0 {
			pieces = w.liveChildren(j)
		}
		for _, piece := range pieces {
			j := w.q.jobs[piece]
			if j == nil || j.State != contract.StateQueued || j.CancelledAt != nil {
				return nil, apiErr(409, "reservation_conflict", "use full IDs of queued jobs or sets with all live pieces queued")
			}
			if taken[piece] {
				return nil, apiErr(409, "reservation_conflict", "a job can appear in only one reservation, once")
			}
			view := w.q.jobView(j, nil)
			if !slices.ContainsFunc(view.Variants, func(v contract.Variant) bool {
				_, why := plan.StaticFit(&view, &v, &mv)
				return why == ""
			}) {
				return nil, apiErr(400, "reservation_invalid", "job "+piece+" cannot run on "+mv.ID)
			}
			taken[piece] = true
			jobs = append(jobs, piece)
		}
	}
	return jobs, nil
}

// Retire claims in the same write as the first actual start, including
// starts reported only at exit. A refused launch keeps its place on retry.
func (w *txn) trimReservations() {
	for host, m := range w.q.machines {
		r := m.rec.Reservation
		if !r.Active(w.now) {
			continue
		}
		done := func(id string) bool {
			j, old := w.jobs[id], w.q.jobs[id]
			return old == nil || j != nil && (j.State.Terminal() || j.State == contract.StatePaused || j.CancelledAt != nil || j.Starts > old.Starts)
		}
		if slices.ContainsFunc(r.Jobs, done) {
			next := *r
			next.Jobs = slices.DeleteFunc(slices.Clone(r.Jobs), done)
			if len(next.Jobs) == 0 {
				w.machine(host).Reservation = nil
			} else {
				w.machine(host).Reservation = &next
			}
		}
	}
}

// A drained host has no launch or build outstanding under the old profile.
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
	case "clear_profile":
		if r.InteractiveReserveGB != 0 {
			return contract.HostState{}, apiErr(400, "host_control_invalid", "omit the reserve when removing a profile")
		}
	default:
		return contract.HostState{}, apiErr(400, "host_control_invalid", "expected profile or clear_profile")
	}
	st := q.hostState(r.Machine)
	if st.Off == "" || !st.Quiescent {
		return contract.HostState{}, apiErr(409, "host_not_drained", "take the host off and wait for it to become quiescent")
	}
	if r.Action == "profile" {
		if !m.supportsSharedHost {
			return contract.HostState{}, apiErr(409, "worker_upgrade_required", "the worker must support shared host profiles")
		}
		sample := m.sample.WithInteractiveReserve(r.InteractiveReserveGB)
		if sample.MemoryStale || !slices.ContainsFunc(sample.Pools, func(p contract.Pool) bool {
			return p.Name == "ram" && p.Ceiling() > 0
		}) {
			return contract.HostState{}, apiErr(400, "host_control_invalid", "need a current RAM reading with capacity above the owner peak and reserves")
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
// machine holds no known work or cleanup.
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

// The worker reports elapsed time so queue and worker clocks need not agree.
// Escalate even between check-ins. Only a new report can release the RAM.
func (m *machine) buildCleanupHold(now time.Time) *contract.BuildCleanupHold {
	if m.buildRAM == 0 {
		return nil
	}
	for _, report := range m.environments {
		if report.Cause == nil || report.Cause.Code != contract.CauseBuildCleanup {
			continue
		}
		by := m.lastSeen.Add(5*time.Minute - report.CleanupElapsed)
		hold := &contract.BuildCleanupHold{Cause: *report.Cause, ReservedBytes: m.buildRAM}
		if now.Before(by) {
			hold.Owner, hold.By = contract.OwnerMycelium, &by
		} else {
			hold.Owner = contract.OwnerOperator
			hold.Next = "Drain the host and inspect worker logs for the stalled installer. Confirm cleanup before resuming."
		}
		return hold
	}
	return nil
}

func (q *Queue) hostState(id string) contract.HostState {
	m := q.machines[id]
	s := contract.HostState{Machine: id, InteractiveReserveGB: m.rec.InteractiveReserveGB, Role: m.rec.Inventory.Role, SliceGB: m.rec.Inventory.SliceGB, SliceCores: m.rec.Inventory.SliceCores, Off: m.rec.Off, DevicesOff: m.rec.DevicesOff}
	now := q.clock.Now()
	if m.rec.Reservation.Active(now) {
		s.Reservation = m.rec.Reservation
	}
	s.BuildCleanup = m.buildCleanupHold(now)
	for _, a := range q.attempts {
		if a.Machine == id {
			s.Running = append(s.Running, a.Ref)
		}
	}
	fresh := !m.lastSeen.IsZero() && now.Sub(m.lastSeen) <= m.allowance()
	s.Quiescent = fresh && len(s.Running) == 0 && m.reported == 0 && !m.preparing && !m.custodyIncomplete
	return s
}
