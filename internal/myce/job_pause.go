package myce

import (
	"context"
	"strings"
	"time"
)

// Pause is queue ownership, never execution or cleanup custody. Revision also
// survives resume so a delayed request cannot release a later pause.
type JobPause struct {
	NativeIsolation            bool                        `json:"native_isolation,omitempty"`
	ModelSnapshotResumeMissing *ModelSnapshotResumeMissing `json:"model_snapshot_resume_missing,omitempty"`
	CheckpointFloor            *CheckpointFloorMissing     `json:"checkpoint_floor_missing,omitempty"`
	// MemoryPressure is retained for saved holds from older releases.
	MemoryPressure bool       `json:"memory_pressure,omitempty"`
	Reason         string     `json:"reason"`
	Until          *time.Time `json:"until,omitempty"`
	Parent         string     `json:"parent,omitempty"`
}

// PauseJobRequest holds queued work or, with yield, stops a running attempt
// through a save. A positive ControlGeneration fences the write for
// automation (see JobControl); IfRevision optionally pins the pause revision.
type PauseJobRequest struct {
	Reason            string     `json:"reason"`
	Until             *time.Time `json:"until,omitempty"`
	Project           string     `json:"project,omitempty"`
	Yield             bool       `json:"yield,omitempty"`
	ConfirmRestart    bool       `json:"confirm_restart,omitempty"`
	IfAttempt         *int       `json:"if_attempt,omitempty"`
	IfRevision        *uint64    `json:"if_revision,omitempty"`
	ControlGeneration uint64     `json:"control_generation,omitempty"`
}

// YieldPause retains owner intent without claiming execution has been released.
// The ordinary maintenance stop and release protocol owns the attempt throughout.
type YieldPause struct {
	Execution
	Pause JobPause `json:"pause"`
}

// ResumeJobRequest names the current pause revision. An unfenced resume
// reads an absent revision as zero; a fenced one must send it.
type ResumeJobRequest struct {
	IfRevision        *uint64 `json:"if_revision"`
	ControlGeneration uint64  `json:"control_generation,omitempty"`
}

// JobControl records the last fenced write. Unfenced and parent-owned
// transitions can advance Job.PauseRevision without forgetting the generation.
type JobControl struct {
	Generation uint64 `json:"generation"`
	Action     string `json:"action"`
	Revision   uint64 `json:"revision"`
}

func (q *Queue) PauseJob(ctx context.Context, id string, request PauseJobRequest) (*Job, error) {
	generation := request.ControlGeneration
	switch {
	case strings.TrimSpace(request.Reason) == "":
		return nil, &HTTPError{Status: 400, Code: "job_pause_invalid", Message: "pause requires a reason"}
	case generation > 0 && (strings.TrimSpace(request.Project) == "" || request.IfAttempt == nil || *request.IfAttempt < 0):
		return nil, fencedPauseInvalid()
	case generation > 0 && (request.Until != nil || request.Yield || request.ConfirmRestart):
		// A replay could not tell a changed deadline or yield from the recorded write.
		return nil, &HTTPError{Status: 400, Code: "job_pause_invalid", Message: "a fenced pause takes no until, yield or confirm_restart"}
	}
	return q.controlJob(ctx, id, generation, func(j *Job) error {
		if request.Project != "" && request.Project != j.Spec.Project {
			return &HTTPError{Status: 403, Code: "job_project_mismatch", Message: "job belongs to another project"}
		}
		if request.Yield && (request.Project == "" || request.IfAttempt == nil) {
			return &HTTPError{Status: 400, Code: "job_pause_invalid", Message: "yield requires project and if_attempt"}
		}
		if request.IfAttempt != nil && *request.IfAttempt != j.Attempt {
			return ErrStale
		}
		if done, err := fencedReplay(j, generation, "pause", func(c JobControl) bool {
			return c.Revision == j.PauseRevision && directJobPause(j) && j.Pause.Reason == request.Reason &&
				(request.IfRevision == nil || *request.IfRevision == c.Revision-1)
		}); done {
			return err
		}
		if request.IfRevision != nil && *request.IfRevision != j.PauseRevision {
			return &HTTPError{Status: 409, Code: "job_pause_revision_conflict", Message: "pause requires the current pause revision"}
		}
		// A fenced pause may replace a direct hold's reason; an owner pause may not.
		if j.State != "queued" && !(generation > 0 && directJobPause(j)) && !(request.Yield && (j.State == "running" || j.State == "stopping" && j.YieldPause != nil)) {
			return &HTTPError{Status: 409, Code: "job_pause_conflict", Message: "only queued jobs can pause; assigned or running attempts cannot be paused"}
		}
		if request.Until != nil && !request.Until.After(q.clock.Now()) {
			return &HTTPError{Status: 400, Code: "job_pause_invalid", Message: "until must be a future absolute time"}
		}
		pause := JobPause{Reason: request.Reason, Until: request.Until}
		if !request.Yield || j.State == "queued" {
			q.pauseJob(j, pause)
		} else {
			if !j.Spec.Resumable && !request.ConfirmRestart {
				return &HTTPError{Status: 409, Code: "job_yield_confirmation_required", Message: "non-resumable work loses progress; confirm_restart is required"}
			}
			q.touchJob(j.ID)
			if pause.Until != nil {
				until := *pause.Until
				pause.Until = &until
			}
			j.YieldPause = &YieldPause{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Pause: pause}
			deadline := q.clock.Now().Add(StopGrace)
			q.maintainHostObligation(HostObligation{Result: resultIdentity(j)}, &deadline)
		}
		if generation > 0 {
			j.Control = &JobControl{Generation: generation, Action: "pause", Revision: j.PauseRevision}
		}
		return nil
	})
}

func (q *Queue) ResumeJob(ctx context.Context, id string, request ResumeJobRequest) (*Job, error) {
	generation, revision := request.ControlGeneration, uint64(0)
	if request.IfRevision != nil {
		revision = *request.IfRevision
	} else if generation > 0 {
		return nil, fencedResumeInvalid()
	}
	return q.controlJob(ctx, id, generation, func(j *Job) error {
		if done, err := fencedReplay(j, generation, "resume", func(c JobControl) bool {
			return c.Revision == j.PauseRevision && revision == c.Revision-1
		}); done {
			return err
		}
		switch {
		case j.PauseRevision != revision:
			return &HTTPError{Status: 409, Code: "job_pause_revision_conflict", Message: "resume requires the current revision"}
		case recoverableFailedCheckpoint(j):
			if q.jobOwnReleasePending(j) {
				return &HTTPError{Status: 409, Code: "job_pause_conflict", Message: "resume requires the failed attempt to release its custody"}
			}
			q.reopenFailedCheckpoint(j)
		case directJobPause(j) && j.Pause.NativeIsolation:
			return &HTTPError{Status: 409, Code: "job_pause_conflict", Message: "native isolation waits for host recovery; the queue resumes the job automatically"}
		case directJobPause(j):
			q.resumeJob(j)
		case generation > 0 && j.State == "queued":
			// Seal the generation without restarting a runnable job's start window.
			q.touchJob(j.ID)
			j.PauseRevision++
		default:
			return &HTTPError{Status: 409, Code: "job_pause_revision_conflict", Message: "resume requires a direct pause or a recoverable failed checkpoint; parent-owned children resume with their parent"}
		}
		if generation > 0 {
			j.Control = &JobControl{Generation: generation, Action: "resume", Revision: j.PauseRevision}
		}
		return nil
	})
}

// fencedReplay settles a generation that was already used. Repeating the
// recorded write succeeds without change, and a resume may reuse its pause's
// generation; anything else at or below the last generation conflicts.
func fencedReplay(j *Job, generation uint64, action string, same func(JobControl) bool) (bool, error) {
	c := j.Control
	switch {
	case generation == 0 || c == nil || generation > c.Generation:
		return false, nil
	case generation == c.Generation && c.Action == action && same(*c):
		return true, nil
	case generation == c.Generation && c.Action == "pause" && action == "resume":
		return false, nil
	default:
		return true, &HTTPError{Status: 409, Code: "job_control_generation_conflict", Message: "control generation has already been used or superseded; read the current job"}
	}
}

func fencedPauseInvalid() *HTTPError {
	return &HTTPError{Status: 400, Code: "job_pause_invalid", Message: "fenced pause requires project, reason, if_attempt and a positive control_generation"}
}

func fencedResumeInvalid() *HTTPError {
	return &HTTPError{Status: 400, Code: "job_resume_invalid", Message: "fenced resume requires if_revision and a positive control_generation"}
}

// controlJob applies one control under the queue lock. Fenced writes name the
// exact job ID; owner commands may use a unique prefix.
func (q *Queue) controlJob(ctx context.Context, id string, generation uint64, change func(*Job) error) (*Job, error) {
	var out *Job
	err := q.updateRequest(ctx, func() error {
		q.maintain()
		j, err := q.findObservationJob(id)
		if generation > 0 {
			if j = q.s.Jobs[id]; j == nil {
				return &HTTPError{Status: 404, Code: "job_unknown", Message: "job is unknown; use its exact ID", JobID: id}
			}
			if cancelled(j) {
				return &HTTPError{Status: 409, Code: "job_control_cancelled", Message: "cancellation excludes further job controls"}
			}
		} else if err != nil {
			return err
		}
		if err := change(j); err != nil {
			return err
		}
		q.settleMaintenance()
		copy := cloneJob(j)
		out = &copy
		return nil
	})
	return out, err
}

func directJobPause(j *Job) bool {
	return j.State == "paused" && j.Pause != nil && j.Pause.Parent == ""
}

func (q *Queue) pauseJob(j *Job, pause JobPause) {
	q.touchJob(j.ID)
	// Detach caller timestamps before retaining them in mutable state.
	if pause.Until != nil {
		until := *pause.Until
		pause.Until = &until
	}
	if pause.CheckpointFloor != nil {
		floor := *pause.CheckpointFloor
		pause.CheckpointFloor = &floor
	}
	j.State, j.Pause, j.Reason = "paused", &pause, pause.Reason
	j.PauseRevision++
	if relativeStartPaused(j) {
		j.Spec.StartBy = nil
	}
	// Offers are revocable authority, not work. Replan from queued demand on the
	// next check-in, including cold extensions whose offers have no Demand ID.
	for id, p := range q.s.PreparationPlans {
		if !p.Started {
			delete(q.s.PreparationPlans, id)
		}
	}
}
func (q *Queue) resumeJob(j *Job) {
	q.touchJob(j.ID)
	j.State, j.Pause, j.Reason = "queued", nil, ""
	j.PauseRevision++
	// A fresh placement may use the accepted checkpoint. A report from an
	// older execution cannot restore that execution after a pause.
	for i := range j.Copies {
		j.Copies[i].Recoverable = false
	}
	if !absoluteStartBy(j) {
		// Clear any pre-pause cutoff or saved capacity budget. Dependency
		// binding starts the new window if the producer is still pending.
		if j.StartByExplicit == nil {
			explicit := false
			j.StartByExplicit = &explicit
		}
		j.Spec.StartBy = nil
		j.StartCapacityBudget = nil
		if dependencyReady(j) {
			initializeStartDeadline(j, q.clock.Now())
		}
	}
}

// A persisted pause remains authoritative even if a retry left a stale state label.
func jobPaused(j *Job) bool {
	return j.State == "paused" || j.Pause != nil
}

func (q *Queue) maintainJobPause(parent *Job) {
	if parent.State == "queued" && parent.Pause != nil {
		q.touchJob(parent.ID)
		parent.State, parent.Reason = "paused", parent.Pause.Reason
	}
	if terminal(parent.State) && parent.YieldPause != nil {
		q.touchJob(parent.ID)
		parent.YieldPause = nil
	}
	if parent.State == "paused" && parent.Pause != nil && parent.Pause.Parent == "" && expired(parent.Pause.Until, q.clock.Now()) {
		q.resumeJob(parent)
	}
	if parent.FanOut == nil {
		return
	}
	for _, id := range parent.FanOut.Children {
		child := q.s.Jobs[id]
		if child == nil {
			continue
		}
		if parent.State == "paused" && parent.Pause != nil && child.State == "queued" {
			pause := *parent.Pause
			pause.Parent = parent.ID
			q.pauseJob(child, pause)
		} else if parent.State != "paused" && child.State == "paused" && child.Pause != nil && child.Pause.Parent == parent.ID {
			q.resumeJob(child)
		}
	}
}
