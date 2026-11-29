package myce

import (
	"context"
	"maps"
	"time"
)

// Build a project receipt from committed job state. Owner projections can
// join scheduling evidence from the whole fleet and are never inputs here.
func (q *Queue) scopedJobSnapshot(ctx context.Context, id string) (*Job, time.Time, bool, error) {
	if err := admitObservationProjection(ctx); err != nil {
		return nil, time.Time{}, false, err
	}
	unlock, err := requestObservationLock(ctx, &q.mu)
	if err != nil {
		return nil, time.Time{}, false, err
	}
	job, err := q.scopedJobReceipt(ctx, id)
	at := q.clock.Now()
	unlock()
	if err == nil {
		err = chargeProjectionValue(ctx, job)
	}
	if err == nil {
		err = credentialStillActive(ctx)
	}
	if err != nil {
		return nil, time.Time{}, false, err
	}
	return job, at, false, nil
}

// q.mu held. Allowlist independent fields and copy maps before unlocking.
func (q *Queue) scopedJobReceipt(ctx context.Context, id string) (*Job, error) {
	if err := credentialStillActive(ctx); err != nil {
		return nil, err
	}
	j := q.retainedJob(id)
	if j == nil || j.Spec.Project != requestScope(ctx).project {
		return nil, queueScopeForbidden()
	}
	out := &Job{
		ID: j.ID, State: j.State, Attempt: j.Attempt, Queued: j.Queued,
		StartedAt: waitTimestamp(j.StartedAt), FinishedAt: waitTimestamp(j.FinishedAt),
		CancelledAt: waitTimestamp(j.CancelledAt), ReleaseConfirmed: j.ReleaseConfirmed,
		PauseRevision: j.PauseRevision, Progress: j.Progress,
		OutputRefs: maps.Clone(j.OutputRefs), FilesExpired: j.FilesExpired,
		Spec: Spec{
			Name: j.Spec.Name, Project: j.Spec.Project, Class: j.Spec.Class, Priority: j.Spec.Priority,
			SubmissionKey: j.Spec.SubmissionKey, Logs: j.Spec.Logs, Resumable: j.Spec.Resumable,
			Deadline: waitTimestamp(j.Spec.Deadline), StartBy: waitTimestamp(j.Spec.StartBy),
			ExpectedMinutes: j.Spec.ExpectedMinutes,
		},
	}
	if j.Control != nil {
		control := *j.Control
		out.Control = &control
	}
	if j.Pause != nil {
		out.Pause = &JobPause{Reason: "job is paused", Until: waitTimestamp(j.Pause.Until)}
	}
	if j.CancelledAt != nil {
		ack := q.cancellation(j, q.s.Jobs[id] == nil)
		out.Cancellation = &ack
	}
	if j.FanOut != nil && j.FanOut.Warm != nil {
		// Clients recognize accepted outputs from an in-progress warm fan-out.
		out.FanOut = &FanOutProgress{Warm: &WarmPieceProgress{}}
	}
	if cause := j.ExecutionCause; cause != nil && cause.Class == "command_exit" && cause.ExitCode != nil {
		code := *cause.ExitCode
		out.ExecutionCause = &RuntimeCause{Class: "command_exit", ExitCode: &code}
	}
	for _, attempt := range j.AttemptHistory {
		entry := AttemptOutcome{Attempt: attempt.Attempt, EndedAt: attempt.EndedAt, State: attempt.State}
		if attempt.Diagnostics != nil {
			entry.Diagnostics = &AttemptDiagnostics{Files: maps.Clone(attempt.Diagnostics.Files)}
		}
		out.AttemptHistory = append(out.AttemptHistory, entry)
	}
	return out, nil
}
