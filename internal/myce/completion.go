package myce

import (
	"time"
)

// CompletionState is the queue-owned completion webhook binding of one job,
// persisted with the job in the queue's SQLite transaction. DeliveryID is
// frozen before the receiver is contacted, so an interrupted delivery always
// reuses it. It never leaves the queue: replies carry the Notify view instead.
type CompletionState struct {
	SupersededBy    string     `json:"superseded_by,omitempty"`
	DeliveryID      string     `json:"delivery_id,omitempty"`
	DeliveredAt     *time.Time `json:"delivered_at,omitempty"`
	WebhookTarget   string     `json:"webhook_target,omitempty"`
	WebhookFailures int        `json:"webhook_failures,omitempty"`
	WebhookRetryAt  *time.Time `json:"webhook_retry_at,omitempty"`
	// WebhookError is the last failure class (notifyError* constants). It
	// holds no receiver URL, response body or transport text.
	WebhookError string `json:"webhook_error,omitempty"`
}

func completionState(j *Job) *CompletionState {
	if j.Completion == nil {
		j.Completion = &CompletionState{}
	}
	return j.Completion
}

func claimCompletionID(state *CompletionState, id string) string {
	if state.DeliveryID == "" {
		state.DeliveryID = id
	}
	return state.DeliveryID
}

func (q *Queue) completionJob(id string) (*Job, error) {
	if j := q.retainedJob(id); j != nil {
		return j, nil
	}
	j, err := q.findObservationJob(id)
	if err != nil {
		return nil, err
	}
	j = q.retainedJob(j.ID)
	if j == nil {
		return nil, &HTTPError{Status: 404, Code: "job_unknown", Message: "job is unknown"}
	}
	return j, nil
}

// Only an explicit replacement link is authority to suppress a different job's
// completion webhook. Same-key submissions are immutable replays, never
// implicit replacements.
func (q *Queue) supersedeCompletion(replacement *Job) error {
	if replacement.Spec.Supersedes == "" {
		return nil
	}
	old, err := q.completionJob(replacement.Spec.Supersedes)
	if err != nil {
		return err
	}
	if old.ID == replacement.ID || old.Spec.Project != replacement.Spec.Project {
		return &HTTPError{Status: 409, Code: "job_supersedes_invalid", Message: "supersedes must name a different job in the same project"}
	}
	completionState(old).SupersededBy = replacement.ID
	return nil
}
