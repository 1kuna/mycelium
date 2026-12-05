package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	completionSubmitPath   = "/api/jobs/notify"
	completionTargetHeader = "X-Myce-Completion-Target"
	// Bound retries for an unavailable receiver, with a stable ID even when
	// a timeout leaves receiver acceptance uncertain. After the last one the
	// job carries a notify_exhausted finding until its owner re-registers.
	completionWebhookAttempts = 5
	// A stalled receiver cannot hold delivery, registration or shutdown.
	completionWebhookTimeout = 10 * time.Second
)

// Failure classes stored on the job. They name what the queue saw, never the
// receiver URL, a response body or transport error text.
const (
	notifyErrorUnregistered = "receiver_not_registered"
	notifyErrorUnreachable  = "receiver_unreachable"
	notifyErrorDenied       = "receiver_destination_denied"
	notifyErrorStatusPrefix = "receiver_http_"
)

type completionTargetKey struct{}

func WithCompletionTarget(ctx context.Context, target string) context.Context {
	return context.WithValue(ctx, completionTargetKey{}, target)
}

func CompletionTarget(ctx context.Context) string {
	target, _ := ctx.Value(completionTargetKey{}).(string)
	return target
}

var completionTargetPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func ValidCompletionTarget(name string) bool { return completionTargetPattern.MatchString(name) }

// webhookUndelivered covers pending and exhausted deliveries: both stay in
// the index so status can report exhausted ones without a history scan.
func webhookUndelivered(j *Job) bool {
	// Older queues copied the parent's binding onto pieces.
	if j == nil || j.Batch != nil || j.Completion == nil || !terminal(j.State) {
		return false
	}
	c := j.Completion
	return c.WebhookTarget != "" && c.DeliveredAt == nil && c.SupersededBy == ""
}

func webhookPending(j *Job) bool {
	return webhookUndelivered(j) && j.Completion.WebhookFailures < completionWebhookAttempts
}

// Called under q.mu.Lock when the delivery loop starts. publishWaitStates
// keeps it current afterwards.
func (q *Queue) buildCompletionIndex() {
	q.completionPending = make(map[string]struct{})
	for id := range q.s.Jobs {
		q.indexCompletionWebhook(id)
	}
	for _, record := range q.s.Submissions {
		if record != nil && record.JobID != "" {
			q.indexCompletionWebhook(record.JobID)
		}
	}
}

func (q *Queue) indexCompletionWebhook(id string) {
	if webhookUndelivered(q.observationJob(id)) {
		q.completionPending[id] = struct{}{}
	} else {
		delete(q.completionPending, id)
	}
}

type completionWebhookEvent struct {
	ID              string       `json:"delivery_id"`
	JobID           string       `json:"job_id"`
	Key             string       `json:"key"`
	State           string       `json:"status"`
	ResultReference FileManifest `json:"result_reference"`
}

// readyCompletionWebhook returns a due job, or the earliest future retry time.
func (q *Queue) readyCompletionWebhook(id string, now time.Time) (*Job, time.Time) {
	j := q.observationJob(id)
	if !webhookPending(j) {
		return nil, time.Time{}
	}
	// Cancellation and fail-fast can settle the parent while a piece is
	// still stopping. The piece's next state change wakes the delivery loop.
	if j.FanOut != nil && j.State != "succeeded" {
		for _, childID := range j.FanOut.Children {
			if child := q.s.Jobs[childID]; child != nil && !terminal(child.State) {
				return nil, time.Time{}
			}
		}
	}
	if at := j.Completion.WebhookRetryAt; at != nil && now.Before(*at) {
		return nil, *at
	}
	return j, time.Time{}
}

// claimCompletionWebhook freezes the delivery ID and returns the receiver
// registration it targets. Version 0 means none is registered.
func (q *Queue) claimCompletionWebhook(ctx context.Context, id string) (completionWebhookEvent, notifyReceiver, error) {
	var event completionWebhookEvent
	var receiver notifyReceiver
	err := q.updateRequest(ctx, func() error {
		if j, _ := q.readyCompletionWebhook(id, q.clock.Now()); j == nil {
			return nil
		}
		j, err := q.completionJob(id)
		if err != nil {
			return err
		}
		deliveryID := claimCompletionID(j.Completion, "job-completion/"+id)
		event = completionWebhookEvent{deliveryID, j.ID, j.Spec.SubmissionKey, j.State, maps.Clone(j.OutputRefs)}
		receiver = q.notifyReceivers[notifyReceiverID(j.Spec.Project, j.Completion.WebhookTarget)]
		return nil
	})
	return event, receiver, err
}

// failure is "" on success, else a notifyError* class. An outcome from a
// registration the owner has since replaced is dropped: the same delivery ID
// goes to the current receiver instead.
func (q *Queue) recordCompletionWebhook(ctx context.Context, event completionWebhookEvent, version uint64, failure string) error {
	return q.updateRequest(ctx, func() error {
		j, err := q.completionJob(event.JobID)
		if err != nil {
			return err
		}
		c := j.Completion
		if !webhookPending(j) || c.DeliveryID != event.ID || q.notifyReceivers[notifyReceiverID(j.Spec.Project, c.WebhookTarget)].Version != version {
			return nil
		}
		now := q.clock.Now()
		c.WebhookRetryAt = nil
		if failure == "" {
			c.DeliveredAt, c.WebhookError = &now, ""
			return nil
		}
		c.WebhookFailures++
		c.WebhookError = failure
		if c.WebhookFailures < completionWebhookAttempts {
			next := now.Add((5 * time.Second) << (c.WebhookFailures - 1))
			c.WebhookRetryAt = &next
		}
		return nil
	})
}

// runCompletionWebhooks contacts receivers outside q.mu and the writer turn:
// claims and outcomes are separate short transactions around each POST.
func (q *Queue) runCompletionWebhooks(ctx context.Context) {
	q.mu.Lock()
	q.buildCompletionIndex()
	q.mu.Unlock()
	for ctx.Err() == nil {
		q.mu.RLock()
		wake := q.wake
		now := q.clock.Now()
		id := ""
		var due time.Time
		for candidate := range q.completionPending {
			j, retry := q.readyCompletionWebhook(candidate, now)
			if j != nil {
				id = candidate
				break
			}
			if !retry.IsZero() && (due.IsZero() || retry.Before(due)) {
				due = retry
			}
		}
		q.mu.RUnlock()
		// If persistence or leadership failed, wait for the next queue
		// publication. A frozen claim can safely be retried by its successor.
		if id != "" && q.deliverCompletionWebhook(ctx, id) == nil {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		// Retry pacing is a transport delay; whether a delivery is due is
		// decided above with the queue clock.
		timer := time.NewTimer(max(0, due.Sub(now)))
		if due.IsZero() {
			timer.Stop()
		}
		select {
		case <-ctx.Done():
		case <-wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// deliverCompletionWebhook makes one due delivery attempt for job id.
func (q *Queue) deliverCompletionWebhook(ctx context.Context, id string) error {
	event, receiver, err := q.claimCompletionWebhook(ctx, id)
	if err != nil || event.ID == "" {
		return err
	}
	failure := notifyErrorUnregistered
	if receiver.URL != "" {
		failure = q.notifyDestinations.post(ctx, receiver.URL, event)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return q.recordCompletionWebhook(ctx, event, receiver.Version, failure)
}

// post sends one canary or delivery and returns "" when the receiver answered
// 2xx. The URL rules are re-checked on every send, and the dialers check the
// address actually used.
func (d NotifyDestinations) post(ctx context.Context, receiver string, event completionWebhookEvent) string {
	if !d.validURL(receiver) {
		return notifyErrorDenied
	}
	client := d.client()
	body, err := json.Marshal(event)
	if err != nil {
		return notifyErrorUnreachable
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, receiver, bytes.NewReader(body))
	if err != nil {
		return notifyErrorUnreachable
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Mycelium-Notifier/1.0")
	res, err := client.Do(req)
	if errors.Is(err, errNotifyDestinationDenied) {
		return notifyErrorDenied
	}
	if err != nil {
		// Transport errors can contain the bearer URL. No receiver response
		// body, URL, or transport error belongs in logs or queue status.
		return notifyErrorUnreachable
	}
	res.Body.Close()
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return ""
	}
	return notifyErrorStatusPrefix + strconv.Itoa(res.StatusCode)
}

// NotifyStatus is the public delivery view of a job's completion webhook.
// It names the registered receiver, never its URL.
type NotifyStatus struct {
	Target   string     `json:"target"`
	State    string     `json:"state"` // waiting, pending, retrying, delivered, failed, superseded
	Failures int        `json:"failures,omitempty"`
	Error    string     `json:"error,omitempty"`
	RetryAt  *time.Time `json:"retry_at,omitempty"`
	At       *time.Time `json:"delivered_at,omitempty"`
}

func notifyStatus(j *Job) *NotifyStatus {
	c := j.Completion
	if j.Batch != nil || c == nil || c.WebhookTarget == "" {
		return nil
	}
	out := &NotifyStatus{Target: c.WebhookTarget, Failures: c.WebhookFailures, Error: c.WebhookError, RetryAt: c.WebhookRetryAt, At: c.DeliveredAt}
	switch {
	case c.DeliveredAt != nil:
		out.State = "delivered"
	case c.SupersededBy != "":
		out.State = "superseded"
	case !terminal(j.State):
		out.State = "waiting"
	case c.WebhookFailures >= completionWebhookAttempts:
		out.State = "failed"
	case c.WebhookFailures > 0:
		out.State = "retrying"
	default:
		out.State = "pending"
	}
	return out
}

// NotifyTarget reads a job reply's receiver name from either queue shape:
// notify.target, or completion.webhook_target from the release that
// introduced the queue webhook.
func (j *Job) NotifyTarget() string {
	if j.Notify != nil {
		return j.Notify.Target
	}
	if j.Completion != nil {
		return j.Completion.WebhookTarget
	}
	return ""
}

// publicCompletion replaces the stored binding with its public view on a
// reply copy. A delivery finding fills an otherwise empty finding slot.
func publicCompletion(j *Job) {
	j.Notify = notifyStatus(j)
	if j.Finding == nil {
		j.Finding = notifyFinding(j)
	}
	j.Completion = nil
}

// notifySaw words a stored failure class for the owner.
func notifySaw(failure string) string {
	if code, ok := strings.CutPrefix(failure, notifyErrorStatusPrefix); ok {
		return "the receiver answered HTTP " + code
	}
	if failure == notifyErrorDenied {
		return "the receiver resolves to a private or local address the queue operator hasn't allowed (--notify-allow)"
	}
	return "the receiver could not be reached"
}

// notifyFinding is the owner-facing finding for a failed or exhausted delivery.
func notifyFinding(j *Job) *JobFinding {
	n := notifyStatus(j)
	if n == nil || n.State != "failed" && n.State != "retrying" {
		return nil
	}
	saw := notifySaw(n.Error)
	if n.Error == notifyErrorUnregistered {
		saw = "no receiver named " + n.Target + " is registered for project " + j.Spec.Project
	}
	code, what := "notify_retrying", fmt.Sprintf("The completion notification to %s failed %s: %s. Mycelium retries it with the same delivery_id.", n.Target, plural(n.Failures, "time"), saw)
	if n.State == "failed" {
		code, what = "notify_failed", fmt.Sprintf("The completion notification to %s was not delivered after %s: %s. Mycelium stopped retrying.", n.Target, plural(n.Failures, "attempt"), saw)
	}
	return &JobFinding{code, findingOwnerJob, what,
		"register a working receiver with `myce notify set " + n.Target + " --project " + j.Spec.Project + "`; Mycelium then redelivers this notification with the same delivery_id."}
}
