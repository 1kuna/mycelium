package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"time"
)

const (
	completionSubmitPath   = "/api/jobs/notify"
	completionTargetHeader = "X-Myce-Completion-Target"
	// Bound retries for an unavailable receiver, with a stable ID even when
	// a timeout leaves receiver acceptance uncertain.
	completionWebhookAttempts = 5
)

type completionTargetKey struct{}

// NotificationReceiverRequest registers or rotates one project-owned receiver.
// The URL is accepted only for the canary and is never returned or projected.
type NotificationReceiverRequest struct {
	Project string `json:"project,omitempty"`
	Name    string `json:"name"`
	URL     string `json:"url"`
}

type NotificationReceiverReply struct {
	Project    string    `json:"project"`
	Name       string    `json:"name"`
	VerifiedAt time.Time `json:"verified_at"`
}

func WithCompletionTarget(ctx context.Context, target string) context.Context {
	return context.WithValue(ctx, completionTargetKey{}, target)
}

func CompletionTarget(ctx context.Context) string {
	target, _ := ctx.Value(completionTargetKey{}).(string)
	return target
}

var completionTargetPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func ValidCompletionTarget(name string) bool { return completionTargetPattern.MatchString(name) }

func validNotificationReceiver(project, name, raw string) bool {
	if project == "" || !ValidCompletionTarget(name) {
		return false
	}
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Fragment == ""
}

func (q *Queue) notificationTarget(project, name string) string {
	if q.s.NotificationReceivers != nil {
		if targets := q.s.NotificationReceivers[project]; targets != nil && targets[name] != "" {
			return targets[name]
		}
	}
	return q.completionWebhooks[project][name]
}

// ConfigureCompletionWebhooks runs at queue startup. The operator keeps this
// file with other private service credentials. Only aliases enter job records.
func (q *Queue) ConfigureCompletionWebhooks(path string) error {
	if path == "" {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 1<<20 {
		return errors.New("completion webhooks require a private regular configuration file")
	}
	f, err := os.Open(path)
	if err != nil {
		return errors.New("cannot open completion webhook configuration")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 1<<20))
	var targets map[string]map[string]string
	if err != nil || json.Unmarshal(data, &targets) != nil || targets == nil {
		return errors.New("invalid completion webhook configuration")
	}
	for project, aliases := range targets {
		if project == "" {
			return errors.New("completion webhook registration requires a project")
		}
		for name, raw := range aliases {
			if !validNotificationReceiver(project, name, raw) {
				return errors.New("completion webhook registration requires a target name and HTTPS URL")
			}
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.completionPending == nil {
		q.completionPending = make(map[string]struct{})
	}
	q.completionWebhooks = targets
	for project, aliases := range q.s.NotificationReceivers {
		if q.completionWebhooks[project] == nil {
			q.completionWebhooks[project] = map[string]string{}
		}
		for name, raw := range aliases {
			q.completionWebhooks[project][name] = raw
		}
	}
	if q.notificationTarget("queue", "health") != "" {
		q.s.Health.DeliveryConfigured = true
	}
	q.completionPending = make(map[string]struct{})
	for id := range q.s.Jobs {
		q.indexCompletionWebhook(id)
	}
	for _, record := range q.s.Submissions {
		if record != nil && record.JobID != "" {
			q.indexCompletionWebhook(record.JobID)
		}
	}
	return nil
}

func postNotificationWebhook(ctx context.Context, client *http.Client, receiver string, payload any) bool {
	body, err := json.Marshal(payload)
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, receiver, bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Mycelium-Notifier/1.0")
	res, err := client.Do(req)
	if err != nil {
		return false
	}
	res.Body.Close()
	return res.StatusCode >= 200 && res.StatusCode < 300
}

func (q *Queue) notificationHTTPClient() *http.Client {
	if q.notificationClient != nil {
		return q.notificationClient()
	}
	return &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// RegisterNotificationReceiver verifies a project receiver before committing
// its secret to queue state. A rotation takes effect only after the new URL
// answers the canary, so a bad replacement cannot strand notifications.
func (q *Queue) RegisterNotificationReceiver(ctx context.Context, request NotificationReceiverRequest) (NotificationReceiverReply, error) {
	if !validNotificationReceiver(request.Project, request.Name, request.URL) {
		return NotificationReceiverReply{}, &HTTPError{Status: http.StatusBadRequest, Code: "notification_receiver_invalid", Message: "a project, target name and HTTPS URL are required"}
	}
	client := q.notificationHTTPClient()
	canary := map[string]string{"delivery_id": "canary/" + ID(), "status": "canary"}
	canaryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	delivered := postNotificationWebhook(canaryCtx, client, request.URL, canary)
	cancel()
	if !delivered {
		return NotificationReceiverReply{}, &HTTPError{Status: http.StatusBadGateway, Code: "notification_receiver_unavailable", Message: "the notification receiver did not accept the canary"}
	}
	verifiedAt := q.clock.Now()
	err := q.updateRequest(ctx, func() error {
		if q.s.NotificationReceivers == nil {
			q.s.NotificationReceivers = map[string]map[string]string{}
		}
		if q.s.NotificationReceivers[request.Project] == nil {
			q.s.NotificationReceivers[request.Project] = map[string]string{}
		}
		q.s.NotificationReceivers[request.Project][request.Name] = request.URL
		if request.Project == "queue" && request.Name == "health" {
			q.s.Health.DeliveryConfigured = true
		}
		if q.completionWebhooks == nil {
			q.completionWebhooks = map[string]map[string]string{}
		}
		if q.completionPending == nil {
			q.completionPending = make(map[string]struct{})
		}
		if q.completionWebhooks[request.Project] == nil {
			q.completionWebhooks[request.Project] = map[string]string{}
		}
		q.completionWebhooks[request.Project][request.Name] = request.URL
		for id := range q.s.Jobs {
			q.indexCompletionWebhook(id)
		}
		return nil
	})
	if err != nil {
		return NotificationReceiverReply{}, err
	}
	return NotificationReceiverReply{Project: request.Project, Name: request.Name, VerifiedAt: verifiedAt}, nil
}

func webhookPending(j *Job) bool {
	if j == nil || j.Completion == nil || !terminal(j.State) {
		return false
	}
	c := j.Completion
	return c.WebhookTarget != "" && c.DeliveredAt == nil && c.SupersededBy == "" && c.WebhookFailures < completionWebhookAttempts
}

func (q *Queue) indexCompletionWebhook(id string) {
	if webhookPending(q.observationJob(id)) {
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

func (q *Queue) readyCompletionWebhook(id string, now time.Time) (*Job, string) {
	j := q.observationJob(id)
	if !webhookPending(j) || j.Completion.WebhookRetryAt != nil && now.Before(*j.Completion.WebhookRetryAt) {
		return nil, ""
	}
	target := q.notificationTarget(j.Spec.Project, j.Completion.WebhookTarget)
	if target == "" {
		return nil, ""
	}
	return j, target
}

func (q *Queue) claimCompletionWebhook(ctx context.Context, id string) (completionWebhookEvent, string, error) {
	var event completionWebhookEvent
	var receiver string
	err := q.updateRequest(ctx, func() error {
		_, target := q.readyCompletionWebhook(id, q.clock.Now())
		if target == "" {
			return nil
		}
		j, err := q.completionJob(id)
		if err != nil {
			return err
		}
		deliveryID := claimCompletionID(j.Completion, "job-completion/"+id)
		event = completionWebhookEvent{deliveryID, j.ID, j.Spec.SubmissionKey, j.State, maps.Clone(j.OutputRefs)}
		receiver = target
		return nil
	})

	return event, receiver, err
}

func (q *Queue) recordCompletionWebhook(ctx context.Context, event completionWebhookEvent, delivered bool) error {
	return q.updateRequest(ctx, func() error {
		j, err := q.completionJob(event.JobID)
		if err != nil {
			return err
		}
		c := j.Completion
		if !webhookPending(j) || c.DeliveryID != event.ID {
			return nil
		}
		now := q.clock.Now()
		if delivered {
			c.DeliveredAt, c.WebhookRetryAt = &now, nil
		} else {
			c.WebhookFailures++
			c.WebhookRetryAt = nil
			if c.WebhookFailures < completionWebhookAttempts {
				next := now.Add((5 * time.Second) << (c.WebhookFailures - 1))
				c.WebhookRetryAt = &next
			}
		}
		q.invalidateJobSnapshot(event.JobID)
		return nil
	})

}

func (q *Queue) runCompletionWebhooks(ctx context.Context) {
	client := q.notificationHTTPClient()
	for ctx.Err() == nil {
		q.mu.RLock()
		wake := q.wake
		now := q.clock.Now()
		id := ""
		for candidate := range q.completionPending {
			if _, target := q.readyCompletionWebhook(candidate, now); target != "" {
				id = candidate
				break
			}
		}
		q.mu.RUnlock()
		if id != "" {
			event, receiver, err := q.claimCompletionWebhook(ctx, id)
			if err == nil && receiver != "" {
				delivered := postCompletionWebhook(ctx, client, receiver, event)
				if ctx.Err() != nil {
					return
				}
				err = q.recordCompletionWebhook(ctx, event, delivered)
			}
			// If persistence or leadership failed, wait for the next queue
			// publication. A frozen claim can safely be retried by its successor.
			if err == nil {
				continue
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		}
	}
}

func postCompletionWebhook(ctx context.Context, client *http.Client, receiver string, event completionWebhookEvent) bool {
	return postNotificationWebhook(ctx, client, receiver, event)
}
