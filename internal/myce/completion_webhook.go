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

func WithCompletionTarget(ctx context.Context, target string) context.Context {
	return context.WithValue(ctx, completionTargetKey{}, target)
}

func CompletionTarget(ctx context.Context) string {
	target, _ := ctx.Value(completionTargetKey{}).(string)
	return target
}

var completionTargetPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func ValidCompletionTarget(name string) bool { return completionTargetPattern.MatchString(name) }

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
			u, err := url.Parse(raw)
			if !ValidCompletionTarget(name) || err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
				return errors.New("completion webhook registration requires a target name and HTTPS URL")
			}
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.completionWebhooks = targets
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
	target := q.completionWebhooks[j.Spec.Project][j.Completion.WebhookTarget]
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
	}, nil)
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
		return nil
	}, nil)
}

func (q *Queue) runCompletionWebhooks(ctx context.Context) {
	if len(q.completionWebhooks) == 0 {
		return
	}
	client := &http.Client{
		Timeout:       10 * time.Second, // A stalled receiver cannot hold delivery or shutdown indefinitely.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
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
	body, err := json.Marshal(event)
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
		// Transport errors can contain the bearer URL. No receiver response
		// body, URL, or transport error belongs in logs or queue status.
		return false
	}
	res.Body.Close()
	return res.StatusCode >= 200 && res.StatusCode < 300
}
