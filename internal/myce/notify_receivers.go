package myce

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"time"
)

// notifyReceiver is a project's registered completion receiver. URL is a
// secret: it stays in queue state and is never returned, logged or rendered.
type notifyReceiver struct {
	URL          string    `json:"url"`
	RegisteredAt time.Time `json:"registered_at"`
	// Version increases on each registration, fencing delivery outcomes.
	Version uint64 `json:"version"`
}

func notifyReceiverID(project, name string) string { return project + "/" + name }

// NotifyReceiverRequest registers or rotates a receiver. The URL travels only
// in this request body.
type NotifyReceiverRequest struct {
	URL string `json:"url"`
}

// NotifyReceiverReceipt confirms a registration without echoing the URL.
type NotifyReceiverReceipt struct {
	Project      string    `json:"project"`
	Name         string    `json:"name"`
	RegisteredAt time.Time `json:"registered_at"`
	Canary       string    `json:"canary"`
	// Redelivering counts this receiver's undelivered notifications that
	// registration made due again.
	Redelivering int `json:"redelivering"`
}

// RegisterNotifyReceiver accepts a receiver only after a canary delivery to it
// succeeds. The canary runs before the writer turn; only the commit holds it.
func (q *Queue) RegisterNotifyReceiver(ctx context.Context, project, name string, request NotifyReceiverRequest) (NotifyReceiverReceipt, error) {
	if validateProjectIdentifier(project) != nil || !validFileProject(project) || !ValidCompletionTarget(name) {
		return NotifyReceiverReceipt{}, &HTTPError{Status: 400, Code: "notify_receiver_invalid", Message: "a project and a receiver name of letters, digits, - or _ are required"}
	}
	if !q.notifyDestinations.validURL(request.URL) {
		return NotifyReceiverReceipt{}, &HTTPError{Status: 400, Code: "notify_receiver_invalid", Message: "the receiver URL must be HTTPS (plain HTTP only to an operator-allowed host) without credentials or a fragment"}
	}
	if err := authorizeScopedProject(ctx, project); err != nil {
		return NotifyReceiverReceipt{}, err
	}
	canary := completionWebhookEvent{ID: "receiver-canary/" + ID(), State: "canary"}
	if failure := postCompletionWebhook(ctx, q.notifyDestinations.client(), request.URL, canary); failure != "" {
		return NotifyReceiverReceipt{}, &HTTPError{Status: 422, Code: "notify_canary_failed", Message: "canary delivery failed: " + notifySaw(failure) + "; the receiver was not registered"}
	}
	out := NotifyReceiverReceipt{Project: project, Name: name, Canary: "delivered"}
	err := q.updateRequest(ctx, func() error {
		now := q.clock.Now()
		if q.s.NotifyReceivers == nil {
			q.s.NotifyReceivers = map[string]notifyReceiver{}
		}
		id := notifyReceiverID(project, name)
		q.s.NotifyReceivers[id] = notifyReceiver{URL: request.URL, RegisteredAt: now, Version: q.s.NotifyReceivers[id].Version + 1}
		out.RegisteredAt = now
		// The owner fixed the receiver: deliver what it missed, with the same IDs.
		for id := range q.completionPending {
			j := q.retainedJob(id)
			if j == nil || j.Completion == nil || j.Spec.Project != project || j.Completion.WebhookTarget != name || j.Completion.WebhookFailures == 0 {
				continue
			}
			j, err := q.completionJob(id)
			if err != nil {
				return err
			}
			j.Completion.WebhookFailures, j.Completion.WebhookRetryAt = 0, nil
			out.Redelivering++
		}
		return nil
	})
	if err != nil {
		return NotifyReceiverReceipt{}, err
	}
	return out, nil
}

// WithRetiredCompletionWebhooks names the retired operator file so status can
// say it still exists. The queue never opens it.
func WithRetiredCompletionWebhooks(path string) QueueOption {
	return func(q *Queue) { q.retiredWebhooks = path }
}

const retiredWebhooksFinding = "the retired --completion-webhooks file still exists and is no longer read: each project registers its receiver with myce notify set; then remove the file and the flag"

// checkRetiredCompletionWebhooks runs outside q.mu: one local stat.
func (q *Queue) checkRetiredCompletionWebhooks() {
	if q.retiredWebhooks != "" {
		_, err := os.Lstat(q.retiredWebhooks)
		q.retiredWebhooksPresent.Store(err == nil)
	}
}

func (q *Queue) retiredWebhooksStatus() string {
	if q.retiredWebhooksPresent.Load() {
		return retiredWebhooksFinding
	}
	return ""
}

func (a API) registerNotifyReceivers(mux *requestMux) {
	mux.HandleScopedFunc("PUT /api/notify/receivers/{project}/{name}", queueControl, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		var request NotifyReceiverRequest
		if !decode(w, r, &request) {
			return
		}
		out, err := a.Queue.RegisterNotifyReceiver(r.Context(), r.PathValue("project"), r.PathValue("name"), request)
		respondOperation(w, out, err, "notify_receiver_invalid")
	})
}

func (c Client) RegisterNotifyReceiver(ctx context.Context, project, name, receiverURL string) (NotifyReceiverReceipt, error) {
	var out NotifyReceiverReceipt
	err := c.Call(ctx, http.MethodPut, "/api/notify/receivers/"+url.PathEscape(project)+"/"+url.PathEscape(name), NotifyReceiverRequest{URL: receiverURL}, &out)
	return out, err
}
