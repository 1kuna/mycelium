package myce

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// notifyReceiver is a project's registered completion receiver. URL is a
// secret: it is never returned, logged or rendered.
type notifyReceiver struct {
	URL          string    `json:"url"`
	RegisteredAt time.Time `json:"registered_at"`
	// Version increases on each registration, fencing delivery outcomes.
	Version uint64 `json:"version"`
}

func notifyReceiverID(project, name string) string { return project + "/" + name }

// Receivers have their own table, outside queue_state: the previous release
// rewrites queue_state without fields it doesn't know, but leaves this table
// alone, so a downgrade and re-upgrade keeps every registration.
const notifyReceiversSchema = `CREATE TABLE IF NOT EXISTS notify_receivers (id TEXT PRIMARY KEY, data BLOB NOT NULL)`

func loadNotifyReceivers(db *sql.DB) (map[string]notifyReceiver, error) {
	rows, err := db.Query(`SELECT id,data FROM notify_receivers`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]notifyReceiver{}
	for rows.Next() {
		var id string
		var data []byte
		var r notifyReceiver
		if err := rows.Scan(&id, &data); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, errors.New("invalid stored notify receiver")
		}
		out[id] = r
	}
	return out, rows.Err()
}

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
	if validateProjectIdentifier(project) != nil || strings.TrimSpace(project) == "" || strings.ContainsAny(project, "\r\n\x00") || !ValidCompletionTarget(name) {
		return NotifyReceiverReceipt{}, &HTTPError{Status: 400, Code: "notify_receiver_invalid", Message: "a project and a receiver name of letters, digits, - or _ are required"}
	}
	if !q.notifyDestinations.validURL(request.URL) {
		return NotifyReceiverReceipt{}, &HTTPError{Status: 400, Code: "notify_receiver_invalid", Message: "the receiver URL must be HTTPS (plain HTTP only to an operator-allowed host) without credentials or a fragment"}
	}
	if q.sharedWriter != nil && !q.sharedWriter.authority.notifyReceiversEnabled {
		return NotifyReceiverReceipt{}, &HTTPError{Status: http.StatusServiceUnavailable, Code: "notify_receivers_unavailable", Message: errSharedNotifyReceivers.Error()}
	}
	canary := completionWebhookEvent{ID: "receiver-canary/" + ID(), State: "canary"}
	if failure := q.notifyDestinations.post(ctx, request.URL, canary); failure != "" {
		return NotifyReceiverReceipt{}, &HTTPError{Status: 422, Code: "notify_canary_failed", Message: "canary delivery failed: " + notifySaw(failure) + "; the receiver was not registered"}
	}
	out := NotifyReceiverReceipt{Project: project, Name: name, Canary: "delivered"}
	if err := lockUploadContext(ctx, q.mu.Lock, q.mu.Unlock); err != nil {
		return NotifyReceiverReceipt{}, err
	}
	id := notifyReceiverID(project, name)
	next := notifyReceiver{URL: request.URL, RegisteredAt: q.clock.Now(), Version: q.notifyReceivers[id].Version + 1}
	data, err := json.Marshal(next)
	if err == nil {
		var batch queueWriteBatch
		batch.add("INSERT INTO notify_receivers(id,data) VALUES(?,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data", id, data)
		err = q.commitRows(ctx, &batch, false)
	}
	if err == nil {
		if q.notifyReceivers == nil {
			q.notifyReceivers = map[string]notifyReceiver{}
		}
		q.notifyReceivers[id] = next
	}
	q.mu.Unlock()
	if err != nil {
		return NotifyReceiverReceipt{}, err
	}
	out.RegisteredAt = next.RegisteredAt
	// The owner fixed the receiver: deliver what it missed, with the same IDs.
	// A failure here leaves the registration in place; registering again
	// repeats this idempotent step.
	err = q.updateRequest(ctx, func() error {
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

func (q *Queue) operatorFindings() []string {
	if q.retiredWebhooksPresent.Load() {
		return []string{retiredWebhooksFinding}
	}
	return nil
}

func (a API) registerNotifyReceivers(mux *requestMux) {
	mux.HandleFunc("PUT /api/notify/receivers/{project}/{name}", func(w http.ResponseWriter, r *http.Request) {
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
