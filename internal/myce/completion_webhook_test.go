package myce

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeReceiver struct {
	mu     sync.Mutex
	status int
	events []map[string]any
}

func (f *fakeReceiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var event map[string]any
	body, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(body, &event)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, event)
	w.WriteHeader(f.status)
}

func (f *fakeReceiver) set(status int) { f.mu.Lock(); f.status = status; f.mu.Unlock() }
func (f *fakeReceiver) last() map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.events[len(f.events)-1]
}

func httpCode(err error) string {
	var api *HTTPError
	if errors.As(err, &api) {
		return api.Code
	}
	return ""
}

// One path: a project registers its receiver through the API (canary first),
// the queue delivers the terminal event, and failures become an owner-facing
// finding on the job and in status until the owner re-registers.
func TestNotifyReceiverRegistrationDeliveryAndFinding(t *testing.T) {
	q, clock := fixture(t)
	receiver := &fakeReceiver{status: http.StatusInternalServerError}
	server := httptest.NewServer(receiver)
	defer server.Close()
	api := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer api.Close()
	c := Client{URL: api.URL, Token: "test"}
	ctx := t.Context()
	secret := server.URL + "/hook/secret-token"

	if _, err := c.RegisterNotifyReceiver(ctx, "test", "orch", "http://example.com/hook"); httpCode(err) != "notify_receiver_invalid" {
		t.Fatal("plain HTTP off loopback accepted", err)
	}
	if _, err := c.RegisterNotifyReceiver(ctx, "test", "orch", secret); httpCode(err) != "notify_canary_failed" || strings.Contains(err.Error(), "secret-token") {
		t.Fatal("failed canary registered or leaked the URL", err)
	}
	if receiver.last()["status"] != "canary" {
		t.Fatal("canary event shape", receiver.last())
	}
	notifyCtx := WithCompletionTarget(ctx, "orch")
	if _, err := c.Submit(notifyCtx, spec("experiment")); httpCode(err) != "completion_target_unknown" {
		t.Fatal("unregistered target accepted", err)
	}

	receiver.set(http.StatusOK)
	other, err := q.issueScopedCredential(ctx, QueueCredentialRequest{Project: "other", Capabilities: []string{"control"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (Client{URL: api.URL, Token: other.Token}).RegisterNotifyReceiver(ctx, "test", "orch", secret); httpCode(err) != "credential_scope_forbidden" {
		t.Fatal("another project registered this project's receiver", err)
	}
	receipt, err := c.RegisterNotifyReceiver(ctx, "test", "orch", secret)
	if err != nil || receipt.Canary != "delivered" || receipt.Name != "orch" {
		t.Fatal("registration", receipt, err)
	}
	j, err := c.Submit(notifyCtx, spec("experiment"))
	if err != nil || j.Notify == nil || j.Notify.Target != "orch" || j.Completion != nil {
		t.Fatal("submission binding", j, err)
	}

	receiver.set(http.StatusNotFound)
	cancelAck(t, q, j.ID)
	q.mu.Lock()
	q.buildCompletionIndex()
	q.mu.Unlock()
	client := completionWebhookClient()
	if err := q.deliverCompletionWebhook(ctx, client, j.ID); err != nil {
		t.Fatal(err)
	}
	deliveryID := receiver.last()["delivery_id"]
	if deliveryID != "job-completion/"+j.ID || receiver.last()["status"] != "cancelled" {
		t.Fatal("event", receiver.last())
	}
	raw := map[string]json.RawMessage{}
	if err := c.Call(ctx, http.MethodGet, "/api/jobs/"+j.ID, nil, &raw); err != nil {
		t.Fatal(err)
	}
	if _, old := raw["completion"]; old || strings.Contains(string(raw["notify"]), "secret-token") {
		// A previous client claims only when it sees "completion"; without
		// it, that client runs its own notifier and never calls the queue.
		t.Fatal("reply exposes the stored binding", raw)
	}
	got, err := c.GetJob(ctx, j.ID)
	if err != nil || got.Notify.State != "retrying" || got.Finding == nil || got.Finding.Code != "notify_retrying" || !strings.Contains(got.Finding.What, "HTTP 404") {
		t.Fatal("retrying finding", got.Notify, got.Finding, err)
	}
	for range completionWebhookAttempts {
		clock.Advance(time.Hour)
		if err := q.deliverCompletionWebhook(ctx, client, j.ID); err != nil {
			t.Fatal(err)
		}
	}
	got, _ = c.GetJob(ctx, j.ID)
	if got.Notify.State != "failed" || got.Notify.Failures != completionWebhookAttempts || got.Finding.Code != "notify_failed" || !strings.Contains(got.Finding.Action, "myce notify set orch --project test") {
		t.Fatal("exhausted finding", got.Notify, got.Finding)
	}
	var status CompactStatus
	if err := c.Call(ctx, http.MethodGet, "/api/status", nil, &status); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(status)
	if len(status.Notify) != 1 || status.Notify[0].JobID != j.ID || status.Notify[0].Finding.Code != "notify_failed" || strings.Contains(string(encoded), "secret-token") {
		t.Fatal("status finding", status.Notify)
	}
	if !strings.Contains(strings.Join(status.Lines(false), "\n"), "notify orch job") {
		t.Fatal("status text omits the finding")
	}

	// Rotation after a fix redelivers what the receiver missed, same ID.
	receiver.set(http.StatusAccepted)
	receipt, err = c.RegisterNotifyReceiver(ctx, "test", "orch", secret)
	if err != nil || receipt.Redelivering != 1 {
		t.Fatal("rotation", receipt, err)
	}
	if err := q.deliverCompletionWebhook(ctx, client, j.ID); err != nil {
		t.Fatal(err)
	}
	got, _ = c.GetJob(ctx, j.ID)
	if receiver.last()["delivery_id"] != deliveryID || got.Notify.State != "delivered" || got.Finding != nil {
		t.Fatal("redelivery", receiver.last(), got.Notify, got.Finding)
	}
	// The retired claim protocol answers nothing an old observer can act on.
	if err := c.Call(ctx, http.MethodPost, "/api/jobs/"+j.ID+"/completion", map[string]string{"operation": "claim", "delivery_id": "x"}, nil); err == nil {
		t.Fatal("claim route still served")
	}
}
