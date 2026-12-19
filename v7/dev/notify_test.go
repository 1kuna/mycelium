package dev

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
)

func TestSubmitNotifyRequiresCompletionReceiver(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	handler := n.HandlerWith(api.Options{Token: "t"})
	submit := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "/api/jobs/notify", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer t")
		r.Header.Set(contract.HeaderCompletionTarget, "wake")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	checkRefusal := func(w *httptest.ResponseRecorder, code string, details ...string) {
		t.Helper()
		var e contract.APIError
		if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil || w.Code != http.StatusBadRequest || e.Code != code {
			t.Fatalf("expected %s, got HTTP %d %s", code, w.Code, w.Body)
		}
		for _, detail := range details {
			if !strings.Contains(e.Message, detail) {
				t.Errorf("refusal %q is missing %q", e.Message, detail)
			}
		}
	}
	register := func(project, event string) {
		t.Helper()
		if err := n.Queue.SetReceiver(ctx, project, "wake", contract.Receiver{URL: "https://example.test", Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	const valid = `{"name":"job","project":"p","submission_key":"once","run":{"command":["true"]}}`
	register("other", contract.EventCompleted)
	checkRefusal(submit(valid), contract.CodeCompletionTargetUnregistered, `"wake"`)
	checkRefusal(submit(`{"name":"job","project":"p"}`), "job_spec_invalid",
		"job_execution_invalid", contract.CodeCompletionTargetUnregistered, `"wake"`)
	register("p", contract.EventSubmitted)
	checkRefusal(submit(valid), contract.CodeCompletionTargetUnregistered, `"wake"`)
	register("p", contract.EventCompleted)
	jobID := func(w *httptest.ResponseRecorder) string {
		t.Helper()
		var job contract.Job
		if err := json.Unmarshal(w.Body.Bytes(), &job); err != nil || w.Code != http.StatusOK || job.ID == "" {
			t.Fatalf("expected a job, got HTTP %d %s", w.Code, w.Body)
		}
		return job.ID
	}
	first := jobID(submit(valid))
	register("p", contract.EventSubmitted)
	if replay := jobID(submit(valid)); replay != first {
		t.Fatalf("keyed replay after registration changed returned %s, want %s", replay, first)
	}
}

// Both types of webhook survive a receiver outage without re-registration.
func TestWebhooksRecoverAfterFiveFailures(t *testing.T) {
	ctx := t.Context()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var up atomic.Bool
	got := make(chan receivedWebhook, 4)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e receivedWebhook
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			t.Errorf("decode webhook: %v", err)
		}
		if !up.Load() {
			if e.Event == contract.EventCompleted {
				w.WriteHeader(http.StatusConflict)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}
		got <- e
	}))
	defer hook.Close()

	for name, event := range map[string]string{"agent": contract.EventCompleted, "watch": contract.EventSubmitted} {
		if err := n.Queue.SetReceiver(ctx, "p", name, contract.Receiver{URL: hook.URL, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	job := newWebhookJob(t, n.Queue, "agent")
	if _, err := n.Queue.Cancel(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	for attempt := range 6 {
		stop := runWebhooks(t, n.Queue, clock, hook)
		defer stop()
		want := map[string]string{
			contract.EventCompleted: "job-completion/" + job.ID,
			contract.EventSubmitted: "job-submission/" + job.ID + "/watch",
		}
		for range len(want) {
			e := requireWebhook(t, got, "the next attempt for both webhook events")
			if e.JobID != job.ID || e.ID != want[e.Event] {
				t.Fatalf("attempt %d sent %+v, expected an event in %v for job %s", attempt+1, e, want, job.ID)
			}
			delete(want, e.Event)
		}
		stop() // flush both HTTP results before advancing the fake clock
		failures, err := n.Queue.FailedCompletions(ctx, clock.Now())
		if err != nil {
			t.Fatal(err)
		}
		completions, completionRetry, err := n.Queue.CompletionHeads(ctx, clock.Now())
		if err != nil || len(completions) != 0 {
			t.Fatalf("attempt %d: completions due=%d, err=%v", attempt+1, len(completions), err)
		}
		submissions, oldest, submissionRetry, err := n.Queue.SubmissionHeads(ctx, clock.Now())
		if err != nil || len(submissions) != 0 {
			t.Fatalf("attempt %d: submissions due=%d, err=%v", attempt+1, len(submissions), err)
		}
		if attempt == 5 {
			if failures.Total() != 0 {
				t.Fatalf("acknowledged conflict still counted: %v", failures)
			}
			if oldest != nil || !completionRetry.IsZero() || !submissionRetry.IsZero() {
				t.Fatalf("acknowledged webhooks still pending")
			}
			break
		}
		if failures.Total() != 1 || failures["receiver_http_409"] != 1 {
			t.Fatalf("attempt %d: expected one pending conflict, got %v", attempt+1, failures)
		}
		backoff := 5 * time.Second << attempt
		retryAt := clock.Now().Add(backoff)
		if !completionRetry.Equal(retryAt) || !submissionRetry.Equal(retryAt) {
			t.Fatalf("attempt %d: retry at %v / %v, want %v", attempt+1, completionRetry, submissionRetry, retryAt)
		}
		clock.Advance(backoff)
		if attempt == 4 {
			up.Store(true)
		}
	}
}

func TestRegisteringSameURLBypassesWebhookBackoff(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock,
		NotifyAllow: []string{"127.0.0.0/8"}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	var up atomic.Bool
	got := make(chan receivedWebhook, 4)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e receivedWebhook
		_ = json.NewDecoder(r.Body).Decode(&e)
		if !up.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		got <- e
	}))
	defer hook.Close()
	handler := n.HandlerWith(api.Options{Token: "t"})
	register := func(name, event string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPut, "/api/notify/receivers/p/"+name,
			strings.NewReader(`{"url":"`+hook.URL+`","event":"`+event+`"}`))
		req.Header.Set("Authorization", "Bearer t")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("register %s: HTTP %d %s", name, w.Code, w.Body.String())
		}
	}
	register("completion", contract.EventCompleted)
	register("submission", contract.EventSubmitted)
	job := newWebhookJob(t, n.Queue, "completion")
	if _, err := n.Queue.Cancel(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	stop := runWebhooks(t, n.Queue, clock, hook)
	defer stop()
	failed := map[string]string{}
	for range 2 {
		e := requireWebhook(t, got, "failed webhook")
		failed[e.Event] = e.ID
	}
	stop()

	q := &submissionSnapshot{Queue: n.Queue, read: make(chan struct{})}
	stop = runWebhooks(t, q, clock, hook)
	defer stop()
	requireWebhook(t, q.read, "startup delivery pass during backoff")
	up.Store(true)
	for _, target := range []struct{ name, event string }{
		{"completion", contract.EventCompleted},
		{"submission", contract.EventSubmitted},
	} {
		register(target.name, target.event)
		e := requireWebhook(t, got, "retry after same-URL re-registration")
		if e.Event != target.event || e.ID != failed[e.Event] {
			t.Fatalf("re-registration of %s produced %+v, previous deliveries %v", target.name, e, failed)
		}
	}
}
