package dev

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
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
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	allow := []string{"127.0.0.0/8", "::1"}
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, NotifyAllow: allow})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var mu sync.Mutex
	up, got := true, map[string]int{}
	rcv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e struct {
			ID string `json:"delivery_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&e)
		mu.Lock()
		defer mu.Unlock()
		got[e.ID]++
		if !up {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer rcv.Close()
	count := func(prefix string) (n int) {
		mu.Lock()
		defer mu.Unlock()
		for id, c := range got {
			if strings.HasPrefix(id, prefix) {
				n += c
			}
		}
		return n
	}
	srv := httptest.NewServer(n.HandlerWith(api.Options{Token: "t"}))
	defer srv.Close()
	register := func(name, event string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPut, srv.URL+"/api/notify/receivers/p/"+name, strings.NewReader(`{"url":"`+rcv.URL+`/hook","event":"`+event+`"}`))
		req.Header.Set("Authorization", "Bearer t")
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("register: %d", res.StatusCode)
		}
	}
	register("agent", "completed")
	register("watch", "submitted")
	done := make(chan error, 1)
	go func() { done <- api.Deliver(ctx, n.Queue, "", allow, clock) }()
	defer func() { stop(); <-done }()

	mu.Lock()
	up = false
	mu.Unlock()
	j, err := n.Queue.Submit(ctx, contract.SubmitRequest{Spec: contract.Spec{Name: "t", Project: "p",
		Run: contract.RunSpec{Command: []string{"true"}}}, NotifyTarget: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Queue.Cancel(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	completion := "job-completion/" + j.ID
	submission := "job-submission/" + j.ID + "/watch"
	wait := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("never: %s", what)
			}
			clock.Advance(time.Hour) // past any retry backoff
			time.Sleep(5 * time.Millisecond)
		}
	}
	wait("five failed attempts for both events", func() bool { return count(completion) >= 5 && count(submission) >= 5 })
	completed, submitted := count(completion), count(submission)
	mu.Lock()
	up = true
	mu.Unlock()
	wait("delivery after recovery", func() bool { return count(completion) > completed && count(submission) > submitted })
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
		if strings.HasPrefix(e.ID, "receiver-canary/") {
			return
		}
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
