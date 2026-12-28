package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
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

type submissionSnapshot struct {
	contract.Queue
	read chan struct{}
	once sync.Once
}

func (q *submissionSnapshot) SubmissionHeads(ctx context.Context, now time.Time) ([]contract.SubmissionDelivery, *contract.SubmissionDelivery, time.Time, error) {
	heads, oldest, retry, err := q.Queue.SubmissionHeads(ctx, now)
	q.once.Do(func() { close(q.read) })
	return heads, oldest, retry, err
}

func TestSubmissionWebhookSurvivesQueueRestart(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	allow := []string{"127.0.0.0/8"}
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, NotifyAllow: allow}
	open := func() (*QueueNode, *httptest.Server, func()) {
		t.Helper()
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s := httptest.NewServer(n.HandlerWith(api.Options{Token: "test-token"}))
		closeQueue := sync.OnceFunc(func() {
			s.Close()
			if err := n.Close(); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(closeQueue)
		return n, s, closeQueue
	}
	type delivery struct {
		target string
		body   []byte
	}
	received := make(chan delivery, 16)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received <- delivery{r.URL.Path, body}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer hook.Close()

	call := func(s *httptest.Server, method, path, body string, want int) []byte {
		t.Helper()
		req, err := http.NewRequest(method, s.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer test-token")
		res, err := s.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		out, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s %s: %d %s (%v)", method, path, res.StatusCode, out, err)
		}
		return out
	}
	register := func(s *httptest.Server, project, target, filter string) {
		t.Helper()
		call(s, http.MethodPut, "/api/notify/receivers/"+project+"/"+target,
			`{"url":"`+hook.URL+"/"+target+`","event":"submitted"`+filter+`}`, http.StatusOK)
	}
	submit := func(s *httptest.Server, project, key string) contract.Job {
		t.Helper()
		data := call(s, http.MethodPost, "/api/jobs",
			`{"name":"tiny","project":"`+project+`","submission_key":"`+key+`","class":"experiment","run":{"command":["true"]}}`,
			http.StatusOK)
		var job contract.Job
		if err := json.Unmarshal(data, &job); err != nil {
			t.Fatal(err)
		}
		return job
	}
	start := func(n *QueueNode) func() {
		t.Helper()
		run, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		queue := &submissionSnapshot{Queue: n.Queue, read: make(chan struct{})}
		go func() {
			defer close(done)
			if err := api.Deliver(run, queue, "", allow, clock); err != nil {
				t.Error(err)
			}
		}()
		stop := func() { cancel(); <-done }
		t.Cleanup(stop)
		select {
		case <-queue.read:
		case <-time.After(5 * time.Second):
			t.Fatal("delivery loop did not read the startup snapshot")
		}
		return stop
	}
	expect := func(job contract.Job) {
		t.Helper()
		select {
		case got := <-received:
			want := map[string]string{
				"delivery_id": "job-submission/" + job.ID + "/watch",
				"event":       "submitted", "job_id": job.ID,
				"project": "test-project", "class": "experiment",
				"submitted_at": clock.Now().Format(time.RFC3339Nano),
			}
			var body map[string]string
			if err := json.Unmarshal(got.body, &body); err != nil {
				t.Fatal(err)
			}
			if got.target != "/watch" || !maps.Equal(body, want) {
				t.Fatalf("expected /watch %v, got %s %s", want, got.target, got.body)
			}
			t.Logf("received %s", got.body)
		case <-time.After(5 * time.Second):
			t.Fatalf("no submission webhook for %s", job.ID)
		}
	}

	_, srv, closeQueue := open()
	_ = submit(srv, "test-project", "before-registration")
	register(srv, "test-project", "watch", `,"class":"experiment"`)
	register(srv, "test-project", "production-only", `,"class":"production"`)
	register(srv, "another-project", "other", "")
	job := submit(srv, "test-project", "tiny-first")
	if replay := submit(srv, "test-project", "tiny-first"); replay.ID != job.ID {
		t.Fatalf("key replay created %s, want %s", replay.ID, job.ID)
	}

	// The first submission committed with no delivery loop running.
	closeQueue()
	first, _, closeQueue := open()
	stop := start(first)
	expect(job)
	stop() // an in-flight POST must finish and have its outcome recorded
	closeQueue()

	reopened, srv, _ := open()
	if pending, oldest, _, err := reopened.Queue.SubmissionHeads(ctx, clock.Now()); err != nil || len(pending) != 0 || oldest != nil {
		t.Fatalf("recorded delivery is still pending after restart: %+v (%v)", pending, err)
	}
	stop = start(reopened)
	job = submit(srv, "test-project", "tiny-after-restart")
	expect(job)
	stop()
	select {
	case extra := <-received:
		t.Fatalf("unexpected delivery after restart: %s %s", extra.target, extra.body)
	default:
	}
}

func TestWebhookFailuresAreVisibleAndExpireAcrossRestart(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 123, time.UTC))
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock}
	open := func() (*QueueNode, func()) {
		t.Helper()
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		closeQueue := sync.OnceFunc(func() {
			if err := n.Close(); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(closeQueue)
		return n, closeQueue
	}
	got := make(chan receivedWebhook, 8)
	var up atomic.Bool
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e receivedWebhook
		_ = json.NewDecoder(r.Body).Decode(&e)
		got <- e
		if !up.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer hook.Close()

	n, closeQueue := open()
	if err := n.Queue.SetReceiver(ctx, "p", "complete", contract.Receiver{URL: hook.URL}); err != nil {
		t.Fatal(err)
	}
	if err := n.Queue.SetReceiver(ctx, "p", "watch", contract.Receiver{URL: hook.URL, Event: contract.EventSubmitted}); err != nil {
		t.Fatal(err)
	}
	job := newWebhookJob(t, n.Queue, "complete")
	if _, err := n.Queue.Cancel(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	stop := runWebhooks(t, n.Queue, clock, hook)
	defer stop()
	requireWebhook(t, got, "first failure")
	requireWebhook(t, got, "second failure")
	stop() // wait for both failures to be durable
	status := func(n *QueueNode, path string) []byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer test-token")
		w := httptest.NewRecorder()
		n.HandlerWith(api.Options{Token: "test-token"}).ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("%s got HTTP %d", path, w.Code)
		}
		return w.Body.Bytes()
	}
	var report contract.HealthReport
	if err := json.Unmarshal(status(n, "/api/health"), &report); err != nil {
		t.Fatal(err)
	}
	if report.Webhooks == nil || report.Webhooks.SubmissionRetrying != 1 || report.Webhooks.CompletionRetrying != 1 {
		t.Fatalf("health report missed both webhook failures: %+v", report.Webhooks)
	}
	if report.Webhooks.SubmissionCauses["receiver_http_503"] != 1 || report.Webhooks.CompletionCauses["receiver_http_503"] != 1 {
		t.Fatalf("missing public delivery causes: %+v", report.Webhooks)
	}
	if body := status(n, "/api/status"); !bytes.Contains(body, []byte("webhook_retrying")) {
		t.Fatal("status missed the webhook failures")
	}
	if body := status(n, "/api/status?sections=alerts"); !bytes.Contains(body, []byte("Webhook delivery retrying")) {
		t.Fatal("the web page's alerts missed the webhook failures")
	}

	for _, class := range []string{"production", ""} {
		if err := n.Queue.SetReceiver(ctx, "p", "watch", contract.Receiver{
			URL: hook.URL, Event: contract.EventSubmitted, Class: class,
		}); err != nil {
			t.Fatal(err)
		}
		want := 0
		if class == "" {
			want = 1
		}
		if err := json.Unmarshal(status(n, "/api/health"), &report); err != nil {
			t.Fatal(err)
		}
		if report.Webhooks == nil || report.Webhooks.SubmissionRetrying != want || report.Webhooks.CompletionRetrying != 1 {
			t.Fatalf("class %q: health webhook counts %+v, want %d submission and 1 completion", class, report.Webhooks, want)
		}
		if body := status(n, "/api/status"); !bytes.Contains(body, []byte(fmt.Sprintf("(%d submission, 1 completion)", want))) {
			t.Fatalf("class %q: status missed the retry counts", class)
		}
	}

	closeQueue()
	clock.Advance(contract.WebhookRetention)
	up.Store(true)
	reopened, _ := open()
	fresh := newWebhookJob(t, reopened.Queue, "complete")
	if _, err := reopened.Queue.Cancel(ctx, fresh.ID); err != nil {
		t.Fatal(err)
	}
	stop = runWebhooks(t, reopened.Queue, clock, hook)
	defer stop()
	want := map[string]string{
		"job-completion/" + fresh.ID:            contract.EventCompleted,
		"job-submission/" + fresh.ID + "/watch": contract.EventSubmitted,
	}
	for len(want) > 0 {
		e := requireWebhook(t, got, "fresh delivery after the restart")
		if event, ok := want[e.ID]; !ok || e.Event != event || e.JobID != fresh.ID {
			t.Fatalf("unexpected webhook after restart: %+v, still want %v", e, want)
		}
		delete(want, e.ID)
	}
	stop()
	if heads, oldest, _, err := reopened.Queue.SubmissionHeads(ctx, clock.Now()); err != nil || len(heads) != 0 || oldest != nil {
		t.Fatalf("expired submission debt remained after restart: heads=%d oldest=%v err=%v", len(heads), oldest, err)
	}
	if body := status(reopened, "/api/health"); bytes.Contains(body, []byte("retrying")) {
		t.Fatal("health still counted expired failures")
	}
}
