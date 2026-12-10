package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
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

func (q *submissionSnapshot) PendingSubmissions(ctx context.Context) ([]contract.SubmissionDelivery, error) {
	pending, err := q.Queue.PendingSubmissions(ctx)
	q.once.Do(func() { close(q.read) })
	return pending, err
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
		if !bytes.Contains(body, []byte("receiver-canary/")) {
			received <- delivery{r.URL.Path, body}
		}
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
	expect := func(job contract.Job, key string) {
		t.Helper()
		select {
		case got := <-received:
			want := map[string]string{
				"delivery_id": "job-submission/" + job.ID + "/watch",
				"event":       "submitted", "job_id": job.ID, "key": key,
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
	expect(job, "tiny-first")
	stop() // an in-flight POST must finish and have its outcome recorded
	closeQueue()

	reopened, srv, _ := open()
	if pending, err := reopened.Queue.PendingSubmissions(ctx); err != nil || len(pending) != 0 {
		t.Fatalf("recorded delivery is still pending after restart: %+v (%v)", pending, err)
	}
	stop = start(reopened)
	job = submit(srv, "test-project", "tiny-after-restart")
	expect(job, "tiny-after-restart")
	stop()
	select {
	case extra := <-received:
		t.Fatalf("unexpected delivery after restart: %s %s", extra.target, extra.body)
	default:
	}
}
