package dev

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
)

type receivedWebhook struct {
	ID          string    `json:"delivery_id"`
	Event       string    `json:"event"`
	JobID       string    `json:"job_id"`
	SubmittedAt time.Time `json:"submitted_at"`
	FinishedAt  time.Time `json:"finished_at"`
}

func runWebhooks(t *testing.T, q contract.Queue, clock contract.Clock, receiver *httptest.Server) func() {
	t.Helper()
	addr, _, err := net.SplitHostPort(receiver.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- api.Deliver(ctx, q, "", []string{addr}, clock) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return stop
}

func newWebhookJob(t *testing.T, q contract.Queue, target string) contract.Job {
	t.Helper()
	job, err := q.Submit(context.Background(), contract.SubmitRequest{
		Spec:         contract.Spec{Name: "webhook-test", Project: "p", Run: contract.RunSpec{Command: []string{"true"}}},
		NotifyTarget: target,
	})
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func requireWebhook[T any](t *testing.T, got <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-got:
		return value
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func TestSlowSubmissionReceiverDoesNotDelayOtherWebhooks(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	dead, release := make(chan receivedWebhook, 64), make(chan struct{})
	healthy, completed := make(chan receivedWebhook, 2), make(chan receivedWebhook, 2)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e receivedWebhook
		_ = json.NewDecoder(r.Body).Decode(&e)
		switch r.URL.Path {
		case "/dead":
			dead <- e
			<-release
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/healthy":
			healthy <- e
		case "/completed":
			completed <- e
		}
	}))
	defer hook.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	register := func(name, event string) {
		t.Helper()
		if err := n.Queue.SetReceiver(ctx, "p", name, contract.Receiver{URL: hook.URL + "/" + name, Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	register("dead", contract.EventSubmitted)
	register("completed", "completed")
	job := newWebhookJob(t, n.Queue, "completed")
	for range 32 {
		newWebhookJob(t, n.Queue, "")
	}
	stop := runWebhooks(t, n.Queue, clock, hook)
	defer func() { unblock(); stop() }()
	blocked := requireWebhook(t, dead, "slow submission POST")
	if blocked.ID != "job-submission/"+job.ID+"/dead" {
		t.Fatalf("first dead-receiver POST was %q", blocked.ID)
	}

	register("healthy", contract.EventSubmitted)
	newJob := newWebhookJob(t, n.Queue, "")
	clock.Advance(time.Second)
	if _, err := n.Queue.Cancel(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	sub := requireWebhook(t, healthy, "healthy submission while the dead receiver is in flight")
	completion := requireWebhook(t, completed, "completion while its submission is in flight")
	if sub.ID != "job-submission/"+newJob.ID+"/healthy" {
		t.Fatalf("unexpected healthy submission %+v", sub)
	}
	if completion.ID != "job-completion/"+job.ID || completion.Event != "completed" ||
		!completion.FinishedAt.Equal(clock.Now()) || !blocked.SubmittedAt.Before(completion.FinishedAt) {
		t.Fatalf("completion and submission lack their ordering information: %+v %+v", completion, blocked)
	}
	select {
	case e := <-dead:
		t.Fatalf("an already busy receiver got another POST: %+v", e)
	default:
	}
}

type failedCompletionWrite struct {
	contract.Queue
	fail   atomic.Bool
	failed chan struct{}
	once   sync.Once
}

func (q *failedCompletionWrite) SetSetting(ctx context.Context, key string, data []byte) error {
	if key == contract.SettingNotifyDeliveries && q.fail.Load() {
		q.once.Do(func() { close(q.failed) })
		return errors.New("injected completion outcome write failure")
	}
	return q.Queue.SetSetting(ctx, key, data)
}

func TestCompletionWriteBlocksSubmissionUntilDurable(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock}
	open := func() (*QueueNode, func()) {
		t.Helper()
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		close := sync.OnceFunc(func() {
			if err := n.Close(); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(close)
		return n, close
	}

	n, closeQueue := open()
	got := make(chan receivedWebhook, 8)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e receivedWebhook
		_ = json.NewDecoder(r.Body).Decode(&e)
		got <- e
	}))
	defer hook.Close()
	if err := n.Queue.SetReceiver(ctx, "p", "complete", contract.Receiver{URL: hook.URL}); err != nil {
		t.Fatal(err)
	}
	j := newWebhookJob(t, n.Queue, "complete")
	if _, err := n.Queue.Cancel(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	q := &failedCompletionWrite{Queue: n.Queue, failed: make(chan struct{})}
	q.fail.Store(true)
	stop := runWebhooks(t, q, clock, hook)
	if e := requireWebhook(t, got, "the completion accepted by the receiver"); e.ID != "job-completion/"+j.ID {
		t.Fatalf("first webhook was %+v", e)
	}
	requireWebhook(t, q.failed, "the failed ack write")
	if err := n.Queue.SetReceiver(ctx, "p", "watch", contract.Receiver{URL: hook.URL, Event: contract.EventSubmitted}); err != nil {
		t.Fatal(err)
	}
	pending := newWebhookJob(t, n.Queue, "")
	select {
	case e := <-got:
		t.Fatalf("sent a webhook before saving the previous outcome: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}
	q.fail.Store(false)
	clock.Advance(5 * time.Second)
	if e := requireWebhook(t, got, "the submission after the write barrier cleared"); e.ID != "job-submission/"+pending.ID+"/watch" {
		t.Fatalf("webhook after write recovery was %+v", e)
	}
	var outcomes map[string]contract.WebhookOutcome
	raw, err := q.Setting(ctx, contract.SettingNotifyDeliveries)
	if err != nil || json.Unmarshal(raw, &outcomes) != nil || !outcomes[j.ID].Delivered {
		t.Fatalf("completion receipt was missing when the next POST arrived")
	}
	stop()
	closeQueue()

	reopened, _ := open()
	next := newWebhookJob(t, reopened.Queue, "")
	stop = runWebhooks(t, reopened.Queue, clock, hook)
	if e := requireWebhook(t, got, "delivery from the restarted queue"); e.ID != "job-submission/"+next.ID+"/watch" {
		t.Fatalf("restart sent %+v before the new submission", e)
	}
	stop()
	select {
	case extra := <-got:
		t.Fatalf("restart repeated an acknowledged webhook: %+v", extra)
	default:
	}
}

func TestWebhookBackoffDoesNotBlockNextJob(t *testing.T) {
	for _, event := range []string{contract.EventSubmitted, contract.EventCompleted} {
		t.Run(event, func(t *testing.T) {
			ctx := context.Background()
			clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 123, time.UTC))
			n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock})
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close()

			first := ""
			got := make(chan receivedWebhook, 4)
			var recovered atomic.Bool
			hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var e receivedWebhook
				_ = json.NewDecoder(r.Body).Decode(&e)
				if e.JobID == first && !recovered.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				got <- e
			}))
			defer hook.Close()
			if err := n.Queue.SetReceiver(ctx, "p", "watch", contract.Receiver{URL: hook.URL, Event: event}); err != nil {
				t.Fatal(err)
			}
			submit := func() contract.Job {
				t.Helper()
				if event == contract.EventSubmitted {
					return newWebhookJob(t, n.Queue, "")
				}
				job := newWebhookJob(t, n.Queue, "watch")
				if _, err := n.Queue.Cancel(ctx, job.ID); err != nil {
					t.Fatal(err)
				}
				return job
			}
			first = submit().ID
			stop := runWebhooks(t, n.Queue, clock, hook)
			defer stop()
			failed := requireWebhook(t, got, "the first job's failed delivery")
			stop() // persist the failure before introducing the next job

			clock.Advance(time.Second)
			second := submit()
			stop = runWebhooks(t, n.Queue, clock, hook)
			defer stop()
			if e := requireWebhook(t, got, "the second job during the first job's backoff"); e.JobID != second.ID {
				t.Fatalf("expected delivery for %s, got %+v", second.ID, e)
			}
			recovered.Store(true)
			clock.Advance(4 * time.Second)
			if e := requireWebhook(t, got, "the first job at its retry deadline"); e.ID != failed.ID {
				t.Fatalf("expected retry of %s, got %+v", failed.ID, e)
			}
		})
	}
}

func TestCompletionReceiptSurvivesRetentionIncrease(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	db := filepath.Join(t.TempDir(), "queue.db")
	open := func(retention time.Duration) (*QueueNode, func()) {
		t.Helper()
		n, err := NewQueue(QueueConfig{DB: db, Clock: clock, Retention: retention})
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
	got := make(chan receivedWebhook, 4)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e receivedWebhook
		_ = json.NewDecoder(r.Body).Decode(&e)
		got <- e
	}))
	defer hook.Close()

	n, closeQueue := open(time.Hour)
	if err := n.Queue.SetReceiver(ctx, "p", "watch", contract.Receiver{URL: hook.URL}); err != nil {
		t.Fatal(err)
	}
	submit := func(n *QueueNode) contract.Job {
		t.Helper()
		job := newWebhookJob(t, n.Queue, "watch")
		if _, err := n.Queue.Cancel(ctx, job.ID); err != nil {
			t.Fatal(err)
		}
		return job
	}
	expect := func(job contract.Job) {
		t.Helper()
		if e := requireWebhook(t, got, "completion for "+job.ID); e.JobID != job.ID {
			t.Fatalf("expected completion for %s, got %+v", job.ID, e)
		}
	}
	first := submit(n)
	stop := runWebhooks(t, n.Queue, clock, hook)
	defer stop()
	expect(first)
	stop()
	closeQueue()

	clock.Advance(2 * time.Hour)
	n, closeQueue = open(time.Hour)
	view, err := n.Queue.View(ctx)
	if err != nil || len(view.Jobs) != 0 {
		t.Fatalf("short retention did not hide the acknowledged job: %d visible jobs, %v", len(view.Jobs), err)
	}
	second := submit(n)
	stop = runWebhooks(t, n.Queue, clock, hook)
	defer stop()
	expect(second) // a pass under the short retention has finished pruning
	stop()
	closeQueue()

	n, _ = open(contract.WebhookRetention)
	third := submit(n)
	stop = runWebhooks(t, n.Queue, clock, hook)
	defer stop()
	expect(third)
	stop()
	select {
	case e := <-got:
		t.Fatalf("retention increase replayed an acknowledged completion: %+v", e)
	default:
	}
}

func TestCompletionWebhookOmitsSubmissionKey(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	got := make(chan map[string]json.RawMessage, 1)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var fields map[string]json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&fields)
		got <- fields
	}))
	defer hook.Close()
	if err := n.Queue.SetReceiver(ctx, "p", "watch", contract.Receiver{URL: hook.URL}); err != nil {
		t.Fatal(err)
	}
	job, err := n.Queue.Submit(ctx, contract.SubmitRequest{
		Spec: contract.Spec{Name: "webhook-test", Project: "p", SubmissionKey: "opaque-caller-key",
			Run: contract.RunSpec{Command: []string{"true"}}},
		NotifyTarget: "watch",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Queue.Cancel(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	stop := runWebhooks(t, n.Queue, clock, hook)
	defer stop()
	fields := requireWebhook(t, got, "completion payload")
	if fields["key"] != nil || fields["submission_key"] != nil {
		t.Fatal("completion payload exposed the submission key")
	}
	var id string
	if err := json.Unmarshal(fields["job_id"], &id); err != nil || id != job.ID {
		t.Fatalf("completion payload did not identify job %s: %q (%v)", job.ID, id, err)
	}
}
