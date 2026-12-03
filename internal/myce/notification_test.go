package myce

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNotificationReceiverCanaryAndRotation(t *testing.T) {
	q, _ := fixture(t)
	var accept atomic.Bool
	accept.Store(true)
	first := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !accept.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer first.Close()
	second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !accept.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer second.Close()

	q.notificationClient = func() *http.Client { return first.Client() }
	queueAPI := httptest.NewServer(API{Queue: q, Token: "secret"}.Handler())
	defer queueAPI.Close()
	queueClient := Client{URL: queueAPI.URL, Token: "secret"}
	if _, err := queueClient.RegisterNotificationReceiver(context.Background(), NotificationReceiverRequest{Project: "test", Name: "orchestrator", URL: first.URL}); err != nil {
		t.Fatal(err)
	}
	q.mu.RLock()
	old := q.notificationTarget("test", "orchestrator")
	q.mu.RUnlock()
	if old != first.URL {
		t.Fatal("first receiver was not committed after its canary")
	}

	accept.Store(false)
	q.notificationClient = func() *http.Client { return second.Client() }
	if _, err := q.RegisterNotificationReceiver(context.Background(), NotificationReceiverRequest{Project: "test", Name: "orchestrator", URL: second.URL}); err == nil {
		t.Fatal("failed rotation canary was accepted")
	}
	q.mu.RLock()
	stillOld := q.notificationTarget("test", "orchestrator")
	q.mu.RUnlock()
	if stillOld != first.URL {
		t.Fatal("failed rotation replaced the old receiver")
	}

	accept.Store(true)
	if _, err := q.RegisterNotificationReceiver(context.Background(), NotificationReceiverRequest{Project: "test", Name: "orchestrator", URL: second.URL}); err != nil {
		t.Fatal(err)
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	if got := q.notificationTarget("test", "orchestrator"); got != second.URL {
		t.Fatal("successful rotation did not replace the old receiver")
	}
}

func TestNotificationReceiverURLStaysOutOfStatus(t *testing.T) {
	q, _ := fixture(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer server.Close()
	q.notificationClient = func() *http.Client { return server.Client() }
	if _, err := q.RegisterNotificationReceiver(context.Background(), NotificationReceiverRequest{Project: "test", Name: "orchestrator", URL: server.URL}); err != nil {
		t.Fatal(err)
	}
	j := submit(t, q, spec("experiment"))
	if err := q.update(func() error {
		q.touchJob(j.ID)
		q.s.Jobs[j.ID].State = "succeeded"
		q.s.Jobs[j.ID].Completion = &CompletionState{WebhookTarget: "orchestrator"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	public, err := q.jobSnapshot(j.ID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(public)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), server.URL) {
		t.Fatal("receiver URL entered the job status reply")
	}
	if public.Completion == nil || public.Completion.WebhookTarget != "orchestrator" {
		t.Fatal("completion target was not retained as a public alias")
	}
}

func TestLegacyNotifySubmissionRemainsAccepted(t *testing.T) {
	q, _ := fixture(t)
	handler := API{Queue: q, Token: "secret"}.Handler()
	body, err := json.Marshal(spec("experiment"))
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/jobs", strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer secret")
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("legacy submission rejected with %d: %s", res.Code, res.Body.String())
	}
}

func TestCompletionDeliveryFindingAppearsInJobAndCompactStatus(t *testing.T) {
	q, c := fixture(t)
	j := submit(t, q, spec("experiment"))
	if err := q.update(func() error {
		q.touchJob(j.ID)
		now := c.Now()
		q.s.Jobs[j.ID].State = "succeeded"
		q.s.Jobs[j.ID].Completion = &CompletionState{WebhookTarget: "orchestrator", WebhookFailures: 1, WebhookRetryAt: &now}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	public, err := q.jobSnapshot(j.ID)
	if err != nil || public.Finding == nil || public.Finding.Code != "completion_notification_retrying" {
		t.Fatalf("job finding missing: %v %+v", err, public.Finding)
	}
	if finding := compactStatusFinding(t, q, "/api/status?jobs=recent", j.ID); finding == nil || finding.Code != "completion_notification_retrying" {
		t.Fatalf("compact status finding missing: %+v", finding)
	}
	if err := q.update(func() error {
		q.touchJob(j.ID)
		q.s.Jobs[j.ID].Completion.WebhookFailures = completionWebhookAttempts
		q.s.Jobs[j.ID].Completion.WebhookRetryAt = nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	public, err = q.jobSnapshot(j.ID)
	if err != nil || public.Finding == nil || public.Finding.Code != "completion_notification_exhausted" {
		t.Fatalf("exhausted job finding missing: %v %+v", err, public.Finding)
	}
}

func TestHealthAlertUsesRegisteredQueueReceiver(t *testing.T) {
	q, _ := fixture(t)
	deliveries := make(chan HealthAlert, 4)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var alert HealthAlert
		if err := json.NewDecoder(r.Body).Decode(&alert); err != nil {
			t.Errorf("decode health delivery: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		deliveries <- alert
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	q.notificationClient = func() *http.Client { return server.Client() }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { q.runHealthWebhooks(ctx); close(done) }()
	if err := q.update(func() error {
		e := HealthAlert{Kind: "host_degraded", Host: "test-host", At: q.clock.Now()}
		key := q.recordHealthAlert(e, false)
		q.s.Health.Conditions[key] = healthCondition{Since: q.clock.Now(), Active: true, Record: key}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RegisterNotificationReceiver(context.Background(), NotificationReceiverRequest{Project: "queue", Name: "health", URL: server.URL}); err != nil {
		t.Fatal(err)
	}
	<-deliveries // registration canary
	select {
	case alert := <-deliveries:
		if alert.Kind != "host_degraded" || alert.State != "open" {
			t.Fatalf("unexpected health alert: %+v", alert)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("registered health receiver did not receive the alert")
	}
	await(t, func() bool {
		q.mu.RLock()
		defer q.mu.RUnlock()
		return len(q.s.Health.Events) == 1 && q.s.Health.Events[0].Delivered
	})
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("health delivery worker did not stop")
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	if len(q.s.Health.Events) != 1 || !q.s.Health.Events[0].Delivered {
		t.Fatalf("health delivery was not acknowledged: %+v", q.s.Health.Events)
	}
}
