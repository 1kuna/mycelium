package scenario

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/dev"
)

func TestWorkerSettlesCompletionAcrossQueueRestart(t *testing.T) {
	t.Parallel()
	hook := filepath.Join(t.TempDir(), "health-hook")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\nexit 3\n"), 0700); err != nil {
		t.Fatal(err)
	}
	committed := make(chan int, 1)
	restarted := make(chan struct{})
	release := sync.OnceFunc(func() { close(restarted) })
	var gate sync.Mutex
	var completing bool
	l := newLiveConfigured(t, nil, dev.QueueConfig{Hook: hook}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/workers/checkin":
				gate.Lock()
				if !completing {
					defer gate.Unlock()
					next.ServeHTTP(w, r)
					return
				}
				gate.Unlock()
				// A check-in can learn about a committed result even when
				// its completion reply is still held. Delay that check-in
				// so the reopened queue has to settle the attempt.
				select {
				case <-r.Context().Done():
					return
				case <-restarted:
					next.ServeHTTP(w, r)
				}
				return
			case "/api/workers/complete":
			default:
				next.ServeHTTP(w, r)
				return
			}
			gate.Lock()
			if completing {
				gate.Unlock()
				next.ServeHTTP(w, r)
				return
			}
			completing = true
			rec := httptest.NewRecorder()
			next.ServeHTTP(rec, r)
			gate.Unlock()
			committed <- rec.Code
			select {
			case <-r.Context().Done():
			case <-restarted:
				http.Error(w, "completion reply lost during restart", http.StatusBadGateway)
			}
		})
	})
	defer release()
	waitForFailingHook := func() {
		t.Helper()
		l.eventually("queue reports the failed health check", func() bool {
			var health contract.HealthReport
			if err := l.c.Call(l.ctx, http.MethodGet, "/api/health", nil, &health); err != nil {
				t.Fatal(err)
			}
			return health.HookRetrying
		})
	}
	waitForFailingHook()
	s := command("sh", "-ec", "printf winner > result.txt", l.marker)
	s.WorkerData = contract.WorkerDataEphemeral
	s.Outputs = map[string]string{"result.txt": "result.txt"}
	j := l.submit(s)
	select {
	case status := <-committed:
		if status < 200 || status >= 300 {
			t.Fatalf("initial completion returned HTTP %d", status)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("worker did not complete while the health check was failing")
	}
	l.closeQueue()
	l.openQueue()
	release()
	waitForFailingHook()
	l.eventually("original worker receives release and confirms deletion", func() bool {
		return l.job(j.ID).WorkerDataDeletions[1].Verified
	})
	got := l.job(j.ID)
	if got.State != contract.StateSucceeded || got.Attempt != 1 || got.Starts != 1 || l.result(got) != "winner" {
		t.Fatalf("completion after restart: %s attempt %d, %d starts", got.State, got.Attempt, got.Starts)
	}
}
