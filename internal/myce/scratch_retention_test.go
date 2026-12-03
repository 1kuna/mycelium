package myce

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAttemptFilesBatchUsesReadLock(t *testing.T) {
	q, clock := fixture(t)
	finished := clock.Now().Add(-time.Hour)
	q.s.Jobs["job"] = &Job{
		ID:               "job",
		State:            "failed",
		Attempt:          1,
		Machine:          "fixture",
		ReleaseConfirmed: true,
		FinishedAt:       &finished,
	}

	q.mu.RLock()
	done := make(chan error, 1)
	go func() {
		_, err := q.attemptFilesBatch(t.Context(), AttemptFilesBatchRequest{
			Machine:  "fixture",
			Attempts: []Execution{{ID: "job", Attempt: 1}},
		})
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("attempt-files batch waited behind a read lock")
	}
	q.mu.RUnlock()
}

func TestAttemptFilesHandlerUsesReadLock(t *testing.T) {
	q, clock := fixture(t)
	finished := clock.Now().Add(-time.Hour)
	q.s.Jobs["job"] = &Job{
		ID:               "job",
		State:            "failed",
		Attempt:          1,
		Machine:          "fixture",
		ReleaseConfirmed: true,
		FinishedAt:       &finished,
	}
	handler := (API{Queue: q, Token: "test"}).Handler()
	request := httptest.NewRequest("POST", "/api/workers/attempt-files", strings.NewReader(`{"id":"job","attempt":1,"machine":"fixture"}`))
	request.Header.Set("Authorization", "Bearer test")
	request.Header.Set("X-Myce-Start-Gate", startGateProtocol)
	response := httptest.NewRecorder()

	q.mu.RLock()
	done := make(chan struct{})
	go func() {
		handler.ServeHTTP(response, request)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
		q.mu.RUnlock()
		t.Fatal("attempt-files handler waited behind a read lock")
	}
	q.mu.RUnlock()
	if response.Code != 200 {
		t.Fatalf("attempt-files response status = %d, want 200", response.Code)
	}
}
