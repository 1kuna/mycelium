package myce

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestScopedResponseRevocationBeforePublication(t *testing.T) {
	scope := &scopedCredential{revoked: make(chan struct{})}
	raw := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/status", nil).WithContext(t.Context())
	w, request, finish := fenceScopedResponse(raw, r, scope)
	defer finish()
	close(scope.revoked)
	select {
	case <-request.Context().Done():
	case <-time.After(testWaitTimeout):
		t.Fatal("revocation did not cancel the admitted observation")
	}
	w.Header().Set("ETag", "private-projection")
	respond(w, "private-projection", nil)
	if raw.Code != http.StatusUnauthorized || raw.Header().Get("ETag") != "" ||
		raw.Header().Get("Cache-Control") != "no-store" || strings.Contains(raw.Body.String(), "private-projection") {
		t.Fatal("revocation did not fence publication")
	}
}

type blockedScopedWrite struct {
	http.ResponseWriter
	entered, deadline chan struct{}
}

func (w *blockedScopedWrite) Write([]byte) (int, error) {
	close(w.entered)
	<-w.deadline
	return 0, errors.New("write deadline")
}

func (w *blockedScopedWrite) SetWriteDeadline(time.Time) error {
	close(w.deadline)
	return nil
}

func TestScopedResponseRevocationInterruptsBlockedTransfer(t *testing.T) {
	scope := &scopedCredential{revoked: make(chan struct{})}
	raw := &blockedScopedWrite{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
	r := httptest.NewRequest(http.MethodGet, "/api/files/blobs/example", nil).WithContext(t.Context())
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		w, _, finish := fenceScopedResponse(raw, r, scope)
		defer finish()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("fixture"))
	}()
	select {
	case <-raw.entered:
	case <-time.After(testWaitTimeout):
		t.Fatal("fixture did not enter the blocked write")
	}
	close(scope.revoked)
	select {
	case got := <-done:
		if got != http.ErrAbortHandler {
			t.Fatalf("partial transfer was not aborted: %v", got)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("revocation did not interrupt the blocked write")
	}
}
