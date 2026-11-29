package myce

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

// Use a real coordinator and the follower's HTTP routing and proxy. Block on
// the follower's client writer, after the coordinator has sent the payload.
func TestSharedQueueScopedFollowerRevocationInterruptsBlockedTransfer(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	dir := t.TempDir()
	leader := startProofMember(t, dir, "coordinator", "127.0.0.1:0", pg.dsn)
	proofLeader(t, a, leader, 0)
	follower, err := OpenSharedQueueMember(t.Context(), SharedQueueMemberConfig{
		Postgres: pg.dsn, Database: filepath.Join(dir, "follower", "queue.db"),
		Checkpoints: filepath.Join(dir, "checkpoints"), FileStore: filepath.Join(dir, "files"),
		Token: leader.client.Token, Endpoint: "http://127.0.0.1:1", Clock: RealClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = follower.Close() })
	reader, id := issueTestCredential(t, leader.client, "alpha", "read")
	recorder := httptest.NewRecorder()
	raw := &blockedScopedWrite{recorder, make(chan struct{}), make(chan struct{})}
	r := httptest.NewRequest(http.MethodGet, "/api/status", nil).WithContext(t.Context())
	r.Header.Set("Authorization", "Bearer "+reader.Token)
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		follower.ServeHTTP(raw, r)
	}()
	select {
	case <-raw.entered:
	case <-time.After(testWaitTimeout):
		t.Fatal("follower did not reach its client write")
	}
	if recorder.Code != http.StatusOK || recorder.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("follower did not start a scoped response: HTTP %d", recorder.Code)
	}
	if err := leader.client.Call(t.Context(), http.MethodDelete, "/api/credentials/"+id, nil, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got != http.ErrAbortHandler {
			t.Fatalf("partial follower transfer was not aborted: %v", got)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("revocation did not interrupt the follower's blocked write")
	}
	next := httptest.NewRecorder()
	follower.ServeHTTP(next, r.Clone(t.Context()))
	if next.Code != http.StatusUnauthorized || next.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("new request after revocation: HTTP %d", next.Code)
	}
}
