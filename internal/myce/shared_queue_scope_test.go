package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestSharedQueueScopedFollowerRefusesDownloads(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	dir := t.TempDir()
	leader := startProofMember(t, dir, "coordinator", "127.0.0.1:0", pg.dsn)
	proofLeader(t, a, leader, 0)
	var forwarded atomic.Bool
	follower, err := OpenSharedQueueMember(t.Context(), SharedQueueMemberConfig{
		Postgres: pg.dsn, Database: filepath.Join(dir, "follower", "queue.db"),
		Checkpoints: filepath.Join(dir, "checkpoints"), FileStore: filepath.Join(dir, "files"),
		Token: leader.client.Token, Endpoint: "http://127.0.0.1:1", Clock: RealClock{},
		peerTransport: proofRoundTrip(func(*http.Request) (*http.Response, error) {
			forwarded.Store(true)
			return nil, errors.New("unexpected scoped transfer")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = follower.Close() })
	reader, _ := issueTestCredential(t, leader.client, "alpha", "read")
	ref := FileRef{SHA256: strings.Repeat("a", 64)}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, "/api/files/blobs/"+ref.SHA256, nil).WithContext(t.Context())
		r.Header.Set("Authorization", "Bearer "+reader.Token)
		follower.ServeHTTP(w, r)
		var refusal struct{ Code string }
		err := json.Unmarshal(w.Body.Bytes(), &refusal)
		if err != nil || refusal.Code != scopedCoordinatorRequiredCode || w.Code != http.StatusServiceUnavailable ||
			w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Location") != "" ||
			w.Header().Get("X-Myce-Error-Code") != scopedCoordinatorRequiredCode {
			t.Fatalf("follower did not refuse scoped %s with a coordinator error: HTTP %d", method, w.Code)
		}
	}
	// Empty result downloads verify with HEAD, which has no error body on the
	// wire. Preserve the typed refusal so the file client also stops retrying.
	server := httptest.NewServer(follower)
	defer server.Close()
	reader.URL = server.URL
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	releaseCode(t, reader.HasFile(ctx, ref), scopedCoordinatorRequiredCode)
	if ctx.Err() != nil || forwarded.Load() {
		t.Fatal("scoped file probe retried a refusal or reached the peer transport")
	}
}
