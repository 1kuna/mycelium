package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
)

func TestScopedQueueCredentialsPersistOnlyDigest(t *testing.T) {
	q, clock, owner := retentionFixture(t)
	ctx := t.Context()
	reader, id := issueTestCredential(t, owner, "alpha", "read")
	digest := sha256.Sum256([]byte(reader.Token))
	var stored []byte
	if err := q.db.QueryRow("SELECT digest FROM scoped_credentials WHERE id=?", id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, digest[:]) {
		t.Fatal("queue did not persist the credential digest")
	}
	dbPath, root, storeRoot := strings.TrimSuffix(q.lock.Name(), ".lock"), q.root, q.files.root
	open := func() (*Queue, *httptest.Server) {
		reopened, err := Open(dbPath, root, clock, WithFileStore(storeRoot, 1<<20, true))
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(API{Queue: reopened, Token: owner.Token}.Handler())
		t.Cleanup(func() { server.Close(); reopened.Close() })
		owner.URL, reader.URL = server.URL, server.URL
		return reopened, server
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q, server := open()
	if err := reader.Call(ctx, http.MethodGet, "/api/status", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := owner.Call(ctx, http.MethodDelete, "/api/credentials/"+id, nil, nil); err != nil {
		t.Fatal(err)
	}
	requireScopeStatus(t, reader.Call(ctx, http.MethodGet, "/api/status", nil, nil), http.StatusUnauthorized)
	server.Close()
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	open()
	requireScopeStatus(t, reader.Call(ctx, http.MethodGet, "/api/status", nil, nil), http.StatusUnauthorized)
}

func TestScopedQueueCredentialsRevocationFencesQueuedWork(t *testing.T) {
	q, _, owner := retentionFixture(t)
	c, id := issueTestCredential(t, owner, "alpha", "read", "control")
	digest := sha256.Sum256([]byte(c.Token))
	grant, found := q.scopedCredentials.byDigest.Load(digest)
	if !found {
		t.Fatal("issued credential did not become active")
	}
	pending := context.WithValue(t.Context(), scopedCredentialKey{}, grant)
	if err := owner.Call(t.Context(), http.MethodDelete, "/api/credentials/"+id, nil, nil); err != nil {
		t.Fatal(err)
	}
	err := q.updateRequest(pending, func() error {
		t.Error("a revoked credential ran a queued write")
		return nil
	}, nil)
	requireScopeStatus(t, err, http.StatusUnauthorized)
}

func TestSharedQueueMemberScopedCredentialHandover(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	dir := t.TempDir()
	first := startProofMember(t, dir, "first", "127.0.0.1:0", pg.dsn)
	turn := proofLeader(t, a, first, 0)
	second := startProofMember(t, dir, "second", "127.0.0.1:0", pg.dsn)
	s := proofSpec("scoped-handover")
	s.Project = "alpha"
	job := proofSubmit(t, first.client, s)
	reader, id := issueTestCredential(t, first.client, "alpha", "read")
	reader.URL = second.client.URL
	if _, err := reader.GetJob(t.Context(), job.ID); err != nil {
		t.Fatal("scoped request did not reach the coordinator:", err)
	}
	requireScopeStatus(t, reader.Call(t.Context(), http.MethodGet, sharedReplicaPath, nil, nil), http.StatusForbidden)
	requireScopeStatus(t, reader.Call(t.Context(), http.MethodPost, sharedTurnPath, nil, nil), http.StatusForbidden)
	first.stop(t, syscall.SIGTERM)
	proofLeader(t, a, second, turn.number)
	if _, err := reader.GetJob(t.Context(), job.ID); err != nil {
		t.Fatal("credential did not survive handover:", err)
	}
	if err := second.client.Call(t.Context(), http.MethodDelete, "/api/credentials/"+id, nil, nil); err != nil {
		t.Fatal(err)
	}
	requireScopeStatus(t, reader.Call(t.Context(), http.MethodGet, "/api/status", nil, nil), http.StatusUnauthorized)
}
