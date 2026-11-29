package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"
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
	if _, err := reader.GetJob(t.Context(), job.ID); err != nil {
		t.Fatal("scoped request failed on the coordinator:", err)
	}
	requireScopeStatus(t, reader.Call(t.Context(), http.MethodGet, sharedReplicaPath, nil, nil), http.StatusForbidden)
	requireScopeStatus(t, reader.Call(t.Context(), http.MethodPost, sharedTurnPath, nil, nil), http.StatusForbidden)
	reader.URL = second.client.URL
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	_, err := reader.GetJob(ctx, job.ID)
	if ctx.Err() != nil {
		t.Fatal("scoped client retried the follower refusal")
	}
	releaseCode(t, err, scopedCoordinatorRequiredCode)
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

func TestSharedQueueCredentialFormatSurvivesEmptySnapshot(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	q, turn := proofOpenSharedQueue(t, a, t.TempDir(), "credential-format", RealClock{})
	ctx := t.Context()
	issue, err := q.issueScopedCredential(ctx, QueueCredentialRequest{"alpha", []string{"read"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.revokeScopedCredential(ctx, issue.ID); err != nil {
		t.Fatal(err)
	}
	current, err := a.current(ctx)
	if err != nil || current.credentialFormatAt <= 0 || current.credentialFormatAt >= current.head {
		t.Fatalf("credential format was not committed at issuance: %v", err)
	}
	if snapshot, err := a.writeSnapshot(ctx, q.db); err != nil || snapshot.sequence != current.head {
		t.Fatalf("could not snapshot the empty credential store: %v", err)
	}

	// An older member cannot take a turn even when its cursor is at head.
	// Execute its coordinator update without the new transaction format.
	if _, err := a.db.ExecContext(ctx, "UPDATE myce_coordinator_v1 SET handover=handover+1,ready=false WHERE id=1"); err == nil {
		t.Fatal("legacy coordinator update crossed the credential format fence")
	}
	if err := a.renew(ctx, turn, time.Minute, true); err != nil {
		t.Fatal("supporting coordinator could not renew:", err)
	}

	copy, _ := proofCopy(t, a)
	digest := sha256.Sum256([]byte(issue.Token))
	if _, err := copy.replica.ExecContext(ctx, "INSERT INTO scoped_credentials VALUES(?,?,?,?)", issue.ID, digest[:], "alpha", queueRead); err != nil {
		t.Fatal(err)
	}
	copy.sequence = current.head
	if err := copy.pull(ctx, current); !errors.Is(err, errScopedCredentialFormat) {
		t.Fatalf("promotion replay accepted a copy at head without the format: %v", err)
	}
	copy.sequence = 0
	sequence, err := a.rebuild(ctx, copy.replica, copy.timeout)
	if err != nil || sequence != current.head {
		t.Fatalf("could not rebuild stale credential copy: %v", err)
	}
	if err := requireScopedCredentialFormat(ctx, copy.replica); err != nil {
		t.Fatal("empty snapshot omitted the durable credential marker:", err)
	}
	var count int
	if err := copy.replica.QueryRow("SELECT count(*) FROM scoped_credentials").Scan(&count); err != nil || count != 0 {
		t.Fatal("rebuilt replica retained a revoked credential")
	}
}

func TestSharedQueueScopedRoutingRejectsBeforeBorrowingCoordinatorPool(t *testing.T) {
	member := &sharedQueueMember{
		leader: &sharedQueueLeader{writer: &sharedQueueWriter{}, queue: &Queue{}},
	}
	// No authority handle is configured in this fixture. Unknown credentials
	// must be decided from the active coordinator's committed in-memory store.
	req := httptest.NewRequest(http.MethodGet, "/api/status", nil).WithContext(t.Context())
	req.Header.Set("Authorization", "Bearer "+scopedCredentialPrefix+strings.Repeat("A", scopedCredentialEncodedLength))
	w := httptest.NewRecorder()
	member.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("coordinator returned HTTP %d for an unknown credential", w.Code)
	}
	member.leader = nil
	w = httptest.NewRecorder()
	member.ServeHTTP(w, req.Clone(t.Context()))
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("X-Myce-Error-Code") != scopedCoordinatorRequiredCode {
		t.Fatalf("follower returned HTTP %d for a scoped request", w.Code)
	}
}
