package myce

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"sync"
)

const (
	scopedCredentialPrefix        = "myce_project_"
	scopedCredentialEncodedLength = 43 // Raw base64url encoding of 32 random bytes.
)

const scopedCredentialsSchema = `CREATE TABLE IF NOT EXISTS scoped_credentials (
	id TEXT PRIMARY KEY, digest BLOB NOT NULL UNIQUE, project TEXT NOT NULL, capabilities INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS scoped_credential_format (id INTEGER PRIMARY KEY CHECK(id=1))`

var errScopedCredentialFormat = errors.New("shared queue copy lacks the committed credential format")

func requireScopedCredentialFormat(ctx context.Context, reader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) error {
	var exists bool
	if err := reader.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM scoped_credential_format WHERE id=1)").Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return errScopedCredentialFormat
	}
	return nil
}

type queueCapability uint8

const (
	queueRead queueCapability = 1 << iota
	queueControl
	queueSubmit // Former wire bit. Issuance and route selection never grant it.
	queueFileCustody
	queueAnyCapability // Authenticated transport liveness only.
)

type QueueCredentialRequest struct {
	Project      string   `json:"project"`
	Capabilities []string `json:"capabilities"`
}

// QueueCredentialIssue is returned once, on issuance. ID is generated
// independently of the bearer and can be retained for revocation.
type QueueCredentialIssue struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type scopedCredential struct {
	project string
	grants  queueCapability
	revoked chan struct{}
}

type scopedCredentialStore struct {
	byDigest sync.Map                     // [sha256.Size]byte -> *scopedCredential
	byID     map[string][sha256.Size]byte // writer turn only
}

func IsScopedQueueCredential(token string) bool {
	encoded, ok := strings.CutPrefix(token, scopedCredentialPrefix)
	if !ok || len(encoded) != scopedCredentialEncodedLength {
		return false
	}
	var secret [33]byte
	n, err := base64.RawURLEncoding.Decode(secret[:], []byte(encoded))
	return err == nil && n == 32
}

// ValidQueueCredentialID accepts the public revocation handle, never a bearer.
func ValidQueueCredentialID(id string) bool {
	if len(id) != 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func (s *scopedCredentialStore) load(q *Queue) error {
	rows, err := q.db.Query(`SELECT id,digest,project,capabilities FROM scoped_credentials
		WHERE EXISTS(SELECT 1 FROM scoped_credential_format WHERE id=1)`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var digest []byte
		credential := &scopedCredential{revoked: make(chan struct{})}
		if err := rows.Scan(&id, &digest, &credential.project, &credential.grants); err != nil {
			return err
		}
		if len(digest) != sha256.Size {
			return errors.New("invalid stored queue credential digest")
		}
		s.publish(id, [sha256.Size]byte(digest), credential)
	}
	return rows.Err()
}

func (s *scopedCredentialStore) authenticate(token string) *scopedCredential {
	value, found := s.byDigest.Load(sha256.Sum256([]byte(token)))
	if !found {
		return nil
	}
	return value.(*scopedCredential)
}

func (s *scopedCredentialStore) publish(id string, digest [sha256.Size]byte, credential *scopedCredential) {
	if s.byID == nil {
		s.byID = make(map[string][sha256.Size]byte)
	}
	s.byID[id] = digest
	s.byDigest.Store(digest, credential)
}

func (q *Queue) issueScopedCredential(ctx context.Context, request QueueCredentialRequest) (QueueCredentialIssue, error) {
	invalid := &HTTPError{Status: http.StatusBadRequest, Code: "credential_scope_invalid", Message: "a project and one or more of read, control, file-custody are required"}
	if !validFileProject(request.Project) || validateProjectIdentifier(request.Project) != nil {
		return QueueCredentialIssue{}, invalid
	}
	var grants queueCapability
	for _, capability := range request.Capabilities {
		switch capability {
		case "read":
			grants |= queueRead
		case "control":
			grants |= queueControl
		case "file-custody":
			grants |= queueFileCustody
		default:
			return QueueCredentialIssue{}, invalid
		}
	}
	if grants == 0 {
		return QueueCredentialIssue{}, invalid
	}
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return QueueCredentialIssue{}, err
	}
	out := QueueCredentialIssue{ID: ID(), Token: scopedCredentialPrefix + base64.RawURLEncoding.EncodeToString(random[:])}
	digest := sha256.Sum256([]byte(out.Token))
	if err := lockUploadContext(ctx, q.mu.Lock, q.mu.Unlock); err != nil {
		return QueueCredentialIssue{}, err
	}
	defer q.mu.Unlock()
	var batch queueWriteBatch
	batch.add("DELETE FROM scoped_credentials WHERE NOT EXISTS(SELECT 1 FROM scoped_credential_format WHERE id=1)")
	batch.add("INSERT INTO scoped_credential_format(id) VALUES(1) ON CONFLICT DO NOTHING")
	batch.add("INSERT INTO scoped_credentials(id,digest,project,capabilities) VALUES(?,?,?,?)", out.ID, digest[:], request.Project, grants)
	if err := q.applyQueueWrite(ctx, &batch, nil, nil, queueWriteDetached); err != nil {
		return QueueCredentialIssue{}, err
	}
	q.scopedCredentials.publish(out.ID, digest, &scopedCredential{project: request.Project, grants: grants, revoked: make(chan struct{})})
	return out, nil
}

func (q *Queue) revokeScopedCredential(ctx context.Context, id string) error {
	if err := lockUploadContext(ctx, q.mu.Lock, q.mu.Unlock); err != nil {
		return err
	}
	defer q.mu.Unlock()
	s := &q.scopedCredentials
	digest, found := s.byID[id]
	if !found {
		return nil // A lost revocation acknowledgement is safe to retry.
	}
	var batch queueWriteBatch
	batch.add("DELETE FROM scoped_credentials WHERE id=?", id)
	if err := q.applyQueueWrite(ctx, &batch, nil, nil, queueWriteDetached); err != nil {
		return err
	}
	value, _ := s.byDigest.Load(digest)
	close(value.(*scopedCredential).revoked)
	s.byDigest.Delete(digest)
	delete(s.byID, id)
	return nil
}

type scopedCredentialKey struct{}

func requestScope(ctx context.Context) *scopedCredential {
	scope, _ := ctx.Value(scopedCredentialKey{}).(*scopedCredential)
	return scope
}

func (s *scopedCredential) revocation() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.revoked
}

func credentialStillActive(ctx context.Context) error {
	select {
	case <-requestScope(ctx).revocation():
		return queueAuthenticationRequired()
	default:
		return nil
	}
}

func (a API) registerQueueCredentials(mux *requestMux) {
	mux.HandleFunc("POST /api/credentials", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		var request QueueCredentialRequest
		if !decode(w, r, &request) {
			return
		}
		out, err := a.Queue.issueScopedCredential(r.Context(), request)
		respond(w, out, err)
	})
	mux.HandleFunc("DELETE /api/credentials/{id}", func(w http.ResponseWriter, r *http.Request) {
		respond(w, map[string]bool{"ok": true}, a.Queue.revokeScopedCredential(r.Context(), r.PathValue("id")))
	})
}
