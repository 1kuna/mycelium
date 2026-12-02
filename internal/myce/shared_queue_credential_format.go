package myce

import (
	"context"
	"database/sql"
	"errors"
)

// Scoped credentials were removed under MY-69. The previous release still
// creates these tables, and a shared-queue member of that release fences
// replicas on the format row once one of its members has issued a credential.
// Keep the tables and the fence so a mixed rolling upgrade stays consistent;
// remove both with the previous release.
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
