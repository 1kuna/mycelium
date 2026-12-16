package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"hash"
)

// Compare ordered SHA-256 digests at the two points with a matching source
// snapshot (backup and seal). Between them the seed keeps a rolling checksum
// of those same row hashes, so replay need only revisit the touched rows.
type seedDigest struct {
	ordered [sha256.Size]byte
	rolling rowChecksum
}

type rowChecksum [sha256.Size]byte

func (sum rowChecksum) withPin(pin string) rowChecksum {
	for i, b := range sha256.Sum256([]byte(pin)) {
		sum[i] ^= b
	}
	return sum
}

const sourceSchema = `SELECT type,name,tbl_name,sql FROM sqlite_schema
		WHERE tbl_name NOT IN ('migration_seeds','migration_cleanup','migration_budget','migration_parts',
			'migration_members','migration_seals','seed_pin','seed_delta')
		AND name<>'forget_seed'
		ORDER BY type,name`

func queueDigest(ctx context.Context, tx *sql.Tx) (seedDigest, error) {
	return scanSource(ctx, tx, nil)
}

func scanSource(ctx context.Context, tx *sql.Tx, visit visitColumn) (seedDigest, error) {
	var digest seedDigest
	h := sha256.New()
	for _, table := range sourceTables {
		query := "SELECT rowid,* FROM " + table + " ORDER BY rowid"
		if table == "sqlite_schema" {
			query = sourceSchema
		}
		if err := digest.rolling.scan(ctx, tx, h, visit, table, query); err != nil {
			return seedDigest{}, err
		}
	}
	h.Sum(digest.ordered[:0])
	return digest, nil
}

func (sum *rowChecksum) fold(ctx context.Context, tx *sql.Tx, ordered hash.Hash, table, query string, args ...any) error {
	return sum.scan(ctx, tx, ordered, nil, table, query, args...)
}

// XOR out the before-images and XOR in the after-images, once per row even
// if a batch changes it repeatedly. Receipts and counters are implicit writes.
func (sum *rowChecksum) foldBatch(tx *sql.Tx, b *writeBatch) error {
	ctx := context.Background()
	type key struct {
		table string
		row   int64
	}
	seen := make(map[key]bool)
	for _, e := range b.Effects {
		k := key{e.Table, e.RowID}
		if seen[k] {
			continue
		}
		seen[k] = true
		if columns(e.Table, false) == nil {
			return errors.New("store: unknown seed replay table")
		}
		if err := sum.fold(ctx, tx, nil, e.Table, "SELECT rowid,* FROM "+e.Table+" WHERE rowid=?", e.RowID); err != nil {
			return err
		}
	}
	if !b.JournalOnly {
		if err := sum.fold(ctx, tx, nil, "receipts", "SELECT rowid,* FROM receipts WHERE id=?", b.Receipt.ID); err != nil {
			return err
		}
	}
	return sum.fold(ctx, tx, nil, "sqlite_sequence", "SELECT rowid,* FROM sqlite_sequence")
}

func verifySeed(ctx context.Context, tx *sql.Tx) (string, seedDigest, error) {
	return verifySeedVisit(ctx, tx, nil)
}

func verifySeedVisit(ctx context.Context, tx *sql.Tx, visit visitColumn) (string, seedDigest, error) {
	var pin, result string
	var expected []byte
	var markers int
	if err := tx.QueryRowContext(ctx, `SELECT pin,checksum,(SELECT count(*) FROM seed_pin) FROM seed_pin WHERE singleton=1
		AND (SELECT application_id FROM pragma_application_id)=?
		AND NOT EXISTS(SELECT 1 FROM migration_pins)
		AND NOT EXISTS(SELECT 1 FROM migration_journal)`, seedAppID).Scan(&pin, &expected, &markers); err != nil {
		return "", seedDigest{}, err
	}
	// SQLite's integrity_check can miss a CHECK on an INTEGER PRIMARY KEY.
	if markers != 1 {
		return "", seedDigest{}, errors.New("store: seed integrity check: multiple pin markers")
	}
	if err := tx.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&result); err != nil {
		return "", seedDigest{}, err
	}
	if result != "ok" {
		return "", seedDigest{}, fmt.Errorf("store: seed integrity check: %s", result)
	}
	actual, err := scanSource(ctx, tx, visit)
	if err != nil {
		return "", seedDigest{}, err
	}
	bound := actual.rolling.withPin(pin)
	if !bytes.Equal(expected, bound[:]) {
		return "", seedDigest{}, errors.New("store: seed row checksum mismatch")
	}
	return pin, actual, nil
}
