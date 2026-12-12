package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"slices"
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

func queueDigest(ctx context.Context, tx *sql.Tx) (seedDigest, error) {
	var digest seedDigest
	h := sha256.New()
	// Ignore physical b-tree placement and the two roles' private bookkeeping.
	const schema = `SELECT type,name,tbl_name,sql FROM sqlite_schema
		WHERE tbl_name NOT IN ('migration_seeds','migration_cleanup','migration_budget','migration_parts',
			'migration_members','migration_seals','seed_pin')
		AND name<>'forget_seed'
		ORDER BY type,name`
	if err := digest.rolling.fold(ctx, tx, h, "sqlite_schema", schema); err != nil {
		return seedDigest{}, err
	}
	tables := []string{"changes", "meta", "receipts", "sqlite_sequence"}
	for table := range keyed {
		tables = append(tables, table)
	}
	for table := range appended {
		tables = append(tables, table)
	}
	slices.Sort(tables)
	for _, table := range tables {
		if err := digest.rolling.fold(ctx, tx, h, table, "SELECT rowid,* FROM "+table+" ORDER BY rowid"); err != nil {
			return seedDigest{}, err
		}
	}
	h.Sum(digest.ordered[:0])
	return digest, nil
}

// Each row hash includes its table, rowid and SQLite storage classes. Lengths
// preserve arbitrary text and blobs, including embedded zeroes and empty bytes.
func (sum *rowChecksum) fold(ctx context.Context, tx *sql.Tx, ordered hash.Hash, table, query string, args ...any) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	values := make([]cell, len(cols))
	dest := make([]any, len(values))
	for i := range values {
		dest[i] = &values[i]
	}
	h := sha256.New()
	var buf [sha256.Size]byte
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		h.Reset()
		h.Write([]byte(table + "\x00"))
		for _, c := range values {
			h.Write([]byte(c.Class))
			binary.LittleEndian.PutUint64(buf[:8], c.Bits)
			binary.LittleEndian.PutUint64(buf[8:16], uint64(len(c.Bytes)))
			h.Write(buf[:16])
			h.Write(c.Bytes)
		}
		row := h.Sum(buf[:0])
		if ordered != nil {
			ordered.Write(row)
		}
		for i, b := range row {
			sum[i] ^= b
		}
	}
	return rows.Err()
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
	actual, err := queueDigest(ctx, tx)
	if err != nil {
		return "", seedDigest{}, err
	}
	bound := actual.rolling.withPin(pin)
	if !bytes.Equal(expected, bound[:]) {
		return "", seedDigest{}, errors.New("store: seed row checksum mismatch")
	}
	return pin, actual, nil
}
