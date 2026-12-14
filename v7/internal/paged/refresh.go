package paged

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"math"
)

func (b *Batch) BeginSeed(pin string) error {
	_, err := b.seed.Exec(`CREATE TABLE IF NOT EXISTS seed_source(id INTEGER PRIMARY KEY,pin TEXT NOT NULL,gen INTEGER NOT NULL,verified INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS seed_keys(source BLOB NOT NULL,k BLOB NOT NULL,PRIMARY KEY(source,k)) WITHOUT ROWID;
 CREATE INDEX IF NOT EXISTS seed_by_key ON seed_keys(k);
 CREATE TABLE IF NOT EXISTS seed_edits(k BLOB PRIMARY KEY,seq INTEGER NOT NULL) WITHOUT ROWID;
 CREATE INDEX IF NOT EXISTS seed_by_sequence ON seed_edits(seq);
 DELETE FROM seed_edits;
 DELETE FROM seed_keys;
 INSERT OR REPLACE INTO seed_source VALUES(1,?,?,0)`, pin, b.id)
	return err
}

// A converted source row may produce an arbitrary number of derived keys
// (files, overlays, launch ranges). Remember the relation only during
// migration so a subsequent delete can remove even a vanished suffix.
// A retired session may be owned by both a machine and a receipt.
func (b *Batch) SeedSource(row Key) {
	b.origin = row
}

func (b *Batch) ResetSource(row Key) error {
	b.origin = row
	for {
		var raw []byte
		err := b.seed.QueryRow("DELETE FROM seed_keys WHERE source=? AND k=(SELECT k FROM seed_keys WHERE source=? LIMIT 1) RETURNING k", row.bytes(), row.bytes()).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var shared bool
		if err := b.seed.QueryRow("SELECT EXISTS(SELECT 1 FROM seed_keys WHERE k=?)", raw).Scan(&shared); err != nil {
			return err
		}
		if shared {
			continue
		}
		var key Key
		if _, err := binary.Decode(raw, binary.BigEndian, &key); err != nil {
			return ErrCorrupt
		}
		// Older seeds attributed shared demand groups to individual rows.
		// Their contributions must be removed through the demand index.
		if key.Space == Demand || key.Space == DemandMember || key.Space == Expiry {
			continue
		}
		if err := b.Delete(key); err != nil {
			return err
		}
	}
}

// A partial rebuild may already have replaced the ownership map. Only
// the generation that published it can consume the next suffix.
func (s *Store) CheckSeed(ctx context.Context, base Root, pin string) error {
	if base.Index != 1 || base.Term != 1 || !s.writer.TryLock() {
		return ErrBase
	}
	defer s.writer.Unlock()
	var matches bool
	if err := s.db.QueryRowContext(ctx, "SELECT pin=? AND gen=? FROM seed_source WHERE id=1", pin, s.head.id).Scan(&matches); err != nil {
		return err
	}
	if !matches || s.head.Root != base {
		return ErrBase
	}
	return nil
}

// RefreshSeed keeps genesis at index one. The source sequence alone moves
// until Raft owns the application. The index roots, reverse ownership map
// and cursor change in the same transaction, so an interrupted refresh
// can repeat the same source suffix.
func (s *Store) RefreshSeed(ctx context.Context, base Root, pin string, sequence uint64, edit func(*Batch) error) error {
	return s.refreshSeed(ctx, base, pin, sequence, nil, edit)
}

func (s *Store) refreshSeed(ctx context.Context, base Root, pin string, sequence uint64, expected *Root, edit func(*Batch) error) error {
	if base.Index != 1 || base.Term != 1 || sequence <= base.Sequence {
		return ErrBase
	}
	if err := s.PrepareIndex(ctx); err != nil {
		return err
	}
	if !s.writer.TryLock() {
		return busy("writer busy (refresh)")
	}
	defer s.writer.Unlock()
	ctx = uninterrupted(ctx)
	if s.head.Root != base {
		return ErrBase
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var matches bool
	if err := tx.QueryRow("SELECT pin=? AND gen=? FROM seed_source WHERE id=1", pin, s.head.id).Scan(&matches); err != nil {
		return err
	}
	if !matches {
		return ErrBase
	}
	c := checkpoint{BaseID: s.head.id}
	if err := tx.QueryRow("INSERT INTO generations(id) SELECT min(0,coalesce(min(id),0))-1 FROM generations RETURNING id").Scan(&c.Generation); err != nil {
		return err
	}
	if err := c.cloneDirectory(tx); err != nil {
		return err
	}
	batch := &Batch{store: s, id: c.Generation, ctx: ctx, seed: tx, remaining: math.MaxInt64, seedSequence: sequence}
	// Keep changed paths across all the rows of this suffix. The page
	// buffer flushes independently of the atomic publication boundary.
	batch.seedIndex = &stepTx{Tx: tx, shared: &s.pages, operations: math.MaxInt64, radix: &radixBatch{gen: c.Generation}}
	if err := edit(batch); err != nil {
		return err
	}
	if batch.err != nil {
		return batch.err
	}
	if err := batch.seedIndex.flushRadix(ctx); err != nil {
		return err
	}
	var payload int64
	if err := tx.QueryRow("SELECT payload FROM indexed WHERE gen=?", c.Generation).Scan(&payload); err != nil {
		return err
	}
	c.Seal.Root = base
	c.Seal.Root.Sequence = sequence
	c.Remaining = s.limits.SnapshotBytes - int64(len(magic)+binary.Size(base)+sha256.Size) - payload
	if payload < 0 || c.Remaining < 0 {
		return busy("snapshot space exhausted (refresh)")
	}
	if err := c.hashIndex(ctx, newStep(tx, &s.pages)); err != nil {
		return err
	}
	if expected != nil && *expected != c.Seal.Root {
		return ErrCorrupt
	}
	if c.Seal.Root.Bytes > s.limits.PinnedBytes {
		return busy("root exceeds pinned limit (refresh)")
	}
	raw, _ := binary.Append(nil, binary.BigEndian, c.Seal.Root)
	res, err := tx.Exec("UPDATE active SET gen=?,root=? WHERE singleton=1 AND gen=?", c.Generation, raw, c.BaseID)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return ErrBase
	}
	if _, err := tx.Exec("UPDATE seed_source SET gen=? WHERE id=1", c.Generation); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.publish(generation{id: c.Generation, Root: c.Seal.Root})
	return nil
}
