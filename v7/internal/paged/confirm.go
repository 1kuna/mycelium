package paged

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"time"
)

func (s *Store) durableCommit(tx *sql.Tx) error {
	start := time.Now()
	err := tx.Commit()
	elapsed := time.Since(start)
	s.mu.Lock()
	s.stats.Sync += elapsed
	s.mu.Unlock()
	return err
}

// Confirm binds a successful private execution to its position before
// replying to the proposer. The active base still owns the generation.
// A different term may leave a second pin until commitment resolves both.
func (s *Store) Confirm(ctx context.Context, b Binding, want Seal) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	if err := s.awaitWAL(ctx); err != nil {
		return err
	}
	ctx = uninterrupted(ctx)
	if b.Base != s.Current() {
		return ErrBase
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	c, err := readCheckpoint(tx, b)
	if err != nil {
		return err
	}
	if c.Phase != sealed || c.BaseID != s.head.id || c.Seal != want {
		return ErrCorrupt
	}
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS confirmations(
    base INTEGER NOT NULL,term INTEGER NOT NULL,command BLOB NOT NULL UNIQUE,
    bytes INTEGER NOT NULL,PRIMARY KEY(base,term));
 CREATE TRIGGER IF NOT EXISTS resolve_confirmation AFTER DELETE ON private_work
 BEGIN DELETE FROM confirmations WHERE command=old.command; END`); err != nil {
		return err
	}
	var existing []byte
	err = tx.QueryRow("SELECT command FROM confirmations WHERE base=? AND term=?", c.BaseID, b.Next.Term).Scan(&existing)
	if err == nil {
		if len(existing) != len(b.Command) || [32]byte(existing) != b.Command {
			return ErrBase
		}
		return s.durableCommit(tx)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var pinned int64
	if err := tx.QueryRow("SELECT coalesce(sum(bytes),0) FROM confirmations").Scan(&pinned); err != nil {
		return err
	}
	if want.Root.Bytes > s.limits.PinnedBytes-pinned {
		return busy("pinned bytes full")
	}
	if _, err := tx.Exec("INSERT INTO confirmations VALUES(?,?,?,?)", c.BaseID, b.Next.Term, b.Command[:], want.Root.Bytes); err != nil {
		return err
	}
	return s.durableCommit(tx)
}

// RecoverConfirmed checks the bytes of a retained result against the
// committed descriptor without rerunning the executor. Publication still
// requires the caller's independently verified commit.
func (s *Store) RecoverConfirmed(ctx context.Context, b Binding) (Seal, error) {
	return s.confirmedSeal(ctx, b, true)
}

// ConfirmedSeal is the bounded commit path. The member verifies its
// retained generations on restart before admitting Raft messages.
func (s *Store) ConfirmedSeal(ctx context.Context, b Binding) (Seal, error) {
	return s.confirmedSeal(ctx, b, false)
}

func (s *Store) confirmedSeal(ctx context.Context, b Binding, verify bool) (Seal, error) {
	if !s.writer.TryLock() {
		return Seal{}, busy("writer busy")
	}
	defer s.writer.Unlock()
	ctx = uninterrupted(ctx)
	if b.Base != s.Current() {
		return Seal{}, ErrBase
	}
	if !s.reserve(apply, workBytes, false) {
		return Seal{}, busy("apply pool full")
	}
	defer s.release(apply, workBytes)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Seal{}, err
	}
	defer tx.Rollback()
	var exists bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='confirmations')").Scan(&exists); err != nil {
		return Seal{}, err
	}
	if !exists {
		return Seal{}, ErrMissing
	}
	var bound bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM confirmations WHERE base=? AND term=? AND command=?)", s.head.id, b.Next.Term, b.Command[:]).Scan(&bound); err != nil {
		return Seal{}, err
	}
	if !bound {
		return Seal{}, ErrMissing
	}
	c, err := readCheckpoint(tx, b)
	if err != nil {
		return Seal{}, err
	}
	if c.Phase != sealed || c.BaseID != s.head.id || c.Seal.Root.Position != b.Next {
		return Seal{}, ErrCorrupt
	}
	if err := tx.Commit(); err != nil {
		return Seal{}, err
	}
	if !verify {
		return c.Seal, nil
	}
	v := View{ctx: ctx, store: s, gen: generation{id: c.Generation, Root: c.Seal.Root}}
	if err := v.Verify(); err != nil {
		return Seal{}, err
	}
	return c.Seal, nil
}

// VerifyConfirmations runs on a fenced member before voting or collecting
// private work. Check each pin separately so the recovery scan does not
// retain an unbounded list or hold a SQL reader across page loads.
func (s *Store) VerifyConfirmations(ctx context.Context) error {
	var exists bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='confirmations')").Scan(&exists); err != nil || !exists {
		return err
	}
	var after uint64
	for {
		var raw, command []byte
		var term uint64
		err := s.db.QueryRowContext(ctx, `SELECT c.term,c.command,w.state FROM confirmations c
       LEFT JOIN private_work w ON w.command=c.command WHERE c.term>? ORDER BY c.term LIMIT 1`, after).Scan(&term, &command, &raw)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var c checkpoint
		if _, err := binary.Decode(raw, binary.BigEndian, &c); err != nil || !bytes.Equal(command, c.Binding.Command[:]) || c.Binding.Next.Term != term {
			return ErrCorrupt
		}
		if _, err := s.RecoverConfirmed(ctx, c.Binding); err != nil {
			return err
		}
		after = term
	}
}
