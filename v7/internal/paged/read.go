package paged

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"sync"
)

type pool uint8

const (
	ingress pool = iota
	preparation
	apply
	response
	pools
)

type Stats struct {
	Current, Peak                [pools]int64
	Readers, PeakReaders         int
	PinnedBytes, PeakPinnedBytes int64
}

func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// No wait queue. Refuse before allocating a cursor or its buffers.
func (s *Store) reserve(p pool, n int64, bulk bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	limit := int64(poolSize)
	if p == response && bulk {
		limit -= controlReserve
	}
	if s.closed || n > limit-s.stats.Current[p] {
		return false
	}
	s.stats.Current[p] += n
	s.stats.Peak[p] = max(s.stats.Peak[p], s.stats.Current[p])
	return true
}

func (s *Store) release(p pool, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats.Current[p] -= n
}

// View is valid only inside its Read callback, on one goroutine. A slow
// reader holds one pin and no open SQLite cursor between page fetches.
type View struct {
	step    *stepTx
	store   *Store
	ctx     context.Context
	gen     generation
	changed <-chan struct{}
}

func (v *View) Root() Root { return v.gen.Root }

func (s *Store) Read(ctx context.Context, fn func(*View) error) error {
	return s.read(ctx, true, fn)
}

func (s *Store) read(ctx context.Context, bulk bool, fn func(*View) error) error {
	if !s.reserve(response, streamBytes, bulk) {
		return ErrBusy
	}
	defer s.release(response, streamBytes)
	ctx, cancel := context.WithTimeout(ctx, s.limits.Lifetime)
	defer cancel()
	return s.pinned(ctx, fn)
}

func (s *Store) pinned(ctx context.Context, fn func(*View) error) error {
	s.mu.Lock()
	g := s.head
	changed := s.changed
	if s.pins[g.id] == 0 {
		if g.Bytes > s.limits.PinnedBytes-s.stats.PinnedBytes {
			s.mu.Unlock()
			return ErrBusy
		}
		s.stats.PinnedBytes += g.Bytes
		s.stats.PeakPinnedBytes = max(s.stats.PeakPinnedBytes, s.stats.PinnedBytes)
	}
	s.pins[g.id]++
	s.stats.Readers++
	s.stats.PeakReaders = max(s.stats.Readers, s.stats.PeakReaders)
	s.mu.Unlock()
	// Expiry drops the root even if a downstream consumer is still
	// blocked. Every page fetch uses the cancelled context. Its buffer
	// reservation remains charged until the consumer actually returns.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	unpin := sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.stats.Readers--
		s.pins[g.id]--
		if s.pins[g.id] == 0 {
			delete(s.pins, g.id)
			s.stats.PinnedBytes -= g.Bytes
		}
	})
	stop := context.AfterFunc(ctx, unpin)
	defer stop()
	defer unpin()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := fn(&View{store: s, ctx: ctx, gen: g, changed: changed}); err != nil {
		return err
	}
	return ctx.Err()
}

// Subscribe streams a local event index, advancing only after a complete
// delivery. Return false from deliver to stop at that cursor. A subscriber
// waiting for publication keeps its admission slot but releases its pin.
func (s *Store) Subscribe(ctx context.Context, after Key, deliver func(context.Context, *View, Record) (bool, error)) (Key, error) {
	if after.Space != Event {
		return after, ErrBase
	}
	if !s.reserve(response, streamBytes, true) {
		return after, ErrBusy
	}
	defer s.release(response, streamBytes)
	ctx, cancel := context.WithTimeout(ctx, s.limits.Lifetime)
	defer cancel()
	for {
		var changed <-chan struct{}
		err := s.pinned(ctx, func(v *View) error {
			for {
				row, err := v.Next(after)
				if err == io.EOF || err == nil && (row.Space != Event || row.Owner != after.Owner) {
					changed = v.changed
					return nil
				}
				if err != nil {
					return err
				}
				more, err := deliver(ctx, v, row)
				if err != nil {
					return err
				}
				after = row.Key
				if !more {
					return nil
				}
			}
		})
		if err != nil || changed == nil {
			return after, err
		}
		select {
		case <-ctx.Done():
			return after, ctx.Err()
		case <-changed:
		}
	}
}

func (s *Store) next(ctx context.Context, gen int64, after Key) (Record, int64, error) {
	return nextRecord(ctx, s.db, gen, after)
}

func nextRecord(ctx context.Context, db statements, gen int64, after Key) (Record, int64, error) {
	row := db.QueryRowContext(ctx, `SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id
        WHERE gen=? AND k>? ORDER BY k LIMIT 1`, gen, after.bytes())
	return scan(row)
}

func scan(row *sql.Row) (Record, int64, error) {
	var r Record
	var id int64
	var key, digest []byte
	err := row.Scan(&key, &r.Attribute, &id, &r.Size, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return r, 0, io.EOF
	}
	if err != nil {
		return r, 0, err
	}
	n, err := binary.Decode(key, binary.BigEndian, &r.Key)
	if err != nil || n != len(key) || !valid(r.Key, r.Attribute) || r.Size < 0 || len(digest) != 32 {
		return r, 0, ErrCorrupt
	}
	r.Digest = [32]byte(digest)
	return r, id, nil
}

// Next returns one metadata record after a stable exclusive cursor.
// In particular events resume by (sequence, ordinal) within a commit.
func (v *View) Next(after Key) (Record, error) {
	r, _, err := nextRecord(v.ctx, v.sql(), v.gen.id, after)
	return r, err
}

// Copy streams the logical value. A consumer must discard partial output
// on error, including a digest failure at the end of a record.
func (v *View) Copy(k Key, dst io.Writer) error {
	row := v.sql().QueryRowContext(v.ctx, `SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id
        WHERE gen=? AND k=?`, v.gen.id, k.bytes())
	r, id, err := scan(row)
	if errors.Is(err, io.EOF) {
		return ErrMissing
	}
	if err != nil {
		return err
	}
	if err := v.step.charge(r.Size); err != nil {
		return err
	}
	h := sha256.New()
	for offset := int64(0); offset < r.Size; {
		var page []byte
		err := v.sql().QueryRowContext(v.ctx, "SELECT data FROM pages WHERE object=? AND n=?", id, offset/PageSize).Scan(&page)
		if err != nil {
			return err
		}
		if int64(len(page)) != min(r.Size-offset, PageSize) {
			return ErrCorrupt
		}
		h.Write(page)
		if err := write(dst, page); err != nil {
			return err
		}
		offset += int64(len(page))
	}
	if r.Digest != [32]byte(h.Sum(nil)) {
		return ErrCorrupt
	}
	return v.ctx.Err()
}

func write(dst io.Writer, data []byte) error {
	n, err := dst.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

// Collect first unlinks retired roots, then deletes unreferenced content.
// Each step is independently durable, so interrupted work is rediscovered
// by the same queries on restart. A new pin can only name the active root.
func (s *Store) Collect(ctx context.Context) error {
	if !s.writer.TryLock() {
		return ErrBusy
	}
	defer s.writer.Unlock()
	if !s.reserve(preparation, workBytes, false) {
		return ErrBusy
	}
	defer s.release(preparation, workBytes)
	s.mu.Lock()
	keep := []any{s.head.id}
	for id := range s.pins {
		keep = append(keep, id)
	}
	s.mu.Unlock()
	query := "SELECT id FROM generations WHERE id NOT IN (?" + strings.Repeat(",?", len(keep)-1) + ")"
	var hasWork bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='private_work')").Scan(&hasWork); err != nil {
		return err
	}
	if hasWork {
		query += " AND id NOT IN (SELECT gen FROM private_work UNION SELECT base FROM private_work)"
	}
	query += " LIMIT 1"
	for {
		var id int64
		err := s.db.QueryRowContext(ctx, query, keep...).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return err
		}
		if err := s.remove(ctx, id, "DELETE FROM facts WHERE rowid IN (SELECT rowid FROM facts WHERE gen=? LIMIT 64)", "DELETE FROM generations WHERE id=?"); err != nil {
			return err
		}
	}
	var id int64
	for {
		var live bool
		err := s.db.QueryRowContext(ctx, `SELECT id,EXISTS(SELECT 1 FROM facts WHERE object=objects.id)
            FROM objects WHERE id>? ORDER BY id LIMIT 1`, id).Scan(&id, &live)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if live {
			continue
		}
		// An interrupted sweep must never offer a partially deleted
		// object to a subsequent comparison.
		if _, err := s.db.ExecContext(ctx, "UPDATE objects SET bucket=NULL WHERE id=?", id); err != nil {
			return err
		}
		if err := s.remove(ctx, id, "DELETE FROM pages WHERE rowid IN (SELECT rowid FROM pages WHERE object=? LIMIT 16)", "DELETE FROM objects WHERE id=?"); err != nil {
			return err
		}
	}
}

func (s *Store) remove(ctx context.Context, id int64, children, parent string) error {
	for {
		result, err := s.db.ExecContext(ctx, children, id)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			break
		}
	}
	_, err := s.db.ExecContext(ctx, parent, id)
	return err
}
