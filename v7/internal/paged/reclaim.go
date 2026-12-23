package paged

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A serving store produces a generation with every decision. Reclaim frees
// what the superseded ones leave behind, a bounded piece per call, so the
// writer never waits for a whole sweep. The owner coalesces wakeups
// from publications and releases of old pins.
//
// One cycle drops superseded generations, marks every page and object
// still reachable from a remaining root, then deletes the unmarked rows
// that existed when marking began. Pages and objects are immutable and a
// generation only ever reaches rows its base reached or rows written
// later, so nothing unmarked below that boundary can become live again.
// Interning and linking additionally mark any object they reuse. The state
// lives in memory; a restart begins a new cycle.
type reclaim struct {
	phase          reclaimPhase
	dropPending    bool   // another bounded generation drop is needed
	reused         bitset // interning during marking, touched only by the writer
	pages, objects bitset // reachable rows
	// Rows at or above these were written after marking began. Each is a
	// placeholder row that stops SQLite reusing a smaller number meanwhile.
	pageLimit, objectLimit int64
	todo                   []reclaimRef
	after                  int64
}

type reclaimPhase uint8

const (
	dropGenerations reclaimPhase = iota
	markReachable
	sweepPages
	sweepObjects
)

type reclaimRef struct {
	ref  pageRef
	kind ordering
}

type bitset []uint64

func (b *bitset) set(n int64) bool {
	word := int(n >> 6)
	if word >= len(*b) {
		*b = append(*b, make([]uint64, word+1-len(*b))...)
	}
	bit := uint64(1) << (n & 63)
	seen := (*b)[word]&bit != 0
	(*b)[word] |= bit
	return seen
}

func (b bitset) has(n int64) bool {
	word := int(n >> 6)
	return word < len(b) && b[word]&(1<<(n&63)) != 0
}

// One call does about as much work as one decision step.
const reclaimWork = 512

// The foreground slot preserves the single-writer contract. A competing
// command is still refused, but a collector can never cause that refusal.
// Both lanes relinquish the physical writer at each transaction boundary.
type writerGate struct {
	foreground sync.Mutex
	waiting    atomic.Bool
	turn       sync.Mutex
}

func (w *writerGate) TryLock() bool {
	if !w.foreground.TryLock() {
		return false
	}
	w.waiting.Store(true)
	w.turn.Lock()
	w.waiting.Store(false)
	return true
}

func (w *writerGate) Unlock() {
	w.turn.Unlock()
	w.foreground.Unlock()
}

func (s *Store) scheduleCollection() {
	select {
	case s.dirty <- struct{}{}:
	default:
	}
}

// RunCollection belongs to the serving owner. Finish the sweep even if
// writes stop, and repeat if a newer head or released pin needs a pass.
func (s *Store) RunCollection(ctx context.Context) {
	s.scheduleCollection()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.dirty:
		}
		if err := s.CollectCycle(ctx); err != nil && ctx.Err() == nil {
			log.Printf("queue: reclaim: %v", err)
		}
	}
}

// CollectCycle runs one pass for the single collection owner. A newer
// publication may have requested another while this one ran.
func (s *Store) CollectCycle(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := s.reclaimPiece(ctx); err != nil {
			return err
		}
		if s.reclaim.phase == dropGenerations && !s.reclaim.dropPending {
			if s.trimFree {
				if err := s.trimCompact(ctx); err != nil {
					return err
				}
			}
			var allocated, reusable int64
			if err := s.cold.QueryRowContext(ctx, "SELECT page_count*page_size,freelist_count*page_size FROM pragma_page_count,pragma_page_size,pragma_freelist_count").Scan(&allocated, &reusable); err != nil {
				return err
			}
			s.mu.Lock()
			s.stats.AllocatedBytes, s.stats.ReusableBytes = allocated, reusable
			s.mu.Unlock()
			return nil
		}
	}
	return ctx.Err()
}

// Restored projections have SQLite pointer maps. Return their surplus
// reusable pages a single relocation per writer turn at a time. Keep
// the writer's WAL reserve worth of pages available for the next burst.
func (s *Store) trimCompact(ctx context.Context) error {
	var previous int64
	for ctx.Err() == nil && !s.writer.waiting.Load() {
		var free int64
		if err := s.cold.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&free); err != nil {
			return err
		}
		if free <= walReserve/4096 || previous != 0 && free >= previous {
			return nil
		}
		previous = free
		if err := s.trimCompactPage(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *Store) trimCompactPage(ctx context.Context) error {
	s.writer.turn.Lock()
	defer s.writer.turn.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.synchronous(false); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "PRAGMA incremental_vacuum(1)")
	return errors.Join(err, s.synchronous(true))
}

func (s *Store) reclaimPiece(ctx context.Context) (err error) {
	start := time.Now()
	defer func() {
		s.mu.Lock()
		s.stats.Reclaims++
		s.stats.Cleanup += time.Since(start)
		s.mu.Unlock()
	}()
	r := &s.reclaim
	if r.phase == markReachable {
		// All roots captured at the boundary are immutable
		// through this traversal. New intern hits use the separate reused set.
		err = r.mark(ctx, s.cold)
		if err != nil {
			s.writer.turn.Lock()
			*r = reclaim{}
			s.writer.turn.Unlock()
		}
		return err
	}
	// Scan immutable identifiers and skip marked rows before taking the
	// writer. The boundary rows prevent concurrent inserts into this
	// range. Objects interned since marking are rechecked under the turn.
	var ids []int64
	var through int64
	if r.phase == sweepPages || r.phase == sweepObjects {
		table, limit, marked := "index_pages", r.pageLimit, r.pages
		if r.phase == sweepObjects {
			table, limit, marked = "objects", r.objectLimit, r.objects
		}
		ids, through, err = r.candidates(ctx, s.cold, table, limit, marked)
		if err != nil {
			return err
		}
		if len(ids) == 0 && through != r.after {
			r.after = through
			return nil
		}
	}
	s.writer.turn.Lock()
	defer s.writer.turn.Unlock()
	ctx = uninterrupted(ctx)
	if err := s.synchronous(false); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.synchronous(true)) }()
	// A piece that fails leaves marks that match nothing durable.
	defer func() {
		if err != nil {
			s.reclaim = reclaim{}
		}
	}()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var indexed bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='indexed')").Scan(&indexed); err != nil || !indexed {
		return err
	}
	switch r.phase {
	case dropGenerations:
		err = s.dropGenerations(ctx, tx)
	case sweepPages:
		err = s.sweepPages(tx, ids, through)
	case sweepObjects:
		err = s.sweepObjects(tx, ids, through)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) dropGenerations(ctx context.Context, tx *sql.Tx) error {
	s.reclaim.dropPending = false
	s.mu.Lock()
	keep := []any{s.head.id}
	for id := range s.pins {
		keep = append(keep, id)
	}
	s.mu.Unlock()
	query := "SELECT id FROM generations WHERE id<0 AND id NOT IN (?" + strings.Repeat(",?", len(keep)-1) + ")"
	var working bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='private_work')").Scan(&working); err != nil {
		return err
	}
	if working {
		query += " AND id NOT IN (SELECT gen FROM private_work UNION SELECT base FROM private_work)"
	}
	query += " LIMIT 1"
	for work := int64(reclaimWork); work > 0; {
		if work < reclaimWork && s.writer.waiting.Load() {
			break
		}
		var id int64
		err := tx.QueryRow(query, keep...).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			// Capture private roots too. Subsequent steps path-copy their
			// frozen pages, and unfinished objects need an explicit mark
			// until the step that links them into the directory.
			if err := s.reclaim.begin(tx); err != nil || !working {
				return err
			}
			rows, err := tx.Query("SELECT building FROM private_work WHERE building>0")
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					return err
				}
				s.reclaim.objects.set(id)
			}
			return rows.Err()
		}
		if err != nil {
			return err
		}
		res, err := tx.Exec("DELETE FROM changed_keys WHERE (gen,k) IN (SELECT gen,k FROM changed_keys WHERE gen=? LIMIT ?)", id, work)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if work -= n + 1; n > 0 && work <= 0 {
			s.reclaim.dropPending = true
			return nil // the rest of this generation's keys wait for the next piece
		}
		for _, query := range []string{"DELETE FROM directory WHERE gen=?", "DELETE FROM indexed WHERE gen=?", "DELETE FROM generations WHERE id=?"} {
			if _, err := tx.Exec(query, id); err != nil {
				return err
			}
		}
	}
	s.reclaim.dropPending = true
	return nil
}

// begin fixes the boundary and immutable directory roots.
func (r *reclaim) begin(tx *sql.Tx) error {
	*r = reclaim{phase: markReachable}
	if err := tx.QueryRow("INSERT INTO index_pages(owner,data,digest) VALUES(0,x'00',x'') RETURNING id").Scan(&r.pageLimit); err != nil {
		return err
	}
	if err := tx.QueryRow("INSERT INTO objects(size) VALUES(0) RETURNING id").Scan(&r.objectLimit); err != nil {
		return err
	}
	rows, err := tx.Query("SELECT kind,ref FROM directory")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind int
		var raw []byte
		if err := rows.Scan(&kind, &raw); err != nil {
			return err
		}
		var ref pageRef
		if _, err := binary.Decode(raw, binary.BigEndian, &ref); err != nil {
			return ErrCorrupt
		}
		r.reach(ref, ordering(kind))
	}
	return rows.Err()
}

func (r *reclaim) reach(ref pageRef, kind ordering) {
	if ref.ID > 0 && !r.pages.set(ref.ID) {
		r.todo = append(r.todo, reclaimRef{ref, kind})
	}
}

func (r *reclaim) mark(ctx context.Context, tx *sql.DB) error {
	for range reclaimWork {

		if len(r.todo) == 0 {
			r.phase, r.after = sweepPages, 0
			return nil
		}
		next := r.todo[len(r.todo)-1]
		r.todo = r.todo[:len(r.todo)-1]
		data, err := (directory{ctx, tx, 0, next.kind}).page(next.ref)
		if err != nil {
			return err
		}
		if next.ref.Branch {
			refs, err := children(data)
			if err != nil {
				return err
			}
			for _, ref := range refs {
				r.reach(ref, next.kind)
			}
		} else if next.kind == primary {
			if len(data)%primary.width() != 0 {
				return ErrCorrupt
			}
			for ; len(data) > 0; data = data[primary.width():] {
				r.objects.set(int64(binary.BigEndian.Uint64(data[recordWidth:])))
			}
		}
	}
	return nil
}

// candidates reads one batch of identifiers below the mark boundary.
// Marked rows need no write transaction.
func (r *reclaim) candidates(ctx context.Context, db *sql.DB, table string, limit int64, marked bitset) ([]int64, int64, error) {
	rows, err := db.QueryContext(ctx, "SELECT id FROM "+table+" WHERE id>? AND id<? ORDER BY id LIMIT ?", r.after, limit, reclaimWork)
	if err != nil {
		return nil, r.after, err
	}
	defer rows.Close()
	var ids []int64
	through := r.after
	for rows.Next() {
		if err := rows.Scan(&through); err != nil {
			return nil, r.after, err
		}
		if !marked.has(through) {
			ids = append(ids, through)
		}
	}
	return ids, through, rows.Err()
}

func (s *Store) sweepPages(tx *sql.Tx, ids []int64, through int64) error {
	r := &s.reclaim
	for i, id := range ids {
		if i > 0 && s.writer.waiting.Load() {
			return nil
		}
		if _, err := tx.Exec("DELETE FROM index_pages WHERE id=?", id); err != nil {
			return err
		}
		s.pages.drop(id)
		r.after = id
	}
	r.after = through
	if len(ids) == 0 {
		r.phase, r.after = sweepObjects, 0
	}
	return nil
}

func (s *Store) sweepObjects(tx *sql.Tx, ids []int64, through int64) error {
	r := &s.reclaim
	// A legacy generation names its values in facts, and a private one
	// may still be writing a value that no key names yet.
	named := "SELECT EXISTS(SELECT 1 FROM facts WHERE object=?1)"
	var working bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='private_work')").Scan(&working); err != nil {
		return err
	}
	if working {
		named += " OR EXISTS(SELECT 1 FROM private_work WHERE building=?1)"
	}
	work := int64(reclaimWork)
	for i, id := range ids {
		if i > 0 && s.writer.waiting.Load() {
			return nil
		}
		if work <= 0 {
			return nil // never delete a value's row without its pages
		}
		if r.reused.has(id) {
			r.after = id
			continue
		}
		var live bool
		if err := tx.QueryRow(named, id).Scan(&live); err != nil {
			return err
		}
		if live {
			r.after = id
			continue
		}
		// Never offer a partly deleted value to a later comparison.
		if _, err := tx.Exec("UPDATE objects SET bucket=NULL WHERE id=?", id); err != nil {
			return err
		}
		res, err := tx.Exec("DELETE FROM pages WHERE rowid IN (SELECT rowid FROM pages WHERE object=? LIMIT ?)", id, work)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if work -= n + 1; n > 0 && work <= 0 {
			return nil // a large value takes more than one piece
		}
		if _, err := tx.Exec("DELETE FROM objects WHERE id=?", id); err != nil {
			return err
		}
		r.after = id
	}
	r.after = through
	if len(ids) == 0 {
		// Smaller numbers may be reused from here on.
		if _, err := tx.Exec("DELETE FROM index_pages WHERE id=? AND owner=0", r.pageLimit); err != nil {
			return err
		}
		if _, err := tx.Exec("DELETE FROM objects WHERE id=?", r.objectLimit); err != nil {
			return err
		}
		*r = reclaim{}
	}
	return nil
}

// keepObject records a value that a later write found by its content or
// linked from a private traversal row, which marking may not have reached.
func (s *Store) keepObject(id int64) {
	if id < s.reclaim.objectLimit {
		s.reclaim.reused.set(id)
	}
}
