package paged

import (
	"context"

	"database/sql"
	"encoding/binary"
	"errors"
	"io"
)

// PrepareIndex runs during seed or snapshot admission, before serving.
// An interrupted build has no indexed row. Rebuild only that unpublished
// side index. Positive generations keep their original facts for replay.
func (s *Store) PrepareIndex(ctx context.Context) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	stop := ctx
	ctx = uninterrupted(ctx)
	if !s.reserve(preparation, workBytes, false) {
		return busy("preparation pool full")
	}
	defer s.release(preparation, workBytes)
	gen := s.head.id
	if gen < 0 {
		return nil
	}
	if err := s.awaitWAL(stop); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, indexSchema); err != nil {
		return err
	}
	var ready bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM indexed WHERE gen=?)", gen).Scan(&ready); err != nil {
		return err
	}
	if ready {
		return nil
	}
	if err := s.removeIndex(stop, gen); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, "DROP TABLE IF EXISTS temp.build_keys; CREATE TEMP TABLE build_keys(k BLOB PRIMARY KEY) WITHOUT ROWID"); err != nil {
		return err
	}
	defer s.db.Exec("DROP TABLE IF EXISTS temp.build_keys")
	empty, _ := binary.Append(nil, binary.BigEndian, pageRef{Hash: new(frontier).sum()})
	if _, err := s.db.ExecContext(ctx, "INSERT INTO directory VALUES(?,0,?),(?,1,?)", gen, empty, gen, empty); err != nil {
		return err
	}
	var after Key
	var count, total, payload int64
	var h frontier
	// Indexing an old projection or an installed snapshot writes one leaf
	// per transaction. Let the serving checkpoint owner reset between
	// leaves just as it can between private decision steps.
	beginLeaf := func() (*sql.Tx, error) {
		if err := s.awaitWAL(stop); err != nil {
			return nil, err
		}
		return s.db.BeginTx(ctx, nil)
	}
	for {
		tx, err := beginLeaf()
		if err != nil {
			return err
		}
		data := make([]byte, 0, leafCapacity*primary.width())
		for range leafCapacity {
			r, id, err := nextRecord(ctx, tx, gen, after)
			if err == io.EOF {
				break
			}
			if err != nil {
				tx.Rollback()
				return err
			}
			var seen bool
			if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM build_keys WHERE k>=? AND k<=?)", reverseKey(id, Key{}), reverseKey(id, maxKey)).Scan(&seen); err != nil {
				tx.Rollback()
				return err
			}
			if !seen {
				payload += r.Size
			}
			if _, err := tx.Exec("INSERT INTO build_keys VALUES(?)", reverseKey(id, r.Key)); err != nil {
				tx.Rollback()
				return err
			}

			data, _ = binary.Append(data, binary.BigEndian, r)
			h.record(r)
			data = binary.BigEndian.AppendUint64(data, uint64(id))
			after = r.Key
			count++
			total += r.Size
		}
		if len(data) > 0 {
			if err := (directory{ctx, tx, gen, primary}).save(data); err != nil {
				tx.Rollback()
				return err
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		if len(data) < cap(data) {
			break
		}
	}
	if count != s.head.Count || total != s.head.Bytes || h.sum() != s.head.Digest {
		return ErrCorrupt
	}
	cursor := []byte{}
	for {
		data := make([]byte, 0, leafCapacity*reverse.width())
		rows, err := s.db.QueryContext(ctx, "SELECT k FROM build_keys WHERE k>? ORDER BY k LIMIT ?", cursor, leafCapacity)
		if err != nil {
			return err
		}
		for rows.Next() {
			if err := rows.Scan(&cursor); err != nil {
				rows.Close()
				return err
			}
			data = append(data, cursor...)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if len(data) > 0 {
			tx, err := beginLeaf()
			if err != nil {
				return err
			}
			if err := (directory{ctx, tx, gen, reverse}).save(data); err != nil {
				tx.Rollback()
				return err
			}
			if err := tx.Commit(); err != nil {
				return err
			}
		}
		if len(data) < cap(data) {
			break
		}
	}
	if err := s.awaitWAL(stop); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "INSERT INTO indexed VALUES(?,?)", gen, payload)
	return err
}

var maxKey = Key{Space: ^Space(0), Owner: ^uint64(0), Seq: ^uint64(0), Ordinal: ^uint64(0)}

func (s *Store) removeIndex(ctx context.Context, gen int64) error {
	if err := s.removeChildren(ctx, gen, "DELETE FROM directory WHERE gen=?"); err != nil {
		return err
	}
	return s.remove(ctx, gen, "DELETE FROM changed_keys WHERE (gen,k) IN (SELECT gen,k FROM changed_keys WHERE gen=? LIMIT 128)", "DELETE FROM indexed WHERE gen=?")
}

// Rebuild marks under the writer lock. A crash can discard the temporary
// marks because no object is freed until the entire live set is marked.
// Read one physical leaf at a time even when many pins share the page.
func (s *Store) markIndex(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, `DROP TABLE IF EXISTS temp.index_marks;
 CREATE TEMP TABLE index_marks(object INTEGER PRIMARY KEY)`); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `DROP TABLE IF EXISTS temp.live_pages;
 CREATE TEMP TABLE live_pages(id INTEGER PRIMARY KEY)`); err != nil {
		return err
	}
	defer s.db.Exec("DROP TABLE IF EXISTS temp.live_pages")
	gen := int64(-1 << 63)
	var kind int
	for {
		var raw []byte
		err := s.db.QueryRowContext(ctx, "SELECT gen,kind,ref FROM directory WHERE (gen,kind)>(?,?) ORDER BY gen,kind LIMIT 1", gen, kind).Scan(&gen, &kind, &raw)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return err
		}
		var ref pageRef
		if _, err := binary.Decode(raw, binary.BigEndian, &ref); err != nil {
			return ErrCorrupt
		}
		if err := (directory{ctx, s.db, gen, ordering(kind)}).mark(ref); err != nil {
			return err
		}
	}
	// A collected page's ID can be reused, so forget every cached page,
	// and again after the delete so no read begun meanwhile fills it.
	s.pages.clear()
	defer s.pages.clear()
	_, err := s.db.ExecContext(ctx, "DELETE FROM index_pages WHERE id NOT IN (SELECT id FROM live_pages)")
	return err
}

func (d directory) mark(ref pageRef) error {
	if ref.ID == 0 {
		return nil
	}
	res, err := d.db.ExecContext(d.ctx, "INSERT OR IGNORE INTO live_pages VALUES(?)", ref.ID)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	data, err := d.page(ref)
	if err != nil {
		return err
	}
	if ref.Branch {
		refs, err := children(data)
		if err != nil {
			return err
		}
		for _, r := range refs {
			if err := d.mark(r); err != nil {
				return err
			}
		}
	} else if d.kind == primary {
		if len(data)%primary.width() != 0 {
			return ErrCorrupt
		}
		for len(data) > 0 {
			id := int64(binary.BigEndian.Uint64(data[recordWidth:]))
			if _, err := d.db.ExecContext(d.ctx, "INSERT OR IGNORE INTO index_marks VALUES(?)", id); err != nil {
				return err
			}
			data = data[primary.width():]
		}
	}
	return nil
}

// Materialize one logical batch for historical executors and metadata
// updates. Keep their continuations independent of the physical layout.
func unpack(ctx context.Context, db statements, from, to int64, after *Key) (bool, error) {
	for range batchSize {
		rec, id, err := nextRecord(ctx, db, from, *after)
		if err == io.EOF {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO facts VALUES(?,?,?,?)", to, rec.Key.bytes(), rec.Attribute, id); err != nil {
			return false, err
		}
		*after = rec.Key
	}
	return false, nil
}
