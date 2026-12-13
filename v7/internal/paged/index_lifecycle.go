package paged

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"io"
	"math"
)

// PrepareIndex runs during seed or snapshot admission, before serving.
// An interrupted build has no indexed row. Rebuild only that unpublished
// side index. Positive generations keep their original facts for replay.
func (s *Store) PrepareIndex(ctx context.Context) error {
	if !s.writer.TryLock() {
		return ErrBusy
	}
	defer s.writer.Unlock()
	if !s.reserve(preparation, workBytes, false) {
		return ErrBusy
	}
	defer s.release(preparation, workBytes)
	gen := s.head.id
	if gen < 0 {
		return nil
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
	if err := s.removeIndex(ctx, gen); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, "DROP TABLE IF EXISTS temp.build_keys; CREATE TEMP TABLE build_keys(k BLOB PRIMARY KEY) WITHOUT ROWID"); err != nil {
		return err
	}
	defer s.db.Exec("DROP TABLE IF EXISTS temp.build_keys")
	var after Key
	var count, total, payload int64
	h := sha256.New()
	for {
		tx, err := s.db.BeginTx(ctx, nil)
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
			start := len(data)
			data, _ = binary.Append(data, binary.BigEndian, r)
			h.Write(data[start:])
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
	if count != s.head.Count || total != s.head.Bytes || [32]byte(h.Sum(nil)) != s.head.Digest {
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
			tx, err := s.db.BeginTx(ctx, nil)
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
	_, err := s.db.ExecContext(ctx, "INSERT INTO indexed VALUES(?,?)", gen, payload)
	return err
}

var maxKey = Key{Space: ^Space(0), Owner: ^uint64(0), Seq: ^uint64(0), Ordinal: ^uint64(0)}

func (s *Store) removeIndex(ctx context.Context, gen int64) error {
	if err := s.removeChildren(ctx, gen, "DELETE FROM directory WHERE (gen,kind,lo) IN (SELECT gen,kind,lo FROM directory WHERE gen=? LIMIT 128)"); err != nil {
		return err
	}
	return s.remove(ctx, gen, "DELETE FROM changed_keys WHERE (gen,k) IN (SELECT gen,k FROM changed_keys WHERE gen=? LIMIT 128)", "DELETE FROM indexed WHERE gen=?")
}

// Rebuild marks under the writer lock. A crash can discard the temporary
// marks because no object is freed until the entire live set is marked.
// Read one physical leaf at a time even when many pins share the page.
func (s *Store) markIndex(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, `DROP TABLE IF EXISTS temp.index_marks;
 CREATE TEMP TABLE index_marks(object INTEGER PRIMARY KEY);
 DROP TABLE IF EXISTS temp.live_pages;
 CREATE TEMP TABLE live_pages(page INTEGER PRIMARY KEY, kind INTEGER NOT NULL)`); err != nil {
		return err
	}
	defer s.db.Exec("DROP TABLE IF EXISTS temp.live_pages")
	var gen int64 = math.MinInt64
	var kind int
	lo := []byte{}
	for {
		rows, err := s.db.QueryContext(ctx, `SELECT gen,kind,lo,page FROM directory
 WHERE (gen,kind,lo)>(?,?,?) ORDER BY gen,kind,lo LIMIT 128`, gen, kind, lo)
		if err != nil {
			return err
		}
		var pages [128][2]int64
		n := 0
		for rows.Next() {
			if err := rows.Scan(&gen, &kind, &lo, &pages[n][0]); err != nil {
				rows.Close()
				return err
			}
			pages[n][1] = int64(kind)
			n++
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		for _, p := range pages[:n] {
			if _, err := tx.Exec("INSERT OR IGNORE INTO live_pages VALUES(?,?)", p[0], p[1]); err != nil {
				tx.Rollback()
				return err
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		if n < len(pages) {
			break
		}
	}
	var after int64
	for {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		var data, digest []byte
		var live, records bool
		err = tx.QueryRow(`SELECT id,data,digest,EXISTS(SELECT 1 FROM live_pages WHERE page=id),
   EXISTS(SELECT 1 FROM live_pages WHERE page=id AND kind=0)
   FROM index_pages WHERE id>? ORDER BY id LIMIT 1`, after).Scan(&after, &data, &digest, &live, &records)
		if err != nil {
			tx.Rollback()
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		}
		if !live {
			_, err = tx.Exec("DELETE FROM index_pages WHERE id=?", after)
		} else if records {
			if len(digest) != 32 || [32]byte(digest) != sha256.Sum256(data) || len(data)%primary.width() != 0 {
				tx.Rollback()
				return ErrCorrupt
			}
			for len(data) > 0 {
				id := int64(binary.BigEndian.Uint64(data[recordWidth:]))
				if _, err = tx.Exec("INSERT OR IGNORE INTO index_marks VALUES(?)", id); err != nil {
					break
				}
				data = data[primary.width():]
			}
		}
		if err != nil {
			tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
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
