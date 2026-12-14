package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Read a pre-budget inline BLOB or the ordered parts through one pinned
// SQLite snapshot. A retired row can still exist while being reclaimed.
type journalReader struct {
	ctx  context.Context
	tx   *sql.Tx
	seq  uint64
	part int64
	buf  []byte
}

func (r *journalReader) Read(p []byte) (int, error) {
	if len(r.buf) == 0 {
		var size int64
		err := r.tx.QueryRowContext(r.ctx, `SELECT part,length(batch),CASE WHEN length(batch)<=? THEN batch END
			FROM migration_parts WHERE seq=? AND part>? ORDER BY part LIMIT 1`, journalPartBytes, r.seq, r.part).Scan(&r.part, &size, &r.buf)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, io.EOF
		}
		if err != nil {
			return 0, err
		}
		if size != int64(len(r.buf)) || size == 0 {
			return 0, errJournalRecord
		}
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

var errJournalRecord = errors.New("store: invalid migration journal record")

func (d *DB) readJournal(ctx context.Context, id string, seq uint64, fn func(io.Reader) error) error {
	err := d.Read(func(t *Tx) error {
		var size sql.NullInt64
		err := t.tx.QueryRowContext(ctx, `SELECT length(batch) FROM migration_pins
			LEFT JOIN migration_journal ON seq=? AND seq>(SELECT applied FROM migration_pins WHERE id='')
			WHERE id=? AND id<>''`, seq, id).Scan(&size)
		if errors.Is(err, sql.ErrNoRows) {
			return publicationExpired()
		}
		if err != nil {
			return err
		}
		if !size.Valid {
			return sql.ErrNoRows
		}
		if size.Int64 > 0 {
			return readBlob(ctx, t.tx, "migration_journal", "batch", int64(seq), size.Int64, fn)
		}
		return fn(&journalReader{ctx: ctx, tx: t.tx, seq: seq, part: -2})
	})
	if err != nil {
		return fmt.Errorf("store: journal sequence %d: %w", seq, err)
	}
	return nil
}

// Accept both the original header-first encoding and streamed effects
// first. All effects are tentative until the trailer, counters and
// exact sequence have been checked. Never hand migration data to Raft.
func decodeJournal(r io.Reader, b *writeBatch, apply func(effect) error) error {
	var expected [sha256.Size]byte
	if _, err := io.ReadFull(r, expected[:]); err != nil {
		return err
	}
	h := sha256.New()
	dec := json.NewDecoder(io.TeeReader(r, h))
	first, err := dec.Token()
	if err != nil || first != json.Delim('{') {
		return errJournalRecord
	}
	fields := map[string]any{"Format": &b.Format, "Schema": &b.Schema, "Base": &b.Base, "At": &b.At, "Receipt": &b.Receipt, "JournalOnly": &b.JournalOnly, "Counters": &b.Counters, "Effects": nil}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		field, found := fields[key]
		if !ok || !found {
			return errJournalRecord
		}
		delete(fields, key)
		if key != "Effects" {
			if err := dec.Decode(field); err != nil {
				return err
			}
			continue
		}
		start, err := dec.Token()
		if err != nil || start != json.Delim('[') {
			return errJournalRecord
		}
		for dec.More() {
			var e effect
			if err := dec.Decode(&e); err != nil {
				return err
			}
			if err := apply(e); err != nil {
				return err
			}
		}
		if end, err := dec.Token(); err != nil || end != json.Delim(']') {
			return errJournalRecord
		}
	}
	delete(fields, "JournalOnly")
	if end, err := dec.Token(); err != nil || end != json.Delim('}') || len(fields) != 0 {
		return errJournalRecord
	}
	if _, err := dec.Token(); err != io.EOF || expected != [32]byte(h.Sum(nil)) {
		return errJournalRecord
	}
	if b.Format != batchFormat || b.Schema != batchSchema || b.Receipt.ID == "" || b.Receipt.Seq != b.Base+1 {
		return errJournalRecord
	}
	return nil
}

// ReplayNext advances only the registered seed. The touched-key index
// lives in SQLite, including repeated updates and rowid reuse. XOR each
// before and after image once, exactly as for an inline legacy replay.
func (j *Journal) ReplayNext(ctx context.Context, seed *DB) error {
	j.db.migration.RLock()
	defer j.db.migration.RUnlock()
	if j.db.owner != j {
		return errJournalOwner
	}
	if seed.role != migrationSeed {
		return errSeed
	}
	seed.wmu.Lock()
	defer seed.wmu.Unlock()
	tx, err := seed.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := checkSeed(tx); err != nil {
		return err
	}
	if err := seed.checkBase(tx); err != nil {
		return err
	}
	var id string
	var saved []byte
	if err := tx.QueryRow("SELECT pin,checksum FROM seed_pin WHERE singleton=1").Scan(&id, &saved); err != nil {
		return err
	}
	if len(saved) != sha256.Size {
		return errJournalRecord
	}
	sum := rowChecksum(saved)
	if _, err := tx.Exec("CREATE TEMP TABLE touched(tbl TEXT,n INTEGER,PRIMARY KEY(tbl,n)) WITHOUT ROWID"); err != nil {
		return err
	}
	fold := func(table string, n int64) error {
		return sum.fold(ctx, tx, nil, table, "SELECT rowid,* FROM "+table+" WHERE rowid=?", n)
	}
	apply := func(e effect) error {
		if columns(e.Table, e.Delete) == nil {
			return errJournalRecord
		}
		res, err := tx.Exec("INSERT OR IGNORE INTO touched VALUES(?,?)", e.Table, e.RowID)
		if err != nil {
			return err
		}
		if changed, err := res.RowsAffected(); err != nil {
			return err
		} else if changed > 0 {
			if err := fold(e.Table, e.RowID); err != nil {
				return err
			}
		}
		return e.apply(tx)
	}
	// Record the implicit counters as well as explicit journal effects.
	// Keep this suffix in the seed transaction across a crash between SQL
	// replay and projection publication.
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS seed_delta(tbl TEXT,n INTEGER,seq INTEGER,PRIMARY KEY(tbl,n)) WITHOUT ROWID;
 INSERT OR IGNORE INTO touched SELECT 'sqlite_sequence',rowid FROM sqlite_sequence`); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT OR IGNORE INTO seed_delta VALUES('',0,?)", seed.seq); err != nil {
		return err
	}
	var b writeBatch
	if err := sum.fold(ctx, tx, nil, "sqlite_sequence", "SELECT rowid,* FROM sqlite_sequence"); err != nil {
		return err
	}
	if err := j.db.readJournal(ctx, id, seed.seq+1, func(r io.Reader) error { return decodeJournal(r, &b, apply) }); err != nil {
		return err
	}
	if b.Base != seed.seq {
		return errJournalRecord
	}
	if err := b.verify(tx); err != nil {
		return err
	}
	if !b.JournalOnly {
		if err := sum.fold(ctx, tx, nil, "receipts", "SELECT rowid,* FROM receipts WHERE id=?", b.Receipt.ID); err != nil {
			return err
		}
		if err := b.Receipt.save(tx); err != nil {
			return err
		}
	}
	rows, err := tx.Query("SELECT tbl,n FROM touched WHERE tbl!='sqlite_sequence'")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var table string
		var n int64
		if err := rows.Scan(&table, &n); err != nil {
			return err
		}
		if err := fold(table, n); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !b.JournalOnly {
		if _, err := tx.Exec("INSERT OR IGNORE INTO touched SELECT 'receipts',rowid FROM receipts WHERE id=?", b.Receipt.ID); err != nil {
			return err
		}
	}
	if _, err := tx.Exec("INSERT OR IGNORE INTO touched SELECT 'sqlite_sequence',rowid FROM sqlite_sequence"); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT OR REPLACE INTO seed_delta SELECT tbl,n,? FROM touched", b.Receipt.Seq); err != nil {
		return err
	}
	if _, err := tx.Exec("DROP TABLE touched"); err != nil {
		return err
	}
	if err := sum.foldBatch(tx, &b); err != nil {
		return err
	}
	if _, err := tx.Exec("UPDATE seed_pin SET checksum=? WHERE singleton=1", sum[:]); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	seed.seq = b.Receipt.Seq
	seed.wakeReaders()
	return nil
}
