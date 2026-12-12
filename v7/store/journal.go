package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// StartJournal pins every subsequent write for a migration. The marker
// precedes the online backup and survives a process restart. Repeating this
// call preserves the original boundary and every retained batch.
func (d *DB) StartJournal() error {
	if d.seed {
		return errSeed
	}
	d.wmu.Lock()
	defer d.wmu.Unlock()
	tx, err := d.w.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := d.checkBase(tx); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO meta(key,value) VALUES('journal_from',?) ON CONFLICT DO NOTHING", d.seq); err != nil {
		return err
	}
	if _, err := d.journaling(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Read the marker inside each writer's transaction. Even a handle opened
// before StartJournal must either capture its changes or fail the write.
func (d *DB) journaling(tx *sql.Tx) (bool, error) {
	var tail, current uint64
	err := tx.QueryRow(`SELECT coalesce((SELECT max(seq) FROM migration_journal), value),
		coalesce((SELECT value FROM meta WHERE key='seq'),0)
		FROM meta WHERE key='journal_from'`).Scan(&tail, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if tail != current || current != d.seq {
		return false, fmt.Errorf("store: journal ends at %d, queue at %d, expected %d", tail, current, d.seq)
	}
	return true, nil
}

func (t *Tx) journalWrite(c Commit) error {
	b := t.batch
	// Standalone Write accepts an internal transaction, with no external
	// retry identity. Bind its sequence to the ordered effects it requested.
	effects, err := json.Marshal(b.Effects)
	if err != nil {
		return err
	}
	op := Operation{ID: fmt.Sprintf("standalone/%d", c.Seq), Digest: sha256.Sum256(effects)}
	b.Receipt = Receipt{Operation: op, Seq: c.Seq}
	b.At = c.At.UnixNano()
	b.Counters, err = counters(t.tx)
	if err != nil {
		return err
	}
	data, err := b.encode()
	if err != nil {
		return err
	}
	if err := b.Receipt.save(t.tx); err != nil {
		return err
	}
	return appendJournal(t.tx, c.Seq, data)
}

func appendJournal(tx *sql.Tx, seq uint64, data []byte) error {
	_, err := tx.Exec("INSERT INTO migration_journal(seq,batch) VALUES(?,?)", seq, data)
	return err
}

// JournalBatch reads one exact sequence after the seed. A missing or
// corrupt record is a failed migration, never permission to skip ahead.
func (d *DB) JournalBatch(seq uint64) ([]byte, error) {
	var data []byte
	if err := d.r.QueryRow("SELECT batch FROM migration_journal WHERE seq=?", seq).Scan(&data); err != nil {
		return nil, fmt.Errorf("store: journal sequence %d: %w", seq, err)
	}
	var b writeBatch
	if err := b.decode(data); err != nil {
		return nil, err
	}
	if b.Receipt.Seq != seq {
		return nil, fmt.Errorf("store: journal sequence %d holds %d", seq, b.Receipt.Seq)
	}
	return data, nil
}
