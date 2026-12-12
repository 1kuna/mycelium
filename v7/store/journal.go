package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// A seed may trail by this many committed source transactions. Bound the
// journal even across source restarts, clock changes and idle seed clients.
const maxSeedLag = 4096

// Journal bookkeeping is local to the migration source. The empty ID is
// the retained lower boundary. Named rows protect independent seed cursors.
func (d *DB) updateJournal(fn func(*sql.Tx) error) error {
	if d.role != standalone {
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
	if err := fn(tx); err != nil {
		return err
	}
	if _, err := d.journaling(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// StartJournal pins subsequent writes before the first online backup.
// Repeating the call preserves the original boundary and all seed pins.
func (d *DB) StartJournal() error {
	return d.updateJournal(func(tx *sql.Tx) error {
		_, err := tx.Exec("INSERT INTO migration_pins VALUES('',?) ON CONFLICT DO NOTHING", d.seq)
		return err
	})
}

// StopJournal ends an abandoned or sealed migration after its last seed
// has been released or expired.
func (d *DB) StopJournal() error {
	return d.updateJournal(func(tx *sql.Tx) error {
		var active int
		if err := tx.QueryRow("SELECT count(*) FROM migration_pins WHERE id<>''").Scan(&active); err != nil {
			return err
		}
		if active != 0 {
			return errors.New("store: migration still has active seeds")
		}
		_, err := tx.Exec("DELETE FROM migration_journal; DELETE FROM migration_pins")
		return err
	})
}

func (d *DB) pinSeed(id string) error {
	if id == "" {
		return errors.New("store: missing seed identity")
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		active, err := d.journaling(tx)
		if err != nil {
			return err
		}
		if !active {
			return errors.New("store: seed requires a journal")
		}
		_, err = tx.Exec("INSERT INTO migration_pins VALUES(?,?)", id, d.seq)
		return err
	})
}

// SeedPins recovers the source's durable list after a coordinator crash.
// Before starting new backups, reconcile it with the saved copies and
// release any pin whose backup never reached the coordinator's journal.
// A late release can only affect the exact backup in this snapshot.
func (d *DB) SeedPins() ([]string, error) {
	if d.role != standalone {
		return nil, errSeed
	}
	rows, err := d.r.Query("SELECT id FROM migration_pins WHERE id<>'' ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pins []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		pins = append(pins, id)
	}
	return pins, rows.Err()
}

// AdvanceSeed records a verified durable apply point. Each independently
// replaying copy needs its own backup pin. An expired copy must reseed.
func (d *DB) AdvanceSeed(id string, applied uint64) error {
	return d.movePin(id, &applied)
}

// ReleaseSeed retires a seed that will never again need this journal.
func (d *DB) ReleaseSeed(id string) error {
	return d.movePin(id, nil)
}

func (d *DB) movePin(id string, applied *uint64) error {
	if id == "" {
		return errors.New("store: missing seed identity")
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		var old uint64
		if err := tx.QueryRow("SELECT applied FROM migration_pins WHERE id=?", id).Scan(&old); err != nil {
			return err
		}
		if applied == nil {
			if _, err := tx.Exec("DELETE FROM migration_pins WHERE id=?", id); err != nil {
				return err
			}
		} else {
			if *applied < old || *applied > d.seq {
				return errors.New("store: seed cursor outside source history")
			}
			if _, err := tx.Exec("UPDATE migration_pins SET applied=? WHERE id=?", *applied, id); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(`UPDATE migration_pins SET applied=coalesce(
			(SELECT min(applied) FROM migration_pins WHERE id<>''),?) WHERE id=''`, d.seq); err != nil {
			return err
		}
		_, err := tx.Exec("DELETE FROM migration_journal WHERE seq <= (SELECT applied FROM migration_pins WHERE id='')")
		return err
	})
}

// Read the marker inside each writer's transaction. Even a handle opened
// before StartJournal must either capture its changes or fail the write.
func (d *DB) journaling(tx *sql.Tx) (bool, error) {
	var tail, current uint64
	err := tx.QueryRow(`SELECT coalesce((SELECT max(seq) FROM migration_journal), applied),
		coalesce((SELECT value FROM meta WHERE key='seq'),0)
		FROM migration_pins WHERE id=''`).Scan(&tail, &current)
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
	// The batch owns this receipt. Only externally retryable operations
	// need a separate row that can outlive migration history.
	b.JournalOnly = true
	b.At = c.At.UnixNano()
	b.Counters, err = counters(t.tx)
	if err != nil {
		return err
	}
	data, err := b.encode()
	if err != nil {
		return err
	}
	return appendJournal(t.tx, c.Seq, data)
}

func appendJournal(tx *sql.Tx, seq uint64, data []byte) error {
	if _, err := tx.Exec("INSERT INTO migration_journal(seq,batch) VALUES(?,?)", seq, data); err != nil {
		return err
	}
	if seq <= maxSeedLag {
		return nil
	}
	// Both internal and client writes fence lagging copies in the same
	// transaction as the append. Slide the floor one batch per commit,
	// leaving bulk retirement to the next acknowledgement or release.
	floor := seq - maxSeedLag
	if _, err := tx.Exec("DELETE FROM migration_pins WHERE id<>'' AND applied<?", floor); err != nil {
		return err
	}
	if _, err := tx.Exec("UPDATE migration_pins SET applied=? WHERE id='' AND applied<?", floor, floor); err != nil {
		return err
	}
	_, err := tx.Exec("DELETE FROM migration_journal WHERE seq<=?", floor)
	return err
}

// JournalBatch reads one exact sequence after the seed. A missing or
// corrupt record is a failed migration, never permission to skip ahead.
func (d *DB) JournalBatch(id string, seq uint64) ([]byte, error) {
	var data []byte
	if err := d.r.QueryRow(`SELECT batch FROM migration_journal WHERE seq=?
		AND EXISTS(SELECT 1 FROM migration_pins WHERE id=? AND id<>'')`, seq, id).Scan(&data); err != nil {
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
