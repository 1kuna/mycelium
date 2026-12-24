package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
)

// ID names this queue. A backup carries it, so one queue never replaces the
// backup of another, and a worker that moved here accepts no other queue.
func (d *DB) ID() uint64 { return d.id }

// Generation tells a queue from the copies restored from its backups. They
// share its ID, because the machines that moved to the queue must accept the
// restored one, but from then on their decisions differ. It is 0 until a
// restore, and each restore draws a new one.
func (d *DB) Generation() uint64 { return d.generation }

func randomID() uint64 {
	var raw [8]byte
	rand.Read(raw[:])
	return binary.BigEndian.Uint64(raw[:]) >> 1 // SQLite integers are signed
}

func (d *DB) identify() error {
	_, err := d.Write(func(t *Tx) error {
		if err := t.tx.QueryRow("SELECT coalesce((SELECT value FROM meta WHERE key='generation'),0)").Scan(&d.generation); err != nil {
			return err
		}
		err := t.tx.QueryRow("SELECT value FROM meta WHERE key='queue'").Scan(&d.id)
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		d.id = randomID()
		if _, err = t.insert("INSERT INTO meta(key,value) VALUES('queue',?)", d.id); err != nil {
			return err
		}
		// The release before this one converts any database without these, and
		// can't do that to one that never had the old form. Drop them once no
		// queue goes back to it.
		if _, err = t.insert("INSERT INTO meta(key,value) VALUES('completion_deliveries',1) ON CONFLICT(key) DO NOTHING"); err != nil {
			return err
		}
		// Not a Put: nothing a subscriber hears about has changed.
		_, err = t.insert("INSERT INTO settings(id,data) VALUES('core.attempt-custody-v1',?) ON CONFLICT(id) DO NOTHING", []byte("true"))
		return err
	})
	return err
}
