package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"

	"mycelium/v7/internal/quietsql"
)

// ID names this queue. A backup carries it, so one queue never replaces the
// backup of another, and a worker that moved here accepts no other queue.
func (d *DB) ID() uint64 { return d.id }

func (d *DB) identify() error {
	_, err := d.Write(func(t *Tx) error {
		err := t.tx.QueryRow("SELECT value FROM meta WHERE key='queue'").Scan(&d.id)
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var raw [8]byte
		rand.Read(raw[:])
		d.id = binary.BigEndian.Uint64(raw[:]) >> 1 // SQLite integers are signed
		_, err = t.insert("meta", "INSERT INTO meta(key,value) VALUES('queue',?)", d.id)
		return err
	})
	return err
}

// ReadID reads the number of the closed queue database at path.
func ReadID(path string) (id uint64, err error) {
	path, err = sqlitePath(path)
	if err != nil {
		return 0, err
	}
	db := quietsql.Open(sqliteDSN(path, "mode=ro&_pragma=query_only(1)"))
	defer db.Close()
	err = db.QueryRow("SELECT value FROM meta WHERE key='queue'").Scan(&id)
	return id, err
}
