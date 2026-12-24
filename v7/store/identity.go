package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"

	"mycelium/v7/contract"
	"mycelium/v7/internal/quietsql"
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
		_, err = t.insert("meta", "INSERT INTO meta(key,value) VALUES('queue',?)", d.id)
		return err
	})
	return err
}

// ReadMoved reads the number of the closed queue database at path, and the
// move recorded in it, if any.
func ReadMoved(path string) (id uint64, move []byte, err error) {
	path, err = sqlitePath(path)
	if err != nil {
		return 0, nil, err
	}
	db := quietsql.Open(sqliteDSN(path, "mode=ro&_pragma=query_only(1)"))
	defer db.Close()
	err = db.QueryRow("SELECT value,(SELECT data FROM "+Settings+" WHERE id=?) FROM meta WHERE key='queue'", contract.SettingQueueMove).Scan(&id, &move)
	return id, move, err
}
