package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/internal/quietsql"
	"mycelium/v7/localfs"

	"modernc.org/sqlite"
)

// ID names this queue. A backup carries it, so one queue never replaces the
// backup of another.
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

// Backup copies one committed state of the queue to a new file at path, then
// checks the copy's structure and every row. Decisions continue during the
// copy. The path should be on a local disk: the WAL cannot be reused until
// the copy ends.
func (d *DB) Backup(ctx context.Context, path string) (seq uint64, err error) {
	if err := d.usable(); err != nil {
		return 0, err
	}
	conn, err := d.r.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	// The first read fixes the state that every step below copies.
	var pages, pageSize uint64
	if err := tx.QueryRowContext(ctx, `SELECT coalesce((SELECT value FROM meta WHERE key='seq'),0), page_count, page_size
		FROM pragma_page_count, pragma_page_size`).Scan(&seq, &pages, &pageSize); err != nil {
		return 0, d.check(err)
	}
	// Filling the disk would stop the live queue.
	free, _, err := localfs.Usage(filepath.Dir(path))
	if err != nil {
		return 0, err
	}
	if size := pages * pageSize; free <= size {
		return 0, fmt.Errorf("store: a backup needs %d free bytes beside the queue, and %d are free", size, free)
	}
	err = conn.Raw(func(raw any) error {
		copier, err := quietsql.Raw(raw).(interface {
			NewBackup(string) (*sqlite.Backup, error)
		}).NewBackup(sqliteDSN(path, "mode=rwc"))
		if err != nil {
			return err
		}
		for more := true; more && err == nil; {
			if err = ctx.Err(); err == nil {
				more, err = copier.Step(256)
			}
		}
		return errors.Join(err, copier.Finish())
	})
	if err := errors.Join(err, tx.Rollback()); err != nil {
		return 0, d.check(err)
	}
	copied, err := verifyFile(ctx, path)
	if err == nil && copied != seq {
		err = fmt.Errorf("store: backup holds sequence %d, want %d", copied, seq)
	}
	return seq, err
}

// verifyFile checks a closed copy and leaves it as one file, without a WAL.
func verifyFile(ctx context.Context, path string) (seq uint64, err error) {
	c := quietsql.Open(sqliteDSN(path, "mode=rw"))
	defer func() { err = errors.Join(err, c.Close()) }()
	c.SetMaxOpenConns(1)
	var mode string
	if err := c.QueryRowContext(ctx, "PRAGMA journal_mode=DELETE").Scan(&mode); err != nil {
		return 0, err
	}
	if mode != "delete" {
		return 0, fmt.Errorf("store: copy is still in %s mode", mode)
	}
	tx, err := c.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if err := verifyRows(ctx, tx); err != nil {
		return 0, err
	}
	err = tx.QueryRowContext(ctx, "SELECT coalesce((SELECT value FROM meta WHERE key='seq'),0)").Scan(&seq)
	return seq, err
}

// Restore puts a verified copy in place as the queue database at path.
// fill writes the copy. An existing database, or a WAL that SQLite would
// replay into the restored one, refuses the restore.
func Restore(ctx context.Context, path string, fill func(*os.File) error) (seq uint64, err error) {
	lock, err := lockDatabase(path)
	if err != nil {
		return 0, err
	}
	defer lock.Close()
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); err == nil {
			return 0, fmt.Errorf("store: %s exists; restore needs a directory without a queue", path+suffix)
		} else if !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
	}
	stage := path + ".restore"
	if err := os.Remove(stage); err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	defer os.Remove(stage)
	f, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	if err := errors.Join(fill(f), f.Close()); err != nil {
		return 0, err
	}
	if seq, err = verifyFile(ctx, stage); err != nil {
		return 0, err
	}
	if f, err = os.OpenFile(stage, os.O_RDWR, 0); err != nil {
		return 0, err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return 0, err
	}
	return seq, localfs.RenameDurable(stage, path)
}
