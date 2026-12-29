package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/internal/quietsql"
	"mycelium/v7/localfs"

	"modernc.org/sqlite"
)

// Backup copies one committed state of the queue to a new file at path, then
// checks the copy's structure and every row, which checks the database too.
// Decisions continue during the copy. The path should be on a local disk: the
// WAL cannot be reused until the copy ends. Close ends a backup and waits for
// it. The copy is not synced. It is sealed as the database is (see OpenPlain).
func (d *DB) Backup(ctx context.Context, path string) (uint64, error) {
	return d.backup(ctx, path, false, Yield)
}

// RefreshBackup overwrites the private, verified stage from an earlier pass
// and removes it if the refresh fails. Published copies never use this path.
func (d *DB) RefreshBackup(ctx context.Context, path string) (uint64, error) {
	if d.seal != nil {
		// Sealed copies use their own SQLite VFS. Keep the ordinary
		// copy path for them.
		if err := RemoveCopy(path); err != nil {
			return 0, err
		}
		return d.Backup(ctx, path)
	}
	return d.backup(ctx, path, true, Yield)
}

func (d *DB) backup(ctx context.Context, path string, refresh bool, pace func(context.Context, time.Time, int64) error) (seq uint64, err error) {
	d.copying.RLock()
	defer d.copying.RUnlock()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	defer context.AfterFunc(d.ctx, stop)()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	defer localfs.BackgroundIO()()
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
	size := pages * pageSize
	query := "mode=rw&_pragma=journal_mode(OFF)&_pragma=synchronous(OFF)"
	var destination string
	if refresh {
		info, err := os.Lstat(path)
		if err != nil {
			return 0, err
		}
		if !info.Mode().IsRegular() {
			return 0, errors.New("store: backup stage must be a regular file")
		}
		if err := RoomFor(size-min(size, uint64(info.Size())), path); err != nil {
			return 0, err
		}
		vfs, err := backupVFSName()
		if err != nil {
			return 0, err
		}
		destination = sqliteDSN(nil, path, query+"&vfs="+vfs)
	} else {
		if err := RoomFor(size, path); err != nil {
			return 0, err
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return 0, err
		}
		if err := f.Close(); err != nil {
			return 0, errors.Join(err, RemoveCopy(path))
		}
		destination = sqliteDSN(d.seal, path, query)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, RemoveCopy(path))
		}
	}()
	err = conn.Raw(func(raw any) error {
		copier, err := quietsql.Raw(raw).(interface {
			NewBackup(string) (*sqlite.Backup, error)
		}).NewBackup(destination)
		if err != nil {
			return err
		}
		for more := true; more && err == nil; {
			const step = 256
			start := diskClock.Now()
			if more, err = copier.Step(step); err == nil {
				err = pace(ctx, start, step*int64(pageSize))
			}
		}
		return errors.Join(err, copier.Finish())
	})
	if err := errors.Join(err, tx.Rollback()); err != nil {
		err = Corrupt(err)
		if errors.Is(err, ErrCorrupt) {
			// A backup step uses two databases. A damaged stage must
			// never stop a live queue that passes its own check.
			err = errors.Join(err, d.Verify(ctx))
		}
		return 0, err
	}
	// Another program's change ends the run (see hold), and may be in the copy.
	d.wmu.Lock()
	err = d.usable()
	d.wmu.Unlock()
	if err != nil {
		return 0, err
	}
	copied, err := verifyFile(ctx, path)
	if err == nil && copied != seq {
		err = fmt.Errorf("store: backup holds sequence %d, want %d", copied, seq)
	}
	if err == nil {
		d.markChecked()
	} else if errors.Is(err, ErrCorrupt) {
		// Is it the database, or only the copy?
		err = errors.Join(err, d.Verify(ctx))
	}
	return seq, err
}

// verifyFile checks a closed copy and leaves it as one file, without a WAL.
func verifyFile(ctx context.Context, path string) (seq uint64, err error) {
	seal, err := sealOf(path)
	if err != nil {
		return 0, err
	}
	c, err := checker(seal, path, "mode=rw&_pragma=synchronous(OFF)") // the caller syncs a copy it keeps
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, c.Close()) }()
	var mode string
	if err := c.QueryRowContext(ctx, "PRAGMA journal_mode=MEMORY").Scan(&mode); err != nil {
		return 0, err
	}
	if mode != "memory" {
		return 0, fmt.Errorf("store: copy is still in %s mode", mode)
	}
	// Nothing writes to a copy, so one statement can check all of it.
	if err := errors.Join(structure(ctx, c, "integrity_check(1)"), verifyTables(ctx, c, false)); err != nil {
		return 0, err
	}
	err = c.QueryRowContext(ctx, "SELECT coalesce((SELECT value FROM meta WHERE key='seq'),0)").Scan(&seq)
	return seq, err
}

// Restore puts a verified copy in place as the queue database at path.
// fill writes the copy, which must hold sequence want. An existing database,
// or a WAL that SQLite would replay into the restored one, refuses the
// restore. Nothing is at path unless Restore succeeds or fails in its last
// step, the rename.
func Restore(ctx context.Context, path string, want uint64, fill func(*os.File) error) (err error) {
	lock, err := lockDatabase(path)
	if err != nil {
		return err
	}
	defer lock.Close()
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); err == nil {
			return fmt.Errorf("store: %s exists; restore needs a directory without a queue", path+suffix)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	stage := path + ".restore"
	if err := RemoveCopy(stage); err != nil { // left by a killed restore
		return err
	}
	defer RemoveCopy(stage)
	f, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(fill(f), f.Close()); err != nil {
		return err
	}
	seq, err := verifyFile(ctx, stage)
	if err != nil {
		return err
	}
	if seq != want {
		return fmt.Errorf("store: the copy holds sequence %d, want %d", seq, want)
	}
	if err := renewGeneration(ctx, stage); err != nil {
		return err
	}
	if f, err = os.OpenFile(stage, os.O_RDWR, 0); err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	return localfs.RenameDurable(stage, path)
}

func renewGeneration(ctx context.Context, path string) error {
	c := quietsql.Open(sqliteDSN(nil, path, "mode=rw"))
	_, err := c.ExecContext(ctx, "INSERT INTO meta(key,value) VALUES('generation',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", randomID())
	return errors.Join(err, c.Close())
}

// RemoveCopy deletes an unpublished copy with the files SQLite keeps beside
// it. A journal left behind would be replayed into the next copy.
func RemoveCopy(path string) (failed error) {
	for _, suffix := range []string{"", "-journal", "-wal", "-shm"} {
		if err := os.Remove(path + suffix); !errors.Is(err, os.ErrNotExist) {
			failed = errors.Join(failed, err)
		}
	}
	return failed
}

// RoomFor refuses a copy of the queue that would fill the disk it goes to,
// which can be the live queue's.
func RoomFor(size uint64, path string) error {
	free, _, err := localfs.Usage(filepath.Dir(path))
	if err == nil && free <= size {
		err = fmt.Errorf("a copy of the queue needs %d free bytes at %s, and %d are free", size, filepath.Dir(path), free)
	}
	return err
}
