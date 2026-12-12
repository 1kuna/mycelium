package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/localfs"

	"modernc.org/sqlite"
)

const seedAppID = 0x4d594353 // MYCS in the SQLite file header

var errSeed = errors.New("store: standalone write unavailable on a seed or replica")

// OpenSeed opens an existing marked copy without running schema changes
// or independent migrations. Its sequence is the starting cursor for replay.
func OpenSeed(path string) (*DB, error) {
	return open(path, nil, migrationSeed)
}

// BackupSeed takes an online backup on the reader pool without holding the
// writer. Publish only a marked, self-contained file, never over an old root.
// The published file contains its own fresh pin, so recovery never depends
// on the caller recording the return value after ownership has passed.
func (j *Journal) BackupSeed(ctx context.Context, path string) (string, error) {
	return j.backupSeed(ctx, path, os.Link)
}

func (j *Journal) backupSeed(ctx context.Context, path string, link func(string, string) error) (pin string, err error) {
	d := j.db
	d.migration.RLock()
	defer d.migration.RUnlock()
	if d.owner != j {
		return "", errJournalOwner
	}
	id := rand.Text()
	if err := d.pinSeed(id); err != nil {
		return "", err
	}
	published := false
	defer func() {
		if !published {
			err = errors.Join(err, d.movePin(id, nil))
		}
	}()
	dir, err := os.MkdirTemp(filepath.Dir(path), ".queue-seed-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	staged := filepath.Join(dir, "seed.db")
	if err := d.copySeed(ctx, id, staged, nil); err != nil {
		return "", err
	}
	if err := os.Chmod(staged, 0600); err != nil {
		return "", err
	}
	if err := link(staged, path); err != nil {
		return "", err
	}
	published = true
	return id, localfs.SyncParent(path)
}

func (d *DB) copySeed(ctx context.Context, id, path string, afterStep func() error) error {
	conn, err := d.r.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	// BEGIN is deferred. Read a page on this exact connection to pin the
	// WAL snapshot across Step calls while the standalone writer continues.
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var base uint64
	if err := tx.QueryRowContext(ctx, "SELECT coalesce((SELECT value FROM meta WHERE key='seq'),0)").Scan(&base); err != nil {
		return err
	}
	err = conn.Raw(func(raw any) error {
		src := raw.(interface {
			NewBackup(string) (*sqlite.Backup, error)
		})
		backup, err := src.NewBackup(path)
		if err != nil {
			return err
		}
		for more := true; more && err == nil; {
			if err = ctx.Err(); err == nil {
				more, err = backup.Step(256)
			}
			if more && err == nil && afterStep != nil {
				err = afterStep()
			}
		}
		return errors.Join(err, backup.Finish())
	})
	if err != nil {
		return err
	}
	if err := tx.Rollback(); err != nil {
		return err
	}
	copy, err := sql.Open("sqlite", path)
	if err != nil {
		return err
	}
	defer copy.Close()
	var copied uint64
	if err := copy.QueryRowContext(ctx, "SELECT coalesce((SELECT value FROM meta WHERE key='seq'),0)").Scan(&copied); err != nil {
		return err
	}
	if copied != base {
		return fmt.Errorf("store: seed moved from %d to %d during copy", base, copied)
	}
	// Keep the role marker in the file we publish, outside the WAL.
	var mode string
	if err := copy.QueryRowContext(ctx, "PRAGMA journal_mode=DELETE").Scan(&mode); err != nil {
		return err
	}
	if mode != "delete" {
		return fmt.Errorf("store: seed still in %s journal mode", mode)
	}
	// The source holds the pinned suffix. A seed needs only its own facts
	// and client receipts, never a second copy of the source journal.
	if _, err := copy.ExecContext(ctx, "DELETE FROM migration_journal; DELETE FROM migration_pins"); err != nil {
		return err
	}
	// This table belongs only to the staged copy. Commit it in the main
	// file before the link makes the seed visible to the next coordinator.
	if _, err := copy.ExecContext(ctx, "CREATE TABLE seed_pin(singleton INTEGER PRIMARY KEY CHECK(singleton=1), pin TEXT NOT NULL CHECK(pin<>''))"); err != nil {
		return err
	}
	if _, err := copy.ExecContext(ctx, "INSERT INTO seed_pin VALUES(1,?)", id); err != nil {
		return err
	}
	if _, err := copy.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id=%d", seedAppID)); err != nil {
		return err
	}
	if err := copy.Close(); err != nil {
		return err
	}
	return d.movePin(id, &base)
}

// SeedPin recovers a published seed's replay identity after a lost reply.
// Its source may since have expired the pin, in which case replay must fail.
func SeedPin(path string) (string, error) {
	path, err := sqlitePath(path)
	if err != nil {
		return "", err
	}
	seed, err := sql.Open("sqlite", sqliteDSN(path, "mode=ro&_pragma=query_only(1)"))
	if err != nil {
		return "", err
	}
	var pin string
	err = seed.QueryRow(`SELECT pin FROM seed_pin WHERE singleton=1
		AND (SELECT application_id FROM pragma_application_id)=?`, seedAppID).Scan(&pin)
	return pin, errors.Join(err, seed.Close())
}
