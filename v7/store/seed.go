package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/localfs"

	"modernc.org/sqlite"
)

const seedAppID = 0x4d594353 // MYCS in the SQLite file header

var errSeed = errors.New("store: a migration seed accepts replay only")

// OpenSeed opens an existing marked copy without running schema changes
// or independent migrations. Its sequence is the starting cursor for replay.
func OpenSeed(path string) (*DB, error) {
	return open(path, nil, true)
}

// BackupSeed takes an online backup on the reader pool without holding the
// writer. Publish only a marked, self-contained file, never over an old root.
func (d *DB) BackupSeed(ctx context.Context, path string) error {
	if d.seed {
		return errSeed
	}
	dir, err := os.MkdirTemp(filepath.Dir(path), ".queue-seed-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	staged := filepath.Join(dir, "seed.db")
	if err := d.copySeed(ctx, staged); err != nil {
		return err
	}
	if err := os.Chmod(staged, 0600); err != nil {
		return err
	}
	if err := os.Link(staged, path); err != nil {
		return err
	}
	return localfs.SyncParent(path)
}

func (d *DB) copySeed(ctx context.Context, path string) error {
	conn, err := d.r.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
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
		}
		return errors.Join(err, backup.Finish())
	})
	if err != nil {
		return err
	}
	// Check the backup itself so even a race with StartJournal cannot
	// publish a snapshot from before the journal boundary.
	copy, err := sql.Open("sqlite", path)
	if err != nil {
		return err
	}
	defer copy.Close()
	var from uint64
	if err := copy.QueryRowContext(ctx, "SELECT value FROM meta WHERE key='journal_from'").Scan(&from); err != nil {
		return fmt.Errorf("store: seed requires a journal: %w", err)
	}
	// Keep the role marker in the file we publish, outside the WAL.
	var mode string
	if err := copy.QueryRowContext(ctx, "PRAGMA journal_mode=DELETE").Scan(&mode); err != nil {
		return err
	}
	if mode != "delete" {
		return fmt.Errorf("store: seed still in %s journal mode", mode)
	}
	if _, err := copy.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id=%d", seedAppID)); err != nil {
		return err
	}
	return copy.Close()
}
