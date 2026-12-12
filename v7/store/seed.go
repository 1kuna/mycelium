package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"mycelium/v7/localfs"

	"modernc.org/sqlite"
)

const seedAppID = 0x4d594353 // MYCS in the SQLite file header

var errSeed = errors.New("store: standalone write unavailable on a seed or replica")
var errPublicationExpired = errors.New("store: seed expired during publication")

// Register the resolved parent, even when the caller uses a movable alias.
// The final name belongs to the seed and must never be followed as a link.
func seedPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(abs)), nil
}

// OpenSeed opens an existing marked copy without running schema changes
// or independent migrations. Its sequence is the starting cursor for replay.
func OpenSeed(path string) (*DB, error) {
	d, err := open(path, nil, migrationSeed)
	if err != nil {
		return nil, err
	}
	if _, _, err := inspectSeed(context.Background(), d.r); err != nil {
		d.Close()
		return nil, err
	}
	return d, nil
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
	path, err = seedPath(path)
	if err != nil {
		return "", err
	}
	// A crash before link must not associate an existing file with this
	// new pin. Link itself still enforces no replacement at publication.
	if _, err := os.Lstat(path); err == nil {
		return "", os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	defer root.Close()
	id := rand.Text()
	dir := ".queue-seed-" + id
	if err := root.Mkdir(dir, 0700); err != nil {
		return "", err
	}
	// A failed restore may leave somebody else's file in the private
	// directory. Only remove the file we created and the empty directory.
	defer root.Remove(dir)
	staged := filepath.Join(dir, "seed.db")
	defer root.Remove(staged)
	if err := d.pinSeed(id, path, root); err != nil {
		return "", err
	}
	published := false
	defer func() {
		if !published {
			err = errors.Join(err, d.movePin(id, nil))
		}
	}()
	stagePath := filepath.Join(filepath.Dir(path), staged)
	if err := d.copySeed(ctx, id, stagePath, nil); err != nil {
		return "", err
	}
	if err := root.Chmod(staged, 0600); err != nil {
		return "", err
	}
	if err := link(stagePath, path); err != nil {
		return "", err
	}
	published = true
	err = d.confirmSeed(id, path)
	if errors.Is(err, errPublicationExpired) {
		err = errors.Join(err, discardExpiredLink(root, staged, filepath.Base(path)))
	}
	return id, err
}

// Only undo our own failed publication. A sync error leaves the link and
// live pin for recovery, and a completed seed is never replaced on retry.
func discardExpiredLink(root *os.Root, staged, name string) error {
	original, err := root.Lstat(staged)
	if err != nil {
		return err
	}
	// A root pins the parent but a leaf can still be exchanged between
	// stat and remove. Capture it in our private directory before checking.
	captured := staged + ".expired"
	if err := root.Rename(name, captured); err != nil {
		return err
	}
	current, err := root.Lstat(captured)
	if err != nil {
		return err
	}
	if !os.SameFile(original, current) {
		// Never overwrite a concurrent replacement. On conflict the captured
		// file stays in staging for recovery.
		if err := root.Link(captured, name); err != nil {
			return fmt.Errorf("store: restore changed seed destination: %w", err)
		}
	}
	if err := root.Remove(captured); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil // Windows has no directory fsync (see localfs.SyncParent).
	}
	parent, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), parent.Close())
}

// A link may survive a crash even if the owner never returned its pin.
// Acknowledge it only after the directory entry is durable and the source
// still holds the pin. Source writes may have expired it during publication.
func (d *DB) confirmSeed(id, path string) error {
	if err := localfs.SyncParent(path); err != nil {
		return err
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		result, err := tx.Exec("UPDATE migration_seeds SET published=1 WHERE id=? AND path=?", id, path)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err == nil && n != 1 {
			return errPublicationExpired
		}
		return err
	})
}

// The source records each final name before copying. No search roots or
// filename patterns are supplied at restart. Only a missing, unconfirmed
// link in a readable directory can be an orphan.
func (d *DB) recoverSeeds() error {
	pins, err := d.SeedPins()
	if err != nil {
		return err
	}
	var orphans []string
	for _, id := range pins {
		var path, directory string
		var published bool
		if err := d.r.QueryRow("SELECT path,directory,published FROM migration_seeds WHERE id=?", id).Scan(&path, &directory, &published); err != nil {
			return fmt.Errorf("store: missing seed inventory: %w", err)
		}
		// Resolve just this registered name in its open directory. A lost
		// parent is an inventory failure, never evidence of a missing link.
		dir, err := os.OpenRoot(filepath.Dir(path))
		if err != nil {
			return err
		}
		actualDir, err := seedDirectoryID(dir)
		if err != nil || actualDir != directory {
			dir.Close()
			return errors.Join(errors.New("store: seed directory redirected"), err)
		}
		info, err := dir.Lstat(filepath.Base(path))
		if closeErr := dir.Close(); closeErr != nil {
			return closeErr
		}
		if !published && errors.Is(err, os.ErrNotExist) {
			orphans = append(orphans, id)
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("store: expected a regular seed file")
		}
		actual, err := SeedPin(path)
		if err != nil {
			return fmt.Errorf("store: read published seed pin: %w", err)
		}
		if actual != id {
			return errors.New("store: published seed pin differs from source inventory")
		}
		if !published {
			if err := d.confirmSeed(id, path); err != nil {
				return err
			}
		}
	}
	// A partial inventory must never authorize pruning any replay history.
	for _, id := range orphans {
		if err := d.movePin(id, nil); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	return nil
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
	source, err := queueDigest(ctx, tx)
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
	if _, err := copy.ExecContext(ctx, clearJournal); err != nil {
		return err
	}
	// This table belongs only to the staged copy. Commit it in the main
	// file before the link makes the seed visible to the next coordinator.
	if _, err := copy.ExecContext(ctx, `CREATE TABLE seed_pin(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
		pin TEXT NOT NULL CHECK(pin<>''), checksum BLOB NOT NULL)`); err != nil {
		return err
	}
	sum := source.rolling.withPin(id)
	if _, err := copy.ExecContext(ctx, "INSERT INTO seed_pin VALUES(1,?,?)", id, sum[:]); err != nil {
		return err
	}
	if _, err := copy.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id=%d", seedAppID)); err != nil {
		return err
	}
	pin, staged, err := inspectSeed(ctx, copy)
	if err != nil {
		return err
	}
	if pin != id || staged.ordered != source.ordered {
		return errors.New("store: backup differs from source snapshot")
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
	pin, _, err := inspectSeed(context.Background(), seed)
	return pin, errors.Join(err, seed.Close())
}

func inspectSeed(ctx context.Context, db *sql.DB) (string, seedDigest, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", seedDigest{}, err
	}
	defer tx.Rollback()
	return verifySeed(ctx, tx)
}
