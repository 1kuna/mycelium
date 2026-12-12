package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

var errSeedCleanup = errors.New("store: incomplete seed expiry cleanup")

func syncSeedDir(root *os.Root, name string) error {
	if runtime.GOOS == "windows" {
		return nil // Windows has no directory fsync (see localfs.SyncParent).
	}
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func cleanupDirectories(root *os.Root, id string) (string, string, error) {
	parent, err := seedDirectoryID(root)
	if err != nil {
		return "", "", err
	}
	stage, err := root.OpenRoot(".queue-seed-" + id)
	if err != nil {
		return "", "", err
	}
	identity, err := seedDirectoryID(stage)
	return parent, identity, errors.Join(err, stage.Close())
}

func (d *DB) beginCleanup(root *os.Root, id, path string) error {
	parent, stage, err := cleanupDirectories(root, id)
	if err != nil {
		return err
	}
	// Make the private witness and its directory durable before capture.
	if err := syncSeedDir(root, ".queue-seed-"+id); err != nil {
		return err
	}
	if err := syncSeedDir(root, "."); err != nil {
		return err
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		_, err := tx.Exec("INSERT INTO migration_cleanup VALUES(?,?,?,?)", id, path, parent, stage)
		return err
	})
}

func (d *DB) recoverCleanup() error {
	for {
		var id, path, parent, stage string
		err := d.r.QueryRow("SELECT id,path,directory,stage FROM migration_cleanup LIMIT 1").Scan(&id, &path, &parent, &stage)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		root, err := os.OpenRoot(filepath.Dir(path))
		if err != nil {
			return errors.Join(errSeedCleanup, err)
		}
		actual, private, err := cleanupDirectories(root, id)
		if err != nil || actual != parent || private != stage {
			return errors.Join(errSeedCleanup, err, root.Close())
		}
		err = d.finishCleanup(root, id, path, (*os.Root).Rename)
		if err == nil {
			dir := ".queue-seed-" + id
			root.Remove(filepath.Join(dir, "seed.db"))
			root.Remove(dir)
		}
		if err := errors.Join(err, root.Close()); err != nil {
			return errors.Join(errSeedCleanup, err)
		}
	}
}

func (d *DB) finishCleanup(root *os.Root, id, path string, capture func(*os.Root, string, string) error) error {
	staged := filepath.Join(".queue-seed-"+id, "seed.db")
	if err := discardExpiredLink(root, staged, filepath.Base(path), capture); err != nil {
		return err
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		_, err := tx.Exec("DELETE FROM migration_cleanup WHERE id=?", id)
		return err
	})
}

// A restart can find the original name, a captured link, or both names
// after a successful restore. Only discard a file we can still account for.
func discardExpiredLink(root *os.Root, staged, name string, capture func(*os.Root, string, string) error) error {
	original, err := root.Lstat(staged)
	if err != nil {
		return err
	}
	captured := staged + ".expired"
	current, err := root.Lstat(captured)
	if errors.Is(err, os.ErrNotExist) {
		dest, err := root.Lstat(name)
		if errors.Is(err, os.ErrNotExist) || (err == nil && !os.SameFile(original, dest)) {
			// A previous run may have finished the unlink before crashing.
			return errors.Join(syncSeedDir(root, "."), syncSeedDir(root, filepath.Dir(staged)))
		}
		if err != nil {
			return err
		}
		if err := capture(root, name, captured); err != nil {
			return err
		}
		current, err = root.Lstat(captured)
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if !os.SameFile(original, current) {
		if err := root.Link(captured, name); err != nil {
			dest, statErr := root.Lstat(name)
			if !errors.Is(err, os.ErrExist) || statErr != nil || !os.SameFile(current, dest) {
				return fmt.Errorf("store: restore changed seed destination: %w", errors.Join(err, statErr))
			}
		}
	}
	// Persist the public name (or its removal) before releasing the
	// private link. Forget the intent only once both directories agree.
	if err := syncSeedDir(root, "."); err != nil {
		return err
	}
	if err := root.Remove(captured); err != nil {
		return err
	}
	return syncSeedDir(root, filepath.Dir(staged))
}
