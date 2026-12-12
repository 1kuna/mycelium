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

func syncSeedDir(root *os.Root) error {
	if runtime.GOOS == "windows" {
		return nil // Windows has no directory fsync (see localfs.SyncParent).
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

type seedStage struct {
	parent, private *os.Root
	id, path        string
}

func (s seedStage) identities() (string, string, error) {
	parent, err := seedDirectoryID(s.parent)
	if err != nil {
		return "", "", err
	}
	stage, err := seedDirectoryID(s.private)
	return parent, stage, err
}

func (s seedStage) remove() error {
	if err := s.private.Remove("seed.db"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return errors.Join(errSeedCleanup, err)
	}
	// Only the empty directory may be removed by its parent. All file
	// operations use the opened directory even if its old name moves.
	dir := ".queue-seed-" + s.id
	original, err := s.private.Stat(".")
	current, statErr := s.parent.Lstat(dir)
	if err != nil || statErr != nil || !os.SameFile(original, current) {
		return fmt.Errorf("store: staging directory %q moved: %w", dir, errors.Join(errSeedCleanup, err, statErr))
	}
	if err := s.parent.Remove(dir); err != nil {
		return errors.Join(errSeedCleanup, err)
	}
	if err := syncSeedDir(s.parent); err != nil {
		return errors.Join(errSeedCleanup, err)
	}
	return nil
}

func (d *DB) beginCleanup(s seedStage) error {
	parent, stage, err := s.identities()
	if err != nil {
		return err
	}
	// Register before link. Even a failure to sync or record the intent
	// therefore leaves the destination available for retry.
	if err := syncSeedDir(s.private); err != nil {
		return err
	}
	if err := syncSeedDir(s.parent); err != nil {
		return err
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		_, err := tx.Exec("INSERT INTO migration_cleanup VALUES(?,?,?,?)", s.id, s.path, parent, stage)
		return err
	})
}

func (d *DB) recoverCleanup() error {
	for {
		var id, path, parent, stage string
		var live bool
		err := d.r.QueryRow(`SELECT id,path,directory,stage,
			EXISTS(SELECT 1 FROM migration_pins p WHERE p.id=c.id)
			FROM migration_cleanup c LIMIT 1`).Scan(&id, &path, &parent, &stage, &live)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := d.resumeCleanup(id, path, parent, stage, live); err != nil {
			return errors.Join(errSeedCleanup, err)
		}
	}
}

func (d *DB) resumeCleanup(id, path, parent, stage string, live bool) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	private, err := root.OpenRoot(".queue-seed-" + id)
	if err != nil {
		return err
	}
	defer private.Close()
	s := seedStage{root, private, id, path}
	actual, identity, err := s.identities()
	if err != nil || actual != parent || identity != stage {
		return errors.Join(errSeedCleanup, err)
	}
	// Recovery has already checked every live pin and confirmed surviving
	// publications. Only an expired or unpublished copy needs rollback.
	if !live {
		if err := s.discardExpiredLink(captureSeed); err != nil {
			return err
		}
	}
	if err := d.forgetCleanup(id); err != nil {
		return err
	}
	return s.remove()
}

func (d *DB) forgetCleanup(id string) error {
	return d.updateJournal(func(tx *sql.Tx) error {
		_, err := tx.Exec("DELETE FROM migration_cleanup WHERE id=?", id)
		return err
	})
}

// A restart can find the original name, a captured link, or both names
// after a successful restore. Only discard a file we can still account for.
func (s seedStage) discardExpiredLink(capture func(seedStage) error) error {
	original, err := s.private.Lstat("seed.db")
	if err != nil {
		return err
	}
	name := filepath.Base(s.path)
	const captured = "seed.db.expired"
	current, err := s.private.Lstat(captured)
	if errors.Is(err, os.ErrNotExist) {
		dest, err := s.parent.Lstat(name)
		if errors.Is(err, os.ErrNotExist) || (err == nil && !os.SameFile(original, dest)) {
			return errors.Join(syncSeedDir(s.parent), syncSeedDir(s.private))
		}
		if err != nil {
			return err
		}
		if err := capture(s); err != nil {
			return err
		}
		current, err = s.private.Lstat(captured)
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if !os.SameFile(original, current) {
		if err := linkSeed(s, captured); err != nil {
			dest, statErr := s.parent.Lstat(name)
			if !errors.Is(err, os.ErrExist) || statErr != nil || !os.SameFile(current, dest) {
				return fmt.Errorf("store: restore changed seed destination: %w", errors.Join(err, statErr))
			}
		}
	}
	if err := syncSeedDir(s.parent); err != nil {
		return err
	}
	if err := s.private.Remove(captured); err != nil {
		return err
	}
	return syncSeedDir(s.private)
}
