package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/quietsql"

	"modernc.org/sqlite"
)

const seedAppID = 0x4d594353 // MYCS in the SQLite file header

var errSeed = errors.New("store: standalone write unavailable on a seed or replica")
var errPublicationExpired = errors.New("store: seed pin expired")

// Register the resolved parent, even when the caller uses a movable alias.
// The final name belongs to the seed and must never be followed as a link.
func openSeedRoots(paths memberfs.Paths) (string, *memberfs.Roots, error) {
	if paths.Queue == "" {
		return "", nil, errors.New("store: missing queue path")
	}
	abs, err := filepath.Abs(paths.Queue)
	if err != nil {
		return "", nil, memberfs.StorageHold("queue", filepath.Dir(paths.Queue), err)
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return "", nil, memberfs.StorageHold("queue", filepath.Dir(abs), err)
	}
	paths.Queue = filepath.Join(parent, filepath.Base(abs))
	roots, err := paths.Open()
	return paths.Queue, roots, err
}

func seedDirectoryID(dir *os.Root) (string, error) {
	id, err := memberfs.DirectoryID(dir)
	if err != nil {
		return "", memberfs.StorageHold("queue", dir.Name(), err)
	}
	return id, nil
}

// OpenSeed opens an existing marked copy without running schema changes
// or independent migrations. Its sequence is the starting cursor for replay.
func OpenSeed(path string) (*DB, error) {
	return OpenSeedContext(context.Background(), path)
}

func OpenSeedContext(ctx context.Context, path string) (*DB, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	d, err := openSeedAt(root, filepath.Base(path))
	if err != nil {
		return nil, err
	}
	if _, _, err := inspectSeed(ctx, d.r); err != nil {
		d.Close()
		return nil, err
	}
	return d, nil
}

// BackupSeed takes an online backup on the reader pool without holding the
// writer. Publish only a marked, self-contained file, never over an old root.
// The published file contains its own fresh pin, so recovery never depends
// on the caller recording the return value after ownership has passed.
func (j *Journal) BackupSeed(ctx context.Context, paths memberfs.Paths) (string, error) {
	return j.publishSeed(ctx, paths, linkSeed, captureSeed)
}

func (j *Journal) publishSeed(ctx context.Context, paths memberfs.Paths, link func(seedStage, string) error,
	capture func(seedStage) error) (pin string, err error) {
	d := j.db
	d.migration.RLock()
	defer d.migration.RUnlock()
	if d.owner != j {
		return "", errJournalOwner
	}
	path, roots, err := openSeedRoots(paths)
	if err != nil {
		return "", err
	}
	defer roots.Close()
	root := roots.Queue
	// A crash before link must not associate an existing file with this
	// new pin. Link itself still enforces no replacement at publication.
	if _, err := root.Lstat(filepath.Base(path)); err == nil {
		return "", os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	release, err := j.reserveCopy(root)
	if err != nil {
		return "", err
	}
	defer release()
	if err := d.reclaimJournal(); err != nil {
		return "", err
	}
	id := rand.Text()
	dir := ".queue-seed-" + id
	if err := root.Mkdir(dir, 0700); err != nil {
		return "", err
	}
	private, err := root.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer private.Close()
	stage := seedStage{root, private, id, path}
	// Only private staging creates a database. A failed exclusive create
	// owns no file, so register cleanup only after verifying creation.
	empty, err := private.OpenFile("seed.db", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return "", memberfs.StorageHold("queue", private.Name(), err)
	}
	created, err := empty.Stat()
	if err != nil {
		return "", errors.Join(err, empty.Close())
	}
	checkStaged := func() error {
		current, err := private.Lstat("seed.db")
		if err != nil || !os.SameFile(created, current) {
			return errors.Join(errSeedCleanup, err)
		}
		return nil
	}
	pending := false
	defer func() {
		empty.Close()
		if !pending {
			if ownershipErr := checkStaged(); ownershipErr != nil {
				err = errors.Join(err, ownershipErr)
				return
			}
			if cleanupErr := stage.remove(); cleanupErr != nil {
				err = errors.Join(err, cleanupErr)
			}
		}
	}()
	if err := d.pinSeed(id, path, root); err != nil {
		return "", err
	}
	published := false
	defer func() {
		if !published && !errors.Is(err, errPublicationExpired) {
			err = errors.Join(err, d.movePin(id, nil))
		}
	}()
	if err := d.copySeed(ctx, stage, created, nil); err != nil {
		return "", err
	}
	if err := checkStaged(); err != nil {
		return "", err
	}
	// Close our raw descriptor before any public SQLite opener can acquire
	// process-scoped locks on this inode.
	if err := empty.Close(); err != nil {
		return "", err
	}
	if err := d.beginCleanup(stage); err != nil {
		return "", errors.Join(errSeedCleanup, err)
	}
	pending = true
	if err := link(stage, "seed.db"); err != nil {
		cleanupErr := d.forgetCleanup(id)
		pending = cleanupErr != nil
		return "", errors.Join(err, cleanupErr)
	}
	published = true
	err = d.confirmSeed(root, id, path)
	if errors.Is(err, errPublicationExpired) {
		if cleanupErr := stage.discardExpiredLink(capture); cleanupErr != nil {
			return id, errors.Join(err, errSeedCleanup, cleanupErr)
		}
	} else if err != nil {
		return id, err
	}
	if cleanupErr := d.forgetCleanup(id); cleanupErr != nil {
		return id, errors.Join(err, errSeedCleanup, cleanupErr)
	}
	pending = false
	return id, err
}

// A link may survive a crash even if the owner never returned its pin.
// Acknowledge it only after the directory entry is durable and the source
// still holds the pin. Source writes may have expired it during publication.
func (d *DB) confirmSeed(root *os.Root, id, path string) error {
	if err := syncSeedDir(root); err != nil {
		return err
	}
	if err := checkSeedDirectory(root, path); err != nil {
		return err
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		result, err := tx.Exec("UPDATE migration_seeds SET published=1 WHERE id=? AND path=?", id, path)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err == nil && n != 1 {
			return publicationExpired()
		}
		return err
	})
}

func publicationExpired() error {
	reason := contract.Reason{
		Code: contract.ReasonCustodyUnconfirmed, Owner: contract.OwnerOperator,
		Detail: "The source journal has no confirmed live pin for this seed",
		Clears: "A new seed covers the retained journal.",
		Next:   "Finish recovery of pending staging, then take a fresh backup.",
	}
	return &memberfs.BootstrapHold{Hold: reason.Hold(), Cause: errPublicationExpired}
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
		orphan, err := d.checkPublication(dir, id, path, directory, published)
		if err := errors.Join(err, dir.Close()); err != nil {
			return err
		}
		if orphan {
			orphans = append(orphans, id)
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

func (d *DB) checkPublication(dir *os.Root, id, path, directory string, published bool) (bool, error) {
	actualDir, err := seedDirectoryID(dir)
	if err != nil || actualDir != directory {
		return false, errors.Join(errors.New("store: seed directory redirected"), err)
	}
	info, err := dir.Lstat(filepath.Base(path))
	if !published && errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, errors.New("store: expected a regular seed file")
	}
	actual, err := seedPinAt(dir, filepath.Base(path))
	if err != nil {
		return false, fmt.Errorf("store: read published seed pin: %w", err)
	}
	if actual != id {
		return false, errors.New("store: published seed pin differs from source inventory")
	}
	if !published {
		return false, d.confirmSeed(dir, id, path)
	}
	return false, nil
}

func (d *DB) copySeed(ctx context.Context, stage seedStage, created os.FileInfo, afterStep func() error) error {
	file, err := seedFileAt(stage.private, "seed.db")
	if err != nil {
		return err
	}
	defer file.Close()
	if !os.SameFile(created, file.identity) {
		return errSeedDirectory
	}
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
		src := quietsql.Raw(raw).(interface {
			NewBackup(string) (*sqlite.Backup, error)
		})
		backup, err := src.NewBackup(sqliteDSN(file.path, file.options+"mode=rw"))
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
	copy, err := sql.Open("sqlite", sqliteDSN(file.path, file.options+"mode=rw"))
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
	if _, err := copy.ExecContext(ctx, clearJournal+"; DROP TABLE migration_members; DROP TABLE migration_seals"); err != nil {
		return err
	}
	// This table belongs only to the staged copy. Commit it in the main
	// file before the link makes the seed visible to the next coordinator.
	custody, err := memberfs.StagedCustody(stage.parent, stage.private, "seed", "seed.db", filepath.Base(stage.path), created)
	if err != nil {
		return err
	}
	if _, err := copy.ExecContext(ctx, `CREATE TABLE seed_pin(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
		pin TEXT NOT NULL CHECK(pin<>''), checksum BLOB NOT NULL, custody TEXT NOT NULL)`); err != nil {
		return err
	}
	sum := source.rolling.withPin(stage.id)
	if _, err := copy.ExecContext(ctx, "INSERT INTO seed_pin VALUES(1,?,?,?)", stage.id, sum[:], custody); err != nil {
		return err
	}
	if _, err := copy.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id=%d", seedAppID)); err != nil {
		return err
	}
	pin, staged, err := inspectSeed(ctx, copy)
	if err != nil {
		return err
	}
	if pin != stage.id || staged.ordered != source.ordered {
		return errors.New("store: backup differs from source snapshot")
	}
	if err := copy.Close(); err != nil {
		return err
	}
	return d.movePin(stage.id, &base)
}

// SeedPin recovers a published seed's replay identity after a lost reply.
// Its source may since have expired the pin, in which case replay must fail.
func SeedPin(path string) (string, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	defer root.Close()
	return seedPinAt(root, filepath.Base(path))
}

func seedPinAt(root *os.Root, name string) (string, error) {
	file, err := seedFileAt(root, name)
	if err != nil {
		return "", err
	}
	defer file.Close()
	seed, err := sql.Open("sqlite", sqliteDSN(file.path, file.options+"mode=ro&_pragma=query_only(1)"))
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
