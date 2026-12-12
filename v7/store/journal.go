package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"mycelium/v7/localfs"
)

// A seed may trail by this many committed source transactions. Bound the
// journal even across source restarts, clock changes and idle seed clients.
const maxSeedLag = 4096

// Journal bookkeeping is local to the migration source. The empty ID is
// the retained lower boundary. Named rows protect independent seed cursors.
func (d *DB) updateJournal(fn func(*sql.Tx) error) error {
	if d.role != standalone {
		return errSeed
	}
	d.wmu.Lock()
	defer d.wmu.Unlock()
	tx, err := d.w.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := d.checkBase(tx); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	if _, err := d.journaling(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Journal is the exclusive coordinator for one migration source. Only this
// handle may start backups or move pins. Queue writes never take migration.
type Journal struct {
	db   *DB
	lock *os.File
	disk journalDisk
}

var errJournalOwner = errors.New("store: migration journal ownership conflict")

// StartJournal drains the previous owner, then reconciles every destination
// recorded by the source before admitting another backup.
func (d *DB) StartJournal() (*Journal, error) {
	return d.startJournal(0)
}

// StartJournalWithLimit selects the encoded byte limit for a new journal.
// A running migration keeps its original limit across restarts and handoffs.
func (d *DB) StartJournalWithLimit(bytes int64) (*Journal, error) {
	// Allow up to 2 GiB per retained commit.
	if bytes <= 0 || bytes > maxSeedLag*(2<<30) {
		return nil, ErrJournalBudget
	}
	return d.startJournal(bytes)
}

func (d *DB) startJournal(requested int64) (*Journal, error) {
	if d.role != standalone {
		return nil, errSeed
	}
	if !d.migration.TryLock() {
		return nil, errJournalOwner
	}
	defer d.migration.Unlock()
	if d.owner != nil {
		return nil, errJournalOwner
	}
	var path string
	if err := d.w.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
		return nil, err
	}
	if path == "" {
		return nil, errors.New("store: migration needs a file-backed source")
	}
	lock, err := os.OpenFile(path+".migration.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	defer func() {
		if d.owner == nil {
			lock.Close()
		}
	}()
	if err := localfs.TryLock(lock); err != nil {
		if localfs.LockBusy(err) {
			return nil, errJournalOwner
		}
		return nil, err
	}
	j := &Journal{db: d, lock: lock, disk: journalDisk{
		staged: make(map[string]uint64), usage: localfs.VolumeUsage,
	}}
	var installed, active bool
	if err := d.r.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='migration_budget'),
		EXISTS(SELECT 1 FROM migration_pins WHERE id='')`).Scan(&installed, &active); err != nil {
		return nil, err
	}
	limit := requested
	if installed {
		if err := d.r.QueryRow("SELECT max_bytes FROM migration_budget WHERE id=1").Scan(&limit); err != nil {
			return nil, err
		}
		if requested != 0 && requested != limit {
			return nil, fmt.Errorf("%w: active limit is %d bytes", ErrJournalBudget, limit)
		}
	} else if limit == 0 {
		limit = DefaultJournalBytes
	}
	j.disk.limit = uint64(limit)
	// A low disk must still allow takeover to recover or stop a migration.
	if !active {
		if err := j.checkSourceSpace(); err != nil {
			return nil, err
		}
	}
	// An expired pin no longer owns a destination. Cleanup has its own
	// durable inventory until any captured replacement is back in place.
	if err := d.updateJournal(func(tx *sql.Tx) error {
		_, err := tx.Exec(`CREATE TABLE IF NOT EXISTS migration_cleanup(
			id TEXT PRIMARY KEY, path TEXT NOT NULL UNIQUE, directory TEXT NOT NULL, stage TEXT NOT NULL)`)
		if err != nil || !active {
			return err
		}
		return installBudget(tx, d.seq, limit)
	}); err != nil {
		return nil, err
	}
	if err := d.recoverSeeds(); err != nil {
		return nil, err
	}
	if err := d.recoverCleanup(); err != nil {
		return nil, err
	}
	if err := d.updateJournal(func(tx *sql.Tx) error {
		// Only migration sources have this inventory. Expiry and explicit
		// release retire the destination in the same transaction as its pin.
		_, err := tx.Exec(`CREATE TABLE IF NOT EXISTS migration_seeds(
			id TEXT PRIMARY KEY, path TEXT NOT NULL UNIQUE, directory TEXT NOT NULL, published INTEGER NOT NULL);
			CREATE TABLE IF NOT EXISTS migration_seals(
				cluster TEXT PRIMARY KEY, sealed_seq INTEGER NOT NULL, manifest BLOB NOT NULL);
			CREATE TABLE IF NOT EXISTS migration_members(
				cluster TEXT NOT NULL, member TEXT NOT NULL, generation TEXT NOT NULL UNIQUE, PRIMARY KEY(cluster,member));
			CREATE TRIGGER IF NOT EXISTS forget_seed AFTER DELETE ON migration_pins BEGIN
				DELETE FROM migration_seeds WHERE id=old.id;
			END;
			INSERT INTO migration_pins VALUES('',?) ON CONFLICT DO NOTHING`, d.seq)
		if err != nil || active {
			return err
		}
		return installBudget(tx, d.seq, limit)
	}); err != nil {
		return nil, err
	}
	if err := d.reclaimJournal(); err != nil {
		return nil, err
	}
	d.owner = j
	return d.owner, nil
}

// Close drains backups and hands off the source with its journal intact.
func (j *Journal) Close() error {
	j.db.migration.Lock()
	defer j.db.migration.Unlock()
	if j.db.owner != j {
		return errJournalOwner
	}
	return j.unlock()
}

func (j *Journal) unlock() error {
	j.db.owner = nil
	return j.lock.Close()
}

// StopJournal ends an abandoned or sealed migration after its last seed
// has been released or expired.
func (j *Journal) StopJournal() error {
	d := j.db
	d.migration.Lock()
	defer d.migration.Unlock()
	if d.owner != j {
		return errJournalOwner
	}
	if err := d.updateJournal(func(tx *sql.Tx) error {
		var active int
		if err := tx.QueryRow(`SELECT (SELECT count(*) FROM migration_pins WHERE id<>'')
			+ (SELECT count(*) FROM migration_cleanup)`).Scan(&active); err != nil {
			return err
		}
		if active != 0 {
			return errors.New("store: migration still has active seeds or pending cleanup")
		}
		return d.trimJournal(tx)
	}); err != nil {
		return err
	}
	// No new pins can be admitted under migration.Lock. Writers with no
	// pins only advance the floor, so final teardown has no BLOBs to free.
	if err := d.reclaimJournal(); err != nil {
		return err
	}
	if err := d.updateJournal(func(tx *sql.Tx) error {
		_, err := tx.Exec(clearJournal)
		return err
	}); err != nil {
		return err
	}
	return j.unlock()
}

const clearJournal = `DROP TABLE migration_budget; DROP TABLE migration_parts;
	DELETE FROM migration_journal; DELETE FROM migration_pins;
	DROP TRIGGER forget_seed; DROP TABLE migration_seeds; DROP TABLE migration_cleanup`

func (d *DB) pinSeed(id, path string, dir *os.Root) error {
	if id == "" {
		return errors.New("store: missing seed identity")
	}
	directory, err := seedDirectoryID(dir)
	if err != nil {
		return err
	}
	return d.updateJournal(func(tx *sql.Tx) error {
		active, err := d.journaling(tx)
		if err != nil {
			return err
		}
		if !active {
			return errors.New("store: seed requires a journal")
		}
		result, err := tx.Exec(`INSERT INTO migration_seeds SELECT ?,?,?,0
			WHERE NOT EXISTS(SELECT 1 FROM migration_cleanup WHERE path=?) ON CONFLICT(path) DO NOTHING`, id, path, directory, path)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return os.ErrExist
		}
		_, err = tx.Exec("INSERT INTO migration_pins VALUES(?,?)", id, d.seq)
		return err
	})
}

// SeedPins lists durable source pins, including any backups still in flight.
func (d *DB) SeedPins() ([]string, error) {
	if d.role != standalone {
		return nil, errSeed
	}
	rows, err := d.r.Query("SELECT id FROM migration_pins WHERE id<>'' ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pins []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		pins = append(pins, id)
	}
	return pins, rows.Err()
}

// AdvanceSeed records a verified durable apply point. Each independently
// replaying copy needs its own backup pin. An expired copy must reseed.
func (j *Journal) AdvanceSeed(id string, applied uint64) error {
	j.db.migration.RLock()
	defer j.db.migration.RUnlock()
	if j.db.owner != j {
		return errJournalOwner
	}
	return j.db.movePin(id, &applied)
}

// ReleaseSeed retires a seed that will never again need this journal.
func (j *Journal) ReleaseSeed(id string) error {
	j.db.migration.Lock()
	defer j.db.migration.Unlock()
	if j.db.owner != j {
		return errJournalOwner
	}
	return j.db.movePin(id, nil)
}

func (d *DB) movePin(id string, applied *uint64) error {
	if id == "" {
		return errors.New("store: missing seed identity")
	}
	if err := d.updateJournal(func(tx *sql.Tx) error {
		var old uint64
		if err := tx.QueryRow("SELECT applied FROM migration_pins WHERE id=?", id).Scan(&old); err != nil {
			if applied != nil && errors.Is(err, sql.ErrNoRows) {
				return publicationExpired()
			}
			return err
		}
		if applied == nil {
			if _, err := tx.Exec("DELETE FROM migration_pins WHERE id=?", id); err != nil {
				return err
			}
		} else {
			if *applied < old || *applied > d.seq {
				return errors.New("store: seed cursor outside source history")
			}
			if _, err := tx.Exec("UPDATE migration_pins SET applied=? WHERE id=?", *applied, id); err != nil {
				return err
			}
		}
		return d.trimJournal(tx)
	}); err != nil {
		return err
	}
	return d.reclaimJournal()
}

func (d *DB) trimJournal(tx *sql.Tx) error {
	_, err := tx.Exec(`UPDATE migration_pins SET applied=coalesce(
		(SELECT min(applied) FROM migration_pins WHERE id<>''),?) WHERE id=''`, d.seq)
	return err
}

// Read the marker inside each writer's transaction. Even a handle opened
// before StartJournal must either capture its changes or fail the write.
func (d *DB) journaling(tx *sql.Tx) (bool, error) {
	var tail, current uint64
	var budgeted bool
	err := tx.QueryRow(`SELECT max(coalesce((SELECT max(seq) FROM migration_journal),0), applied),
		coalesce((SELECT value FROM meta WHERE key='seq'),0),
		(SELECT count(*) FROM sqlite_schema WHERE name IN ('migration_budget','migration_parts'))=2
		FROM migration_pins WHERE id=''`).Scan(&tail, &current, &budgeted)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if tail != current || current != d.seq {
		return false, fmt.Errorf("store: journal ends at %d, queue at %d, expected %d", tail, current, d.seq)
	}
	if !budgeted {
		// An active journal may be reopened before the next coordinator.
		return true, installBudget(tx, current, 0)
	}
	return true, nil
}

func (t *Tx) journalWrite(c Commit) error {
	b := t.batch
	// Standalone Write accepts an internal transaction, with no external
	// retry identity. Bind its sequence to the ordered effects it requested.
	effects, err := json.Marshal(b.Effects)
	if err != nil {
		return err
	}
	op := Operation{ID: fmt.Sprintf("standalone/%d", c.Seq), Digest: sha256.Sum256(effects)}
	b.Receipt = Receipt{Operation: op, Seq: c.Seq}
	// The batch owns this receipt. Only externally retryable operations
	// need a separate row that can outlive migration history.
	b.JournalOnly = true
	b.At = c.At.UnixNano()
	b.Counters, err = counters(t.tx)
	if err != nil {
		return err
	}
	data, err := b.encode()
	if err != nil {
		return err
	}
	return appendJournal(t.tx, c.Seq, data)
}

// JournalBatch reads one exact sequence after the seed. A missing or
// corrupt record is a failed migration, never permission to skip ahead.
func (d *DB) JournalBatch(id string, seq uint64) ([]byte, error) {
	var data []byte
	// Read the pin, floor and any pieces in one snapshot. Retired rows can
	// still exist (even partially) until the coordinator reclaims them.
	if err := d.Read(func(t *Tx) error {
		// Distinguish an expired pin from a missing sequence on a live pin.
		var found bool
		err := t.tx.QueryRow(`SELECT seq IS NOT NULL,batch FROM migration_pins
			LEFT JOIN migration_journal ON seq=?
			AND seq>(SELECT applied FROM migration_pins WHERE id='')
			WHERE id=? AND id<>''`, seq, id).Scan(&found, &data)
		if errors.Is(err, sql.ErrNoRows) {
			return publicationExpired()
		}
		if err == nil && !found {
			return sql.ErrNoRows
		}
		if err != nil || len(data) != 0 {
			return err
		}
		rows, err := t.tx.Query("SELECT batch FROM migration_parts WHERE seq=? ORDER BY part", seq)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var part []byte
			if err := rows.Scan(&part); err != nil {
				return err
			}
			data = append(data, part...)
		}
		return rows.Err()
	}); err != nil {
		return nil, fmt.Errorf("store: journal sequence %d: %w", seq, err)
	}
	var b writeBatch
	if err := b.decode(data); err != nil {
		return nil, err
	}
	if b.Receipt.Seq != seq {
		return nil, fmt.Errorf("store: journal sequence %d holds %d", seq, b.Receipt.Seq)
	}
	return data, nil
}
