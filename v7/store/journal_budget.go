package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/localfs"
)

// The three-copy rehearsal and the separate disk allowances are described
// in docs/design-queue-consensus.md under Migration disk budget.
const DefaultJournalBytes int64 = 64 << 20

var ErrJournalBudget = errors.New("store: migration journal budget")

// Keep the budget with the source. Every writer, including a pre-existing
// handle and a process recovering before takeover, sees the same byte limit.
func installBudget(tx *sql.Tx, seq uint64, requested int64) error {
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS migration_budget(
		id INTEGER PRIMARY KEY CHECK(id=1), max_bytes INTEGER NOT NULL CHECK(max_bytes>0),
		retained INTEGER NOT NULL CHECK(retained>=0));
		CREATE TABLE IF NOT EXISTS migration_parts(
			seq INTEGER NOT NULL, part INTEGER NOT NULL, batch BLOB NOT NULL, PRIMARY KEY(seq,part))`); err != nil {
		return err
	}
	limit := requested
	if limit == 0 {
		limit = DefaultJournalBytes
	}
	// An existing journal may predate byte accounting. Recount once on
	// ownership transfer. SQLite reads BLOB lengths without decoding them.
	var retained int64
	err := tx.QueryRow(`INSERT INTO migration_budget VALUES(1,?,
		(SELECT coalesce(sum(length(batch)),0) FROM migration_journal) +
		(SELECT coalesce(sum(length(batch)),0) FROM migration_parts))
		ON CONFLICT(id) DO UPDATE SET retained=excluded.retained
		RETURNING max_bytes,retained`, limit).Scan(&limit, &retained)
	if err != nil {
		return err
	}
	if requested != 0 && requested != limit {
		return fmt.Errorf("%w: active limit is %d bytes", ErrJournalBudget, limit)
	}
	if retained > limit {
		return retireThrough(tx, seq)
	}
	return nil
}

// A single SQLite DELETE walks every overflow page of a BLOB. Split large
// batches on insertion so reclamation can yield the writer between pieces.
// An empty journal row points to the ordered pieces of a checksummed batch.
const journalPartBytes = 128 << 10

func appendJournal(tx *sql.Tx, seq uint64, data []byte) error {
	if seq > maxSeedLag {
		if err := retireThrough(tx, seq-maxSeedLag); err != nil {
			return err
		}
	}
	var limit, retained int64
	var pinned bool
	if err := tx.QueryRow(`SELECT max_bytes,retained,EXISTS(SELECT 1 FROM migration_pins WHERE id<>'')
		FROM migration_budget WHERE id=1`).Scan(&limit, &retained, &pinned); err != nil {
		return err
	}
	size := int64(len(data))
	if !pinned || size > limit-retained {
		// Retired bytes stay charged until their pages are reusable. If the
		// commit cannot fit, every existing pin would cross a replay gap.
		return retireThrough(tx, seq)
	}
	batch := data
	if size > journalPartBytes {
		batch = nil
		for offset := 0; offset < len(data); offset += journalPartBytes {
			part := data[offset:min(offset+journalPartBytes, len(data))]
			if _, err := tx.Exec("INSERT INTO migration_parts VALUES(?,?,?)", seq, offset, part); err != nil {
				return err
			}
		}
	}
	if _, err := tx.Exec("INSERT INTO migration_journal(seq,batch) VALUES(?,coalesce(?,zeroblob(0)))", seq, batch); err != nil {
		return err
	}
	_, err := tx.Exec("UPDATE migration_budget SET retained=retained+?", size)
	return err
}

func retireThrough(tx *sql.Tx, floor uint64) error {
	if _, err := tx.Exec("DELETE FROM migration_pins WHERE id<>'' AND applied<?", floor); err != nil {
		return err
	}
	_, err := tx.Exec("UPDATE migration_pins SET applied=? WHERE id='' AND applied<?", floor, floor)
	return err
}

// Only the coordinator reclaims pages, outside queue transactions. Snapshot
// the floor once so a busy source cannot keep a caller chasing new writes.
// The writer lock is released after each step, including during takeover.
func (d *DB) reclaimJournal() error {
	var floor uint64
	if err := d.r.QueryRow("SELECT applied FROM migration_pins WHERE id=''").Scan(&floor); err != nil {
		return err
	}
	if floor == 0 {
		return nil
	}
	for _, table := range []string{"migration_parts", "migration_journal"} {
		more := true
		for more {
			err := d.updateJournal(func(tx *sql.Tx) error {
				var err error
				more, err = reclaimStep(tx, table, floor)
				return err
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// Bound both payload and statement count. A pre-budget BLOB is indivisible
// and, if larger than the step size, gets a transaction to itself.
func reclaimStep(tx *sql.Tx, table string, floor uint64) (bool, error) {
	const maxRows = 32
	const maxBytes = 4 * journalPartBytes
	rows, err := tx.Query("SELECT rowid,length(batch) FROM "+table+" WHERE seq<=? ORDER BY seq LIMIT ?", floor, maxRows)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var ids []int64
	var total int64
	more := false
	for rows.Next() {
		var id, size int64
		if err := rows.Scan(&id, &size); err != nil {
			return false, err
		}
		if len(ids) != 0 && total+size > maxBytes {
			more = true
			break
		}
		ids = append(ids, id)
		total += size
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil || len(ids) == 0 {
		return false, err
	}
	for _, id := range ids {
		if _, err := tx.Exec("DELETE FROM "+table+" WHERE rowid=?", id); err != nil {
			return false, err
		}
	}
	_, err = tx.Exec("UPDATE migration_budget SET retained=retained-?", total)
	return more || len(ids) == maxRows, err
}

// Capacity checks run only at admission, outside the queue writer. Charge
// overlapping backups against the same physical volume even across aliases.
type journalDisk struct {
	limit  uint64
	mu     sync.Mutex
	staged map[string]uint64
	usage  func(*os.File) (string, uint64, uint64, error)
}

func (b *journalDisk) check(file *os.File, role, dir string, required uint64) (string, error) {
	id, free, total, err := b.usage(file)
	if err != nil {
		return "", memberfs.StorageHold(role, dir, errors.Join(ErrJournalBudget, err))
	}
	floor := localfs.DiskFloor(total)
	if free < floor || free-floor < required || free-floor-required < b.staged[id] {
		err := fmt.Errorf("%w: need %d bytes above disk floor: %w", ErrJournalBudget, required+b.staged[id], syscall.ENOSPC)
		return "", memberfs.StorageHold(role, dir, err)
	}
	return id, nil
}

func (j *Journal) checkSourceSpace() error {
	_, err := j.disk.check(j.lock, "source", filepath.Dir(j.lock.Name()), j.disk.sourceBytes())
	return err
}

func (b *journalDisk) sqliteBytes() uint64 {
	return b.limit + max(16<<20, b.limit/2)
}

func (b *journalDisk) sourceBytes() uint64 {
	return b.sqliteBytes() + max(16<<20, 2*b.limit)
}

func (j *Journal) reserveCopy(root *os.Root) (func(), error) {
	var image uint64
	if err := j.db.r.QueryRow("SELECT page_count*page_size FROM pragma_page_count,pragma_page_size").Scan(&image); err != nil {
		return nil, err
	}
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	// Charge the copy plus its rollback image on the destination volume.
	// Checking source headroom after charging the copy also covers aliases.
	b := &j.disk
	copyBytes := 2 * (image + b.sqliteBytes())
	b.mu.Lock()
	defer b.mu.Unlock()
	dst, err := b.check(dir, "queue", root.Name(), copyBytes)
	if err != nil {
		return nil, err
	}
	b.staged[dst] += copyBytes
	if err := j.checkSourceSpace(); err != nil {
		b.staged[dst] -= copyBytes
		return nil, err
	}
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.staged[dst] -= copyBytes
	}, nil
}
