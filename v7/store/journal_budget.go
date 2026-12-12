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
		retained INTEGER NOT NULL CHECK(retained>=0))`); err != nil {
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
		(SELECT coalesce(sum(length(batch)),0) FROM migration_journal))
		ON CONFLICT(id) DO UPDATE SET retained=excluded.retained
		RETURNING max_bytes,retained`, limit).Scan(&limit, &retained)
	if err != nil {
		return err
	}
	if requested != 0 && requested != limit {
		return fmt.Errorf("%w: active limit is %d bytes", ErrJournalBudget, limit)
	}
	return expireJournal(tx, seq, retained-limit)
}

func appendJournal(tx *sql.Tx, seq uint64, data []byte) error {
	var limit, retained int64
	if err := tx.QueryRow("SELECT max_bytes,retained FROM migration_budget WHERE id=1").Scan(&limit, &retained); err != nil {
		return err
	}
	size := int64(len(data))
	if size > limit {
		// Preserve the queue commit without writing a second, oversized
		// copy into SQLite. Every older cursor needs a new seed.
		return retireThrough(tx, seq)
	}
	if err := expireJournal(tx, seq, retained+size-limit); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO migration_journal(seq,batch) VALUES(?,?)", seq, data); err != nil {
		return err
	}
	_, err := tx.Exec("UPDATE migration_budget SET retained=retained+?", size)
	return err
}

func expireJournal(tx *sql.Tx, seq uint64, excess int64) error {
	var floor uint64
	if seq > maxSeedLag {
		floor = seq - maxSeedLag
	}
	if excess > 0 {
		// Use the encoded lengths without retrieving the batch contents.
		rows, err := tx.Query("SELECT seq,length(batch) FROM migration_journal ORDER BY seq")
		if err != nil {
			return err
		}
		defer rows.Close()
		for excess > 0 && rows.Next() {
			var retired uint64
			var size int64
			if err := rows.Scan(&retired, &size); err != nil {
				return err
			}
			floor = max(floor, retired)
			excess -= size
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if excess > 0 {
			return ErrJournalBudget
		}
	}
	if floor == 0 {
		return nil
	}
	return retireThrough(tx, floor)
}

func retireThrough(tx *sql.Tx, floor uint64) error {
	if _, err := tx.Exec("DELETE FROM migration_pins WHERE id<>'' AND applied<?", floor); err != nil {
		return err
	}
	if _, err := tx.Exec("UPDATE migration_pins SET applied=? WHERE id='' AND applied<?", floor, floor); err != nil {
		return err
	}
	return deleteRetiredBatches(tx)
}

// Both acknowledgements and expiry advance the retained floor. Read lengths
// directly from the table so SQLite need not load old BLOBs into a trigger.
func deleteRetiredBatches(tx *sql.Tx) error {
	const retired = " FROM migration_journal WHERE seq <= (SELECT applied FROM migration_pins WHERE id='')"
	if _, err := tx.Exec("UPDATE migration_budget SET retained=retained-(SELECT coalesce(sum(length(batch)),0)" + retired + ")"); err != nil {
		return err
	}
	_, err := tx.Exec("DELETE" + retired)
	return err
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
