package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"

	"mycelium/v7/internal/quietsql"

	sqlite3 "modernc.org/sqlite/lib"
)

// errUnsettled stops the queue. Its memory and its database may disagree
// about the last decision, and a restart reloads the database's answer.
var errUnsettled = errors.New("store: cannot tell whether the last decision was saved; restart the queue")

// settle finds out what became of a commit that reported an error. The
// commit may still be durable: treating it as failed would leave the queue
// one decision behind its own database, and every later write would fail.
//
// After a disk error there is no answer to read. SQLite ignores what it
// wrote before a failed sync, but those bytes can be complete, and opening
// the database after a crash would bring the decision back.
func (d *DB) settle(next uint64, failed error) error {
	var native interface{ Code() int }
	if errors.As(failed, &native) && native.Code()&0xff == sqlite3.SQLITE_IOERR {
		return fmt.Errorf("%w: %w", errUnsettled, failed)
	}
	d.renewWriter()
	var saved uint64
	err := d.w.QueryRow("SELECT coalesce((SELECT value FROM meta WHERE key='seq'),0)").Scan(&saved)
	switch {
	case err == nil && saved == next:
		log.Printf("queue: decision %d was saved although its commit reported: %v", next, failed)
		return nil
	case err == nil && saved == d.seq:
		return failed
	}
	return fmt.Errorf("%w: %w", errUnsettled, errors.Join(failed, err))
}

// renewWriter closes the writer's connection. A failed commit or rollback
// can leave its transaction open, and closing it rolls that back.
func (d *DB) renewWriter() {
	d.w.SetMaxIdleConns(0)
	d.w.SetMaxIdleConns(1)
}

func (d *DB) rollback(tx *sql.Tx) {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		d.renewWriter()
	}
}

// checkpointPages is SQLite's own default interval.
const checkpointPages = 1000

// shippedPages is the same for a shipped queue, whose checkpoint also moves
// the point a restart replays from.
const shippedPages = 4000

// checkpoint copies committed pages from the WAL into the database on a
// connection of its own. By default SQLite does this inside whichever commit
// crosses the interval, so one decision would pay for a thousand pages and
// two more syncs.
func (d *DB) checkpoint(ctx context.Context, path string) {
	defer d.background.Done()
	c := quietsql.Open(sqliteDSN(path, "mode=rw&_pragma=wal_autocheckpoint(0)&_pragma=synchronous(FULL)"))
	defer c.Close()
	c.SetMaxOpenConns(1)
	run := func(mode string) (left int, err error) {
		var busy, written, copied int
		err = c.QueryRow("PRAGMA wal_checkpoint("+mode+")").Scan(&busy, &written, &copied)
		return written - copied, err
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.committed:
		}
		left, err := run("NOOP")
		if d.shipping != nil {
			if err == nil && left >= shippedPages {
				err = d.checkpointShipped(run)
			}
		} else if err == nil && left >= checkpointPages {
			// A pass counts the pages written before it began. Ask again for
			// those that landed meanwhile: SQLite reuses the WAL only once
			// nothing is left, and steady commits would never allow that, so
			// hold the next one for this short remainder. If a whole interval
			// (4 MiB) landed during the pass, holding would stall decisions, so
			// the WAL grows until commits slow down.
			if _, err = run("PASSIVE"); err == nil {
				left, err = run("NOOP")
			}
			if err == nil && left > 0 && left < checkpointPages {
				d.wmu.Lock()
				_, err = run("PASSIVE")
				d.wmu.Unlock()
			}
		}
		if err := d.check(err); err != nil {
			// The WAL keeps every commit. The next one tries again.
			log.Printf("queue: checkpoint: %v", err)
		}
	}
}
