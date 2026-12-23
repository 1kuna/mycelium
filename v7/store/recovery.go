package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"

	"mycelium/v7/internal/quietsql"
)

// errUnsettled stops the queue. Its memory and its database may disagree
// about the last decision, and a restart reloads the database's answer.
var errUnsettled = errors.New("store: cannot tell whether the last decision was saved; restart the queue")

// settle finds out what became of a commit that reported an error. The
// commit may still be durable: treating it as failed would leave the queue
// one decision behind its own database, and every later write would fail.
func (d *DB) settle(next uint64, failed error) error {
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

// checkpoint copies committed pages from the WAL into the database on a
// connection of its own. By default SQLite does this inside whichever commit
// crosses the interval, so one decision would pay for a thousand pages and
// two more syncs. A passive checkpoint never blocks the writer.
func (d *DB) checkpoint(ctx context.Context, path string) {
	defer close(d.checkpointed)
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
		if left >= checkpointPages {
			// Commits that land during a pass leave a shorter one to do. SQLite
			// reuses the WAL only once nothing is left. A reader's snapshot can
			// hold the rest back until a later commit tries again.
			for before := left + 1; err == nil && left > 0 && left < before; {
				before = left
				left, err = run("PASSIVE")
			}
		}
		if err := d.check(err); err != nil {
			// The WAL keeps every commit. The next one tries again.
			log.Printf("queue: checkpoint: %v", err)
		}
	}
}
