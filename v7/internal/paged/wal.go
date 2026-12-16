package paged

import (
	"context"
	"database/sql"
	"log"
	"time"

	"mycelium/v7/internal/quietsql"
)

const (
	walCheckpointQuery = "mode=rw&_pragma=synchronous(FULL)&_pragma=busy_timeout(0)&_pragma=wal_autocheckpoint(0)"
	walCheckpointEvery = 100 * time.Millisecond
)

// Checkpoint on a connection that no command or collector needs. PASSIVE
// backfills committed frames without taking SQLite's WAL writer lock or
// waiting for readers. A reader or checkpoint that limits backfill leaves
// work for the next pass, even if no more commits arrive.
func startWALCheckpoints(dsn string) func() error {
	db := quietsql.Open(dsn)
	db.SetMaxOpenConns(1)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runWALCheckpoints(ctx, db)
	}()
	return func() error {
		stop()
		<-done
		return db.Close()
	}
}

func runWALCheckpoints(ctx context.Context, db *sql.DB) {
	ticker := time.NewTicker(walCheckpointEvery)
	defer ticker.Stop()
	var seen int64
	complete := false
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		var version int64
		err := db.QueryRowContext(ctx, "PRAGMA main.data_version").Scan(&version)
		if err == nil && (!complete || version != seen) {
			var busy, frames, copied int
			err = db.QueryRowContext(ctx, "PRAGMA main.wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &copied)
			seen, complete = version, err == nil && busy == 0 && frames == copied
		}
		if err != nil && ctx.Err() == nil {
			log.Printf("queue: WAL checkpoint: %v", err)
		}
	}
}
