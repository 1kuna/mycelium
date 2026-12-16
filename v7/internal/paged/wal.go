package paged

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/internal/quietsql"
)

// StartServing switches the offline projection to a serving writer before
// commands or collection start. Put the pragma in the new connection's
// DSN so database/sql cannot restore auto-checkpointing on reconnect.
func (s *Store) StartServing(ctx context.Context) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	if s.stopWAL != nil {
		return nil
	}
	dsn := s.writerURL
	dsn.RawQuery = strings.Replace(dsn.RawQuery, offlineAutoCheckpoint, "_pragma=wal_autocheckpoint(0)", 1)
	writer := quietsql.Open(dsn.String())
	writer.SetMaxOpenConns(1)
	if err := writer.PingContext(ctx); err != nil {
		writer.Close()
		return err
	}
	if err := s.db.Close(); err != nil {
		writer.Close()
		return err
	}
	s.db = writer
	dsn.RawQuery = walCheckpointQuery
	s.stopWAL = startWALCheckpoints(dsn.String(), s.walPath())
	return nil
}

const (
	offlineAutoCheckpoint = "_pragma=wal_autocheckpoint(1024)"
	walCheckpointQuery    = "mode=rw&_pragma=synchronous(FULL)&_pragma=busy_timeout(0)&_pragma=wal_autocheckpoint(0)"
	walCheckpointEvery    = 100 * time.Millisecond
	walPressureBytes      = walReserve / 2
)

// WALBytes reports the allocated WAL file size, including reusable frames.
func (s *Store) WALBytes() (int64, error) { return walBytes(s.walPath()) }

func (s *Store) walPath() string {
	return filepath.Join(filepath.Dir(s.lock.Name()), "projection.db-wal")
}

func walBytes(path string) (int64, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// Checkpoint on a connection that no command or collector needs. PASSIVE
// backfills committed frames without taking SQLite's WAL writer lock or
// waiting for readers. A reader or checkpoint that limits backfill leaves
// work for the next pass, even if no more commits arrive.
func startWALCheckpoints(dsn, path string) func() error {
	db := quietsql.Open(dsn)
	db.SetMaxOpenConns(1)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runWALCheckpoints(ctx, db, path)
	}()
	return func() error {
		stop()
		<-done
		return db.Close()
	}
}

func runWALCheckpoints(ctx context.Context, db *sql.DB, path string) {
	ticker := time.NewTicker(walCheckpointEvery)
	defer ticker.Stop()
	var seen int64
	complete := false
	var pressure, reportedIncomplete bool
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if size, err := walBytes(path); err == nil {
			if size >= walPressureBytes && !pressure {
				log.Printf("queue: WAL reached %d bytes", size)
			}
			pressure = size >= walPressureBytes
		}
		var version int64
		err := db.QueryRowContext(ctx, "PRAGMA main.data_version").Scan(&version)
		if err == nil && (!complete || version != seen) {
			var busy, frames, copied int
			err = db.QueryRowContext(ctx, "PRAGMA main.wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &copied)
			seen, complete = version, err == nil && busy == 0 && frames == copied
			if err == nil {
				if pressure && !complete && !reportedIncomplete {
					log.Printf("queue: WAL backfill incomplete (busy: %d, frames: %d, copied: %d)", busy, frames, copied)
				}
				reportedIncomplete = pressure && !complete
			}
		}
		if err != nil && ctx.Err() == nil {
			log.Printf("queue: WAL checkpoint: %v", err)
		}
	}
}
