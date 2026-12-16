package paged

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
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
	// A size limit makes SQLite truncate the WAL on a serving commit
	// after reuse becomes possible. Keep the file for reuse instead.
	dsn.RawQuery = strings.Replace(dsn.RawQuery, "&"+offlineJournalLimit, "", 1)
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
	s.stopWAL = startWALCheckpoints(dsn.String(), s.walPath(), &s.walLag)
	return nil
}

const (
	offlineJournalLimit   = "_pragma=journal_size_limit(8388608)"
	offlineAutoCheckpoint = "_pragma=wal_autocheckpoint(1024)"
	walCheckpointQuery    = "mode=rw&_pragma=synchronous(FULL)&_pragma=busy_timeout(0)&_pragma=wal_autocheckpoint(0)"
	walCheckpointEvery    = 100 * time.Millisecond
	walPressureBytes      = walReserve / 2
)

// WALLagFrames reports the most recent observed backfill lag. The sample
// is absent until the checkpointer has successfully read the WAL index.
func (s *Store) WALLagFrames() *int64 {
	sample := s.walLag.Load()
	if sample == 0 {
		return nil
	}
	lag := sample - 1
	return &lag
}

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
func startWALCheckpoints(dsn, path string, lag *atomic.Int64) func() error {
	db := quietsql.Open(dsn)
	db.SetMaxOpenConns(1)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runWALCheckpoints(ctx, db, path, lag)
	}()
	return func() error {
		stop()
		<-done
		return db.Close()
	}
}

func runWALCheckpoints(ctx context.Context, db *sql.DB, path string, lag *atomic.Int64) {
	ticker := time.NewTicker(walCheckpointEvery)
	defer ticker.Stop()
	var pressure, retry bool
	var warned time.Time
	for ctx.Err() == nil {
		if !retry {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
		retry = false
		if size, err := walBytes(path); err == nil {
			if size >= walPressureBytes && !pressure {
				log.Printf("queue: WAL reached %d bytes", size)
			}
			pressure = size >= walPressureBytes
		}
		backlog, progressed, err := checkpointWAL(ctx, db)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("queue: WAL checkpoint: %v", err)
			}
			continue
		}
		lag.Store(int64(backlog) + 1)
		if backlog > 0 {
			if time.Since(warned) >= time.Minute {
				log.Printf("queue: WAL backfill incomplete (%d frames behind)", backlog)
				warned = time.Now()
			}
			// Keep working while backfill advances. A pinned reader or
			// busy checkpointer that prevents progress waits for the tick.
			retry = pressure && progressed
		}
	}
}

type walFrames struct {
	tip, backfilled int
}

func readWALFrames(ctx context.Context, db *sql.DB, pragma string) (walFrames, bool, error) {
	var frames walFrames
	var busy int
	err := db.QueryRowContext(ctx, pragma).Scan(&busy, &frames.tip, &frames.backfilled)
	return frames, busy != 0, err
}

func checkpointWAL(ctx context.Context, db *sql.DB) (lag int, progressed bool, err error) {
	// NOOP refreshes SQLite's WAL index without taking the writer or
	// checkpoint lock. PASSIVE's result describes the tip it started from.
	const readTip = "PRAGMA main.wal_checkpoint(NOOP)"
	before, _, err := readWALFrames(ctx, db, readTip)
	if err != nil || before.tip <= before.backfilled {
		return 0, false, err
	}
	pass, busy, err := readWALFrames(ctx, db, "PRAGMA main.wal_checkpoint(PASSIVE)")
	if err != nil {
		return 0, false, err
	}
	after, _, err := readWALFrames(ctx, db, readTip)
	return max(0, after.tip-after.backfilled), !busy && pass.backfilled > before.backfilled, err
}
