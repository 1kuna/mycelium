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
	if err := registerBoundedWAL(); err != nil {
		return err
	}
	dsn := s.writerURL
	dsn.RawQuery = strings.Replace(dsn.RawQuery, offlineAutoCheckpoint, "_pragma=wal_autocheckpoint(0)", 1)
	dsn.RawQuery += "&vfs=" + boundedWALVFSName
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
	s.wal = &walCheckpoint{path: filepath.Join(filepath.Dir(s.lock.Name()), "projection.db-wal"), wake: make(chan struct{}, 1)}
	s.stopWAL = s.wal.start(dsn.String())
	return nil
}

const (
	offlineAutoCheckpoint = "_pragma=wal_autocheckpoint(1024)"
	walCheckpointQuery    = "mode=rw&_pragma=synchronous(FULL)&_pragma=busy_timeout(0)&_pragma=wal_autocheckpoint(0)"
	walYieldBytes         = walReserve / 2
	walCheckpointEvery    = 100 * time.Millisecond
)

type walCheckpoint struct {
	path  string
	wake  chan struct{}
	pause atomic.Pointer[walPause]
}

type walPause struct {
	done chan struct{}
}

// Called between transactions with the physical writer turn held. Leave
// room for the next transaction and let the separate checkpoint owner
// reset the WAL before admitting any more writes.
func (s *Store) awaitWAL(ctx context.Context) error {
	if s.wal == nil {
		return nil
	}
	w := s.wal
	pause := w.pause.Load()
	if pause == nil {
		info, err := os.Stat(w.path)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Size() < walYieldBytes {
			return nil
		}
		pause = &walPause{done: make(chan struct{})}
		log.Printf("queue: WAL writer yielding at %d bytes (limit %d)", info.Size(), walReserve)
		w.pause.Store(pause)
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	select {
	case <-pause.done:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Checkpoint on a connection that no command or collector needs. PASSIVE
// backfills committed frames without taking SQLite's WAL writer lock or
// waiting for readers. Only while writers yield may we try TRUNCATE.
func (w *walCheckpoint) start(dsn string) func() error {
	db := quietsql.Open(dsn)
	db.SetMaxOpenConns(1)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.run(ctx, db)
	}()
	return func() error {
		stop()
		<-done
		return db.Close()
	}
}

func (w *walCheckpoint) run(ctx context.Context, db *sql.DB) {
	ticker := time.NewTicker(walCheckpointEvery)
	defer ticker.Stop()
	var seen int64
	var incomplete bool
	var haveVersion bool
	var lastError string
	var lastPause *walPause
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-w.wake:
		}
		pause := w.pause.Load()
		var busy, frames, copied int
		var err error
		if pause == nil {
			var version int64
			err = db.QueryRowContext(ctx, "PRAGMA main.data_version").Scan(&version)
			if err == nil && (!haveVersion || incomplete || version != seen) {
				err = db.QueryRowContext(ctx, "PRAGMA main.wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &copied)
				seen, haveVersion = version, err == nil
			} else if err == nil {
				continue
			}
		} else {
			err = db.QueryRowContext(ctx, "PRAGMA main.wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &copied)
		}
		if err != nil {
			if ctx.Err() == nil && err.Error() != lastError {
				log.Printf("queue: WAL checkpoint: %v", err)
				lastError = err.Error()
			}
			continue
		}
		lastError = ""
		blocked := busy != 0 || frames != copied
		if blocked && (!incomplete || pause != lastPause) {
			log.Printf("queue: WAL checkpoint incomplete (writer yielding: %t, busy: %d, frames: %d, copied: %d)", pause != nil, busy, frames, copied)
		}
		incomplete, lastPause = blocked, pause
		if pause != nil && !blocked {
			haveVersion = false
			log.Print("queue: WAL reset complete, writer resuming")
			w.pause.Store(nil)
			close(pause.done)
		}
	}
}
