package myce

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"runtime"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"mycelium/internal/filestore"
	"mycelium/internal/jobfiles"
)

type idleRebuildDelta struct {
	upsert []byte
	end    int64
	prune  bool
}

func (h *idleHistory) startRebuild(ctx context.Context, pageBytes uint64, probe func(string) (DiskReading, error)) {
	done := make(chan struct{})
	h.rebuildDone = done
	go func() {
		defer close(done)
		// The OS retires this thread when the goroutine exits, so the
		// background I/O priority cannot leak to a queue request.
		runtime.LockOSThread()
		if err := lowerIdleRebuildIOPriority(); err != nil {
			log.Printf("host idle evidence rebuild deferred: set I/O priority: %v", err)
			return
		}
		if err := h.rebuildStorage(ctx, pageBytes, probe); err != nil && ctx.Err() == nil {
			log.Printf("host idle evidence rebuild deferred: %v", err)
		}
	}()
}

func (h *idleHistory) rebuildStorage(ctx context.Context, pageBytes uint64, probe func(string) (DiskReading, error)) error {
	stage := h.path + ".rebuild"
	// The queue lock owns this path. A crash leaves the original authoritative
	// and at most one unpublished file (the stage has journaling disabled).
	if err := os.Remove(stage); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(stage)
	defer f.Close()

	dst, err := connectIdleDatabase(stage)
	if err != nil {
		return err
	}
	defer dst.Close()
	if _, err = dst.ExecContext(ctx, fmt.Sprintf("PRAGMA page_size=%d; PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=OFF;", pageBytes)); err != nil {
		return err
	}
	source := url.URL{Scheme: "file", Path: h.path, RawQuery: "mode=ro"}
	if _, err = dst.ExecContext(ctx, "ATTACH DATABASE ? AS legacy", source.String()); err != nil {
		return err
	}

	var pending []idleRebuildDelta
	defer func() {
		h.flushMu.Lock()
		h.rebuild = nil
		h.flushMu.Unlock()
	}()
	tx, err := dst.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Establish the WAL read snapshot between idle commits. Subsequent
	// commits record their actual upsert and prune operations for replay.
	h.flushMu.Lock()
	var one int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM legacy.host_idle_intervals LIMIT 1").Scan(&one)
	if err == nil || errors.Is(err, sql.ErrNoRows) {
		h.rebuild = &pending
		err = nil
	}
	h.flushMu.Unlock()
	if err != nil {
		return err
	}

	var pages, free uint64
	if err := tx.QueryRowContext(ctx, "PRAGMA legacy.page_count").Scan(&pages); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "PRAGMA legacy.freelist_count").Scan(&free); err != nil {
		return err
	}
	disk, err := probe(filepath.Dir(h.path))
	if err != nil {
		return err
	}
	floor := jobfiles.DiskFloor(disk.TotalBytes)
	available := disk.FreeBytes - min(disk.FreeBytes, floor)
	// Estimate live B-tree pages plus SQLite's five-byte pointer-map entries.
	// The hard page limit covers different packing without using the floor.
	live, entriesPerPage := pages-free, pageBytes/5
	needed := (live + (live+entriesPerPage-1)/entriesPerPage) * pageBytes
	spaceError := func(needed uint64) error {
		return fmt.Errorf("kind=idle_history_rebuild_space needed_bytes=%d free_bytes=%d floor_bytes=%d", needed, disk.FreeBytes, floor)
	}
	if available < needed {
		return spaceError(needed)
	}
	pageLimit := available / pageBytes
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d;", pageLimit)+idleSchema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO host_idle_intervals SELECT * FROM legacy.host_idle_intervals"); err != nil {
		var sqliteErr *sqlite.Error
		if errors.As(err, &sqliteErr) && sqliteErr.Code() == sqlite3.SQLITE_FULL {
			return spaceError((pageLimit + 1) * pageBytes)
		}
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if _, err := dst.ExecContext(ctx, "DETACH DATABASE legacy"); err != nil {
		return err
	}

	for {
		h.flushMu.Lock()
		batch := pending
		pending = nil
		h.flushMu.Unlock()
		for _, delta := range batch {
			if delta.upsert != nil {
				if _, err := dst.ExecContext(ctx, idleUpsert, delta.upsert); err != nil {
					return err
				}
			}
			if delta.prune {
				if _, err := dst.ExecContext(ctx, idlePrune, delta.end); err != nil {
					return err
				}
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		// Drain readers that could pin an older WAL snapshot, then release
		// the gate before doing checkpoint I/O. A new reader sees the current
		// WAL unless a subsequent commit invalidates this publication attempt.
		h.readMu.Lock()
		h.readMu.Unlock()
		checkpointed, err := checkpointIdleRebuild(ctx, h.db)
		if err != nil {
			return err
		}

		h.readMu.Lock()
		h.flushMu.Lock()
		if len(pending) != 0 {
			// A commit may have added WAL frames after the checkpoint.
			h.flushMu.Unlock()
			h.readMu.Unlock()
			continue
		}
		defer h.readMu.Unlock()
		defer h.flushMu.Unlock()
		if !checkpointed {
			return errors.New("idle history WAL still pinned after draining readers")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := dst.Close(); err != nil {
			return err
		}
		// Close every descriptor for the stage before reopening it at the
		// canonical path, where SQLite takes POSIX locks.
		if err := f.Close(); err != nil {
			return err
		}
		return h.swapIdleDatabase(stage)
	}
}

func checkpointIdleRebuild(ctx context.Context, db *sql.DB) (bool, error) {
	var busy, frames, checkpointed int
	err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &checkpointed)
	return busy == 0 && frames >= 0 && frames == checkpointed, err
}

// Both idle locks are held and all committed WAL frames are checkpointed.
// Closing removes the old sidecars before rename. Reopen the canonical
// filename even if publication fails.
func (h *idleHistory) swapIdleDatabase(stage string) error {
	err := h.db.Close()
	if err == nil {
		err = renameIdleDatabase(stage, h.path)
	}
	if err == nil {
		h.incremental = true
		// Delta replay may have freed pages after the bulk copy.
		h.reclaim = true
		err = filestore.SyncDir(filepath.Dir(h.path))
	}
	db, openErr := connectIdleDatabase(h.path)
	if openErr == nil {
		_, openErr = db.Exec("PRAGMA journal_mode=WAL")
		db.SetMaxOpenConns(2)
	}
	h.db = db
	return errors.Join(err, openErr)
}

func renameIdleDatabase(stage, path string) error {
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("idle history journal still present or inaccessible (%s): %v", suffix, err)
		}
	}
	return os.Rename(stage, path)
}
