package myce

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"mycelium/internal/filestore"
	"mycelium/internal/jobfiles"
)

// The original TEXT keys remain readable as legacy host evidence. Slot and
// measured-fit keys use tagged BLOBs in the same table, sharing the writer,
// indexes, and byte budget without rewriting the retained host history.
const idleSchema = `
CREATE TABLE IF NOT EXISTS host_idle_intervals (
  host TEXT NOT NULL,
  start INTEGER NOT NULL,
  end INTEGER NOT NULL,
  class TEXT NOT NULL,
  state TEXT NOT NULL,
  reason TEXT NOT NULL,
  bytes INTEGER NOT NULL,
  data BLOB NOT NULL,
  PRIMARY KEY(host,start)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS host_idle_end ON host_idle_intervals(end);
`

// The independent writer keeps interval batches and pruning out of the control
// database. WAL NORMAL avoids an additional storage sync on every tick. A
// machine crash can lose recent evidence, which the report exposes as unknown.
func (q *Queue) openIdleHistory(path string) {
	if err := q.idleHistory.openStorage(path); err != nil {
		log.Printf("host idle evidence storage unavailable: %v", err)
	}
}

func (h *idleHistory) openStorage(path string) (err error) {
	path, err = filepath.Abs(path)
	if err != nil {
		return err
	}
	path, err = resolveQueueDatabase(path)
	if err != nil {
		return err
	}
	stage := path + ".rebuild"
	// The queue owns this path under its startup lock. A crash can leave an
	// incomplete rebuild, but the canonical file stays intact until rename.
	if err = os.Remove(stage); err != nil && !os.IsNotExist(err) {
		return err
	}
	db, err := connectIdleDatabase(path)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil && db != nil {
			_ = db.Close()
		}
	}()
	var pages, free, pageBytes uint64
	var mode int
	err = db.QueryRow(`SELECT page_count, freelist_count, page_size, auto_vacuum
FROM pragma_page_count(), pragma_freelist_count(), pragma_page_size(), pragma_auto_vacuum()`).Scan(&pages, &free, &pageBytes, &mode)
	if err != nil {
		return err
	}
	incremental := mode == 2
	switch {
	case pages == 0:
		_, err = db.Exec("PRAGMA auto_vacuum=INCREMENTAL")
		incremental = true
	case !incremental:
		err = stageIdleRebuild(path, stage, pages-free, pageBytes)
		var refusal *idleRebuildSpace
		if errors.As(err, &refusal) {
			log.Print(refusal)
			err = nil
		} else if err == nil {
			defer os.Remove(stage)
			if err = replaceIdleDatabase(db, path, stage); err != nil {
				return err
			}
			db, err = connectIdleDatabase(path)
			incremental, free = true, 0
		}
	}
	if err != nil {
		return err
	}
	if _, err = db.Exec(idleSchema + "PRAGMA journal_mode=WAL;"); err != nil {
		return err
	}
	db.SetMaxOpenConns(2) // One retention writer and one concurrent WAL reader.
	h.db, h.path, h.incremental, h.reclaim = db, path, incremental, incremental && free > 0
	return nil
}

func replaceIdleDatabase(db *sql.DB, path, stage string) error {
	// SQLite drains any WAL on last close. An outstanding reader can still
	// pin the old journal, which must be gone before restoring the new file.
	if err := db.Close(); err != nil {
		return err
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); !os.IsNotExist(err) {
			return fmt.Errorf("idle history journal still present or inaccessible (%s): %v", suffix, err)
		}
	}
	// Rename also unlinks the old inode, keeping a complete database at path.
	if err := os.Rename(stage, path); err != nil {
		return err
	}
	return filestore.SyncDir(filepath.Dir(path))
}

func connectIdleDatabase(path string) (*sql.DB, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	location := url.URL{Scheme: "file", Path: path, RawQuery: "_pragma=synchronous(NORMAL)"}
	db, err := sql.Open("sqlite", location.String())
	if db != nil {
		db.SetMaxOpenConns(1) // Keep the startup PRAGMAs on the same connection.
	}
	return db, err
}

type idleRebuildSpace struct{ needed, free, floor uint64 }

func (e *idleRebuildSpace) Error() string {
	return fmt.Sprintf("kind=idle_history_rebuild_space needed_bytes=%d free_bytes=%d floor_bytes=%d", e.needed, e.free, e.floor)
}

func stageIdleRebuild(path, stage string, livePages, pageBytes uint64) (err error) {
	disk, err := workerDiskProbe(filepath.Dir(path)) // Same volume probe as the file store.
	if err != nil {
		return err
	}
	floor := jobfiles.DiskFloor(disk.TotalBytes)
	available := disk.FreeBytes - min(disk.FreeBytes, floor)
	// Estimate the copy from live B-tree pages, plus SQLite's five-byte
	// pointer-map entries. The hard page limit also covers different packing
	// in the new B-trees, without borrowing from the volume floor.
	entriesPerPage := pageBytes / 5
	needed := (livePages + (livePages+entriesPerPage-1)/entriesPerPage) * pageBytes
	if available < needed {
		return &idleRebuildSpace{needed, disk.FreeBytes, floor}
	}
	f, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, f.Close())
		if err != nil {
			_ = os.Remove(stage)
		}
	}()
	dst, err := connectIdleDatabase(stage)
	if err != nil {
		return err
	}
	// The unpublished copy can be discarded after any interruption. Disabling
	// its journal keeps the copy's peak disk use within max_page_count.
	pageLimit := available / pageBytes
	_, err = dst.Exec(fmt.Sprintf("PRAGMA page_size=%d; PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=OFF; PRAGMA max_page_count=%d;"+idleSchema, pageBytes, pageLimit))
	if err == nil {
		source := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
		_, err = dst.Exec("ATTACH DATABASE ? AS legacy", source.String())
	}
	if err == nil {
		_, err = dst.Exec("INSERT INTO host_idle_intervals SELECT * FROM legacy.host_idle_intervals")
	}
	err = errors.Join(err, dst.Close())
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) && sqliteErr.Code() == sqlite3.SQLITE_FULL {
		return &idleRebuildSpace{(pageLimit + 1) * pageBytes, disk.FreeBytes, floor}
	}
	if err != nil {
		return err
	}
	return f.Sync()
}

type idleStored struct {
	series     idleSeries
	start, end int64
	evidence   slotEvidence
	slot       SlotRefusal
	data       []byte
}

func (r idleStored) size() uint64 {
	return uint64(len(r.data) + len(r.series.key) + len(r.series.kind) + len(r.evidence.Class) + len(r.evidence.State) + len(r.evidence.Reason) + 3*8)
}

func (h *idleHistory) setBudget(report EvidenceRetention) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.measured = !report.Unavailable
	if h.measured {
		h.allow = report.BudgetBytes - min(report.RetainedBytes, report.BudgetBytes)
	}
}

func (q *Queue) closeIdleHistory() error {
	h := &q.idleHistory
	h.captureMu.Lock()
	h.stopped = true
	done := h.done
	h.captureMu.Unlock()
	if done != nil {
		<-done
	}
	if h.db == nil {
		return nil
	}
	h.flushMu.Lock()
	defer h.flushMu.Unlock()
	return errors.Join(h.flush(context.Background()), h.db.Close())
}

func (q *Queue) flushIdleEvidence(ctx context.Context) {
	h := &q.idleHistory
	if h.db == nil || !h.flushMu.TryLock() {
		return
	}
	defer h.flushMu.Unlock()
	if busy, _ := q.evidencePressure(); busy {
		return
	}
	if err := h.flush(ctx); err != nil && ctx.Err() == nil {
		log.Printf("host idle evidence write deferred: %v", err)
	}
}

func (h *idleHistory) flush(ctx context.Context) error {
	h.mu.Lock()
	allow, measured := h.allow, h.measured
	rows := h.closed
	h.closed, h.bytes = nil, 0
	for series := range h.dirty {
		rows = append(rows, h.open[series])
	}
	clear(h.dirty)
	h.mu.Unlock()
	if measured && (!h.loaded || len(rows) > 0 || h.retained > allow) {
		if err := h.persist(ctx, rows, allow); err != nil {
			// A failed optional write leaves a detectable gap. An open row can
			// still be retried in full the next time it grows.
			return err
		}
	}
	return h.reclaimPages(ctx)
}

func (h *idleHistory) persist(ctx context.Context, rows []idleStored, allow uint64) error {
	if !h.loaded {
		if err := h.db.QueryRowContext(ctx, "SELECT COALESCE(SUM(bytes),0) FROM host_idle_intervals").Scan(&h.retained); err != nil {
			return err
		}
		h.loaded = true
	}
	if allow == 0 && h.retained == 0 {
		return nil
	}
	// Build and encode before acquiring SQLite's writer. Neither this write
	// nor any projection reads or takes the queue mutex.
	type write struct {
		Key, Kind, Class, State string
		Reason                  AdmissionPredicate
		Start, End              int64
		Bytes                   uint64
		Data                    json.RawMessage
	}
	writes := make([]write, 0, len(rows))
	var incoming uint64
	for _, r := range rows {
		if r.size() > allow {
			continue
		}
		writes = append(writes, write{r.series.kind + r.series.key, r.series.kind, r.evidence.Class, r.evidence.State, r.evidence.Reason, r.start, r.end, r.size(), r.data})
		incoming += r.size()
	}
	if len(writes) == 0 && h.retained <= allow {
		return nil
	}
	data, err := json.Marshal(writes)
	if err != nil {
		return err
	}
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	retained := h.retained
	if len(writes) > 0 {
		// Continuing intervals already own a row; charge only new bytes.
		var existing uint64
		err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(i.bytes),0)
FROM json_each(?) j JOIN host_idle_intervals i
  ON i.host=CASE WHEN j.value->>'Kind'='' THEN j.value->>'Key' ELSE CAST(j.value->>'Key' AS BLOB) END
  AND i.start=j.value->>'Start'`, data).Scan(&existing)
		if err != nil {
			return err
		}
		retained += incoming - min(incoming, existing)
		_, err = tx.ExecContext(ctx, `INSERT INTO host_idle_intervals(host,start,end,class,state,reason,bytes,data)
SELECT CAST(value->>'Key' AS BLOB),
  value->>'Start',value->>'End',value->>'Class',value->>'State',value->>'Reason',value->>'Bytes',value->'Data'
FROM json_each(?) WHERE true
ON CONFLICT(host,start) DO UPDATE SET end=MAX(end,excluded.end)`, data)
		if err != nil {
			return err
		}
	}

	prune := retained > allow
	if prune {
		rows, err := tx.QueryContext(ctx, "SELECT end,bytes FROM host_idle_intervals ORDER BY end")
		if err != nil {
			return err
		}
		var end int64
		for rows.Next() {
			var stop int64
			var size uint64
			if err := rows.Scan(&stop, &size); err != nil {
				rows.Close()
				return err
			}
			if retained <= allow && stop != end {
				break
			}
			retained -= min(retained, size)
			end = stop
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		if _, err := tx.ExecContext(ctx, "DELETE FROM host_idle_intervals WHERE end<=?", end); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	h.retained = retained
	h.reclaim = h.reclaim || prune && h.incremental
	return nil
}

func (h *idleHistory) reclaimPages(ctx context.Context) error {
	if !h.reclaim {
		return nil
	}
	// Release at most 256 pages (1 MiB at the default page size) in one
	// transaction. SQLite does one unit of work per returned row, so drain
	// the result before trying to truncate the WAL.
	const batch = 256
	rows, err := h.db.QueryContext(ctx, fmt.Sprintf("PRAGMA incremental_vacuum(%d)", batch))
	if err != nil {
		return err
	}
	count := 0
	for rows.Next() {
		count++
	}
	if err = rows.Err(); err != nil {
		return err
	}
	var busy, frames, checkpointed int
	err = h.db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &checkpointed)
	if err == nil {
		h.reclaim = count == batch || busy != 0
	}
	return err
}

type IdleHistoryStorage struct {
	PhysicalBytes uint64 `json:"physical_bytes"`
	FreePages     uint64 `json:"free_pages"`
	FreePageBytes uint64 `json:"free_page_bytes"`
	WALBytes      uint64 `json:"wal_bytes"`
}

func (q *Queue) readStorageStatus(ctx context.Context, out *Snapshot, files fileStoreObservation) {
	out.FileStore = files.status(ctx)
	h := &q.idleHistory
	if h.db == nil {
		return
	}
	var storage IdleHistoryStorage
	var pageBytes uint64
	if h.db.QueryRowContext(ctx, `SELECT freelist_count, page_size
FROM pragma_freelist_count(), pragma_page_size()`).Scan(&storage.FreePages, &pageBytes) != nil {
		return
	}
	storage.FreePageBytes = storage.FreePages * pageBytes
	file, err := os.Stat(h.path)
	if err != nil {
		return
	}
	storage.PhysicalBytes = uint64(file.Size())
	if wal, err := os.Stat(h.path + "-wal"); err == nil {
		storage.WALBytes = uint64(wal.Size())
	} else if !os.IsNotExist(err) {
		return
	}
	out.IdleHistoryStorage = &storage
}

func (q *Queue) readIdleStatus(ctx context.Context, options *statusOptions, now time.Time) (*IdleReport, error) {
	since := options.idleSince
	if since.IsZero() {
		since = now.Add(-idleReportWindow)
	}
	slots, err := q.slotReport(ctx, since, now, options.idleIntervals)
	if err != nil {
		return nil, err
	}
	return &IdleReport{Since: since, Through: now, Slots: slots}, nil
}
