package myce

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"time"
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
	path, err := filepath.Abs(path)
	if err != nil {
		log.Printf("host idle evidence storage unavailable: %v", err)
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		log.Printf("host idle evidence storage unavailable: %v", err)
		return
	}
	err = f.Close()
	if err != nil {
		log.Printf("host idle evidence storage unavailable: %v", err)
		return
	}
	location := url.URL{Scheme: "file", Path: path, RawQuery: "_pragma=synchronous(NORMAL)"}
	db, err := sql.Open("sqlite", location.String())
	if err == nil {
		db.SetMaxOpenConns(2) // One retention writer and one concurrent WAL reader.
		_, err = db.Exec("PRAGMA journal_mode=WAL;" + idleSchema)
	}
	if err != nil {
		if db != nil {
			_ = db.Close()
		}
		log.Printf("host idle evidence storage unavailable: %v", err)
		return
	}
	q.idleHistory.db = db
}

type idleStored struct {
	series     idleSeries
	start, end int64
	evidence   HostIdleEvidence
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
	return nil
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

	if retained > allow {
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
	return nil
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
