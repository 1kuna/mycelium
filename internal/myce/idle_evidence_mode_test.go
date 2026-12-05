package myce

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"mycelium/internal/jobfiles"
)

func init() { synchronousIdleHistoryDefault = true }

func TestIdleHistoryRetentionReclaimsPages(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "queue.db")
	idlePath := path + ".idle"
	open := func() *Queue {
		t.Helper()
		q, err := Open(path, filepath.Join(root, "checkpoints"), &fakeClock{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = q.Close() })
		if q.idleHistory.db == nil {
			t.Fatal("idle history did not open")
		}
		return q
	}
	exec := func(db *sql.DB, statement string) {
		t.Helper()
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	read := func(db *sql.DB, statement string, value any) {
		t.Helper()
		if err := db.QueryRow(statement).Scan(value); err != nil {
			t.Fatal(err)
		}
	}
	size := func() uint64 {
		t.Helper()
		file, err := os.Stat(idlePath)
		if err != nil {
			t.Fatal(err)
		}
		return uint64(file.Size())
	}
	const seed = `INSERT INTO host_idle_intervals VALUES
('host', 1, 100, 'cpu', 'idle', 'none', 8, x'7b7d'), (x'736c6f74', 2, 101, 'gpu', 'held', 'memory', 8, '{}');
WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<80)
INSERT INTO host_idle_intervals SELECT 'expired', i, 99, 'cpu', 'idle', 'none', 8192, zeroblob(8192) FROM n;
PRAGMA wal_checkpoint(TRUNCATE);`
	const retained = `SELECT group_concat(quote(host)||start||end||class||state||reason||bytes||quote(data))
FROM (SELECT * FROM host_idle_intervals ORDER BY host,start)`
	var pagesBefore int
	var want string
	check := func(db *sql.DB, bytesBefore uint64) {
		t.Helper()
		var mode, pagesAfter int
		var got string
		read(db, "PRAGMA auto_vacuum", &mode)
		read(db, "PRAGMA page_count", &pagesAfter)
		read(db, retained, &got)
		if mode != 2 || pagesAfter >= pagesBefore || size() >= bytesBefore || got != want {
			t.Fatalf("mode=%d, pages %d -> %d, bytes %d -> %d, retained rows identical=%t",
				mode, pagesBefore, pagesAfter, bytesBefore, size(), want == got)
		}
	}

	q := open()
	h := &q.idleHistory
	exec(h.db, seed)
	read(h.db, "PRAGMA page_count", &pagesBefore)
	bytesBefore := size()
	read(h.db, `SELECT group_concat(quote(host)||start||end||class||state||reason||bytes||quote(data))
FROM (SELECT * FROM host_idle_intervals WHERE end>=100 ORDER BY host,start)`, &want)
	h.setBudget(EvidenceRetention{BudgetBytes: 16})
	if err := h.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	check(h.db, bytesBefore)
	options, err := parseStatusOptions(url.Values{"sections": {"storage"}})
	if err != nil {
		t.Fatal(err)
	}
	status, err := q.statusSnapshotOptions(&options)
	if s := status.IdleHistoryStorage; err != nil || s == nil || s.PhysicalBytes != size() || s.FreePages != 0 || s.FreePageBytes != 0 || s.WALBytes != 0 {
		t.Fatalf("idle history storage status = %+v, err = %v", s, err)
	}
	if err = q.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(idlePath); err != nil {
		t.Fatal(err)
	}

	legacy, err := connectIdleDatabase(idlePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = legacy.Close() })
	exec(legacy, "PRAGMA page_size=8192; PRAGMA auto_vacuum=NONE; PRAGMA journal_mode=WAL;"+idleSchema+seed)
	exec(legacy, "DELETE FROM host_idle_intervals WHERE end=99")
	read(legacy, "PRAGMA page_count", &pagesBefore)
	var freePages uint64
	read(legacy, "PRAGMA freelist_count", &freePages)
	if err = legacy.Close(); err != nil {
		t.Fatal(err)
	}
	probe := workerDiskProbe
	t.Cleanup(func() { workerDiskProbe = probe })
	workerDiskProbe = func(string) (DiskReading, error) {
		const total = 1 << 40
		return DiskReading{TotalBytes: total, FreeBytes: jobfiles.DiskFloor(total)}, nil
	}
	q = open()
	exec(q.idleHistory.db, "PRAGMA user_version=1") // Write to the WAL without changing the retained rows.
	status, err = q.statusSnapshotOptions(&options)
	if s := status.IdleHistoryStorage; err != nil || s == nil || s.PhysicalBytes != size() ||
		freePages == 0 || s.FreePages != freePages || s.FreePageBytes != freePages*8192 || s.WALBytes == 0 {
		t.Fatalf("legacy idle history storage status = %+v, want %d free 8 KiB pages and a nonempty WAL, err = %v", s, freePages, err)
	}
	if err = q.Close(); err != nil {
		t.Fatal(err)
	}
	workerDiskProbe = probe
	bytesBefore = size()
	check(open().idleHistory.db, bytesBefore)
}
