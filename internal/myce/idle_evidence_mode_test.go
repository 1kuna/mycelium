package myce

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"mycelium/internal/bytestore"
)

func init() { synchronousIdleHistoryDefault = true }

func TestIdleHistoryRetentionReclaimsPages(t *testing.T) {
	const crashPath = "MYCE_TEST_IDLE_REBUILD_CRASH_PATH"
	if path := os.Getenv(crashPath); path != "" {
		workerDiskProbe = func(string) (DiskReading, error) {
			os.Exit(86) // Leave the stage behind, as on abrupt process death.
			return DiskReading{}, nil
		}
		q, err := Open(path, filepath.Join(filepath.Dir(path), "checkpoints"), &fakeClock{})
		if err != nil {
			t.Fatal(err)
		}
		<-q.idleHistory.rebuildDone
		t.Fatal("rebuild exited without reaching the crash point")
	}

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
		q.idleHistory.readMu.RLock()
		defer q.idleHistory.readMu.RUnlock()
		if q.idleHistory.db == nil {
			t.Fatal("idle history did not open")
		}
		return q
	}
	runSQL := func(db *sql.DB, statement string) {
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
	runSQL(h.db, seed)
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
	runSQL(legacy, "PRAGMA page_size=8192; PRAGMA auto_vacuum=NONE; PRAGMA journal_mode=WAL;"+idleSchema+seed)
	// Leave a large live copy and an even larger legacy file with free pages.
	runSQL(legacy, `WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<6144)
INSERT INTO host_idle_intervals SELECT 'bulk', i, 99, 'cpu', 'idle', 'none', 8192, zeroblob(8192) FROM n;
DELETE FROM host_idle_intervals WHERE end=99 AND (host='expired' OR start>2048)`)
	read(legacy, "PRAGMA page_count", &pagesBefore)
	var freePages uint64
	read(legacy, "PRAGMA freelist_count", &freePages)
	if err = legacy.Close(); err != nil {
		t.Fatal(err)
	}
	probe := workerDiskProbe
	defer func() { workerDiskProbe = probe }()
	workerDiskProbe = func(string) (DiskReading, error) {
		const total = 1 << 40
		return DiskReading{TotalBytes: total, FreeBytes: bytestore.DiskFloor(total)}, nil
	}
	q = open()
	<-q.idleHistory.rebuildDone
	runSQL(q.idleHistory.db, "PRAGMA user_version=1") // Write to the WAL without changing the retained rows.
	status, err = q.statusSnapshotOptions(&options)
	if s := status.IdleHistoryStorage; err != nil || s == nil || s.PhysicalBytes != size() ||
		freePages == 0 || s.FreePages != freePages || s.FreePageBytes != freePages*8192 || s.WALBytes == 0 {
		t.Fatalf("legacy idle history storage status = %+v, want %d free 8 KiB pages and a nonempty WAL, err = %v", s, freePages, err)
	}
	if err = q.Close(); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestIdleHistoryRetentionReclaimsPages$")
	child.Env = append(os.Environ(), crashPath+"="+path)
	out, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 86 {
		t.Fatalf("rebuild crash fixture: %v\n%s", err, out)
	}
	if _, err := os.Stat(idlePath + ".rebuild"); err != nil {
		t.Fatalf("crash did not leave an interrupted stage: %v", err)
	}
	bytesBefore = size()
	before, err := os.Stat(idlePath)
	if err != nil {
		t.Fatal(err)
	}
	rebuildDir, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	workerDiskProbe = func(path string) (DiskReading, error) {
		if path == rebuildDir {
			close(entered)
			<-resume
		}
		return probe(path)
	}
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	q = open()
	<-entered
	h = &q.idleHistory
	select {
	case <-h.rebuildDone:
		t.Fatal("queue did not leave the rebuild in progress")
	default:
	}
	request := httptest.NewRequest(http.MethodGet, "/api/status?sections=storage", nil)
	request.Header.Set("Authorization", "Bearer fixture")
	response := httptest.NewRecorder()
	(API{Queue: q, Token: "fixture"}).Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("queue status during rebuild: HTTP %d, %s", response.Code, response.Body)
	}

	var mode int
	var count int
	read(h.db, "PRAGMA auto_vacuum", &mode)
	read(h.db, "SELECT count(*) FROM host_idle_intervals", &count)
	if mode != 0 || count != 2050 {
		t.Fatalf("crash changed the authoritative database: mode=%d, rows=%d", mode, count)
	}

	if complete, err := checkpointIdleRebuild(context.Background(), h.db); err != nil || !complete {
		t.Fatalf("clean WAL reported checkpointed=%t, err=%v", complete, err)
	}

	// Pin a read snapshot across a write. PASSIVE may report success
	// while committed frames still need to be checkpointed.
	h.readMu.RLock()
	reader, err := h.db.Begin()
	if err != nil {
		h.readMu.RUnlock()
		t.Fatal(err)
	}
	releaseReader := func() {
		if reader != nil {
			_ = reader.Rollback()
			reader = nil
			h.readMu.RUnlock()
		}
	}
	defer releaseReader()
	if err := reader.QueryRow("SELECT count(*) FROM host_idle_intervals").Scan(&count); err != nil {
		t.Fatal(err)
	}

	// The initial copy has pinned its snapshot. Extend an existing BLOB key,
	// insert a new interval, and prune the bulk of the source before resuming.
	h.flushMu.Lock()
	err = h.persist(context.Background(), []idleStored{
		{series: idleSeries{kind: "s", key: "lot"}, start: 2, end: 110, data: []byte("{}")},
		{series: idleSeries{kind: "s", key: "new"}, start: 3, end: 120, data: []byte("{}")},
	}, 4096)
	h.flushMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	read(h.db, retained, &want)
	if complete, err := checkpointIdleRebuild(context.Background(), h.db); err != nil || complete {
		t.Fatalf("pinned WAL reported checkpointed=%t, err=%v", complete, err)
	}
	close(resume)
	releaseReader()
	<-h.rebuildDone
	check(h.db, bytesBefore)
	after, err := os.Stat(idlePath)
	if err != nil || os.SameFile(before, after) {
		t.Fatalf("rebuild did not replace the canonical file: %v", err)
	}
	if _, err := os.Stat(idlePath + ".rebuild"); !os.IsNotExist(err) {
		t.Fatalf("stage remains after rebuild: %v", err)
	}
}
