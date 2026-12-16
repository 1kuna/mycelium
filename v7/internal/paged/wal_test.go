package paged

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"mycelium/v7/internal/quietsql"

	"modernc.org/libc"
	sqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// Check-in's private step, durable publication and reply read must finish
// while either file sync of a real passive checkpoint is still blocked.
func TestWALCheckpointSyncDoesNotHoldDecisionWriter(t *testing.T) {
	t.Run("database", func(t *testing.T) { checkpointSyncDoesNotHoldWriter(t, false) })
	t.Run("wal", func(t *testing.T) { checkpointSyncDoesNotHoldWriter(t, true) })
}

func checkpointSyncDoesNotHoldWriter(t *testing.T, wal bool) {
	dir := t.TempDir()
	s := open(t, dir)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := s.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.StartServing(ctx); err != nil {
		t.Fatal(err)
	}
	stopTestCheckpoint(t, s)
	if got := scalar(t, s, "PRAGMA wal_autocheckpoint"); got != 0 {
		t.Fatalf("serving writer auto-checkpoint threshold = %d", got)
	}
	if _, err := s.db.Exec("CREATE TABLE checkpoint_fixture(n)"); err != nil {
		t.Fatal(err)
	}
	if err := registerBlockingSyncVFS(); err != nil {
		t.Fatal(err)
	}
	path := filepath.ToSlash(filepath.Join(dir, "projection.db"))
	if filepath.VolumeName(dir) != "" {
		path = "/" + path
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: walCheckpointQuery + "&vfs=" + blockingSyncVFSName}
	block := &blockedSync{wal: wal, entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(block.release) })
	checkpointSync.Store(block)
	defer checkpointSync.Store(nil)
	stop := s.wal.start(dsn.String())
	defer func() {
		release()
		if err := stop(); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-block.entered:
	case <-ctx.Done():
		t.Fatal("passive checkpoint did not enter the selected sync")
	}

	key := Key{Space: Worker, Owner: 1}
	binding := Binding{Base: s.Current(), Next: Position{1, 1, 1}, Command: sha256.Sum256([]byte("round"))}
	committed := make(chan error, 1)
	go func() {
		for {
			seal, done, err := s.AdvanceIndexed(ctx, binding, 0, func(b *Batch, _ *Cursor) (bool, error) {
				return true, put(b, key, "round")
			})
			if err != nil {
				committed <- err
				return
			}
			if done {
				committed <- s.Publish(ctx, binding, seal)
				return
			}
		}
	}()
	select {
	case err := <-committed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		release()
		<-committed
		t.Fatal("decision did not commit while checkpoint sync was blocked")
	}
	if err := s.ReadWorker(ctx, func(v *View) error {
		if v.Root().Position != binding.Next {
			return ErrBase
		}
		record, err := v.Seek(key)
		if err == nil && record.Key != key {
			return ErrMissing
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func stopTestCheckpoint(t *testing.T, s *Store) {
	t.Helper()
	if err := s.stopWAL(); err != nil {
		t.Fatal(err)
	}
	s.stopWAL = nil
}

func TestWALPressureWaitsForReaderAndResets(t *testing.T) {
	s := open(t, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := s.StartServing(ctx); err != nil {
		t.Fatal(err)
	}
	stopTestCheckpoint(t, s)
	if _, err := s.db.Exec("CREATE TABLE pressure_fixture(body BLOB)"); err != nil {
		t.Fatal(err)
	}
	tx, err := s.cold.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var count int
	if err := tx.QueryRow("SELECT count(*) FROM pressure_fixture").Scan(&count); err != nil {
		t.Fatal(err)
	}
	// Generate committed frames beyond the reader's end mark.
	for walSize(t, s) < walYieldBytes {
		if _, err := s.db.Exec("INSERT INTO pressure_fixture VALUES(zeroblob(524288))"); err != nil {
			t.Fatal(err)
		}
	}
	size := walSize(t, s)
	done := make(chan error, 1)
	go func() { done <- s.Probe(ctx) }()
	select {
	case <-s.wal.wake:
	case err := <-done:
		t.Fatalf("writer completed before yielding: %v", err)
	case <-ctx.Done():
		t.Fatal("writer did not yield")
	}
	// A real checkpoint against the pinned snapshot cannot reset the WAL.
	dsn := s.writerURL
	dsn.RawQuery = walCheckpointQuery
	checkpointer := quietsql.Open(dsn.String())
	defer checkpointer.Close()
	var busy, frames, copied int
	if err := checkpointer.QueryRow("PRAGMA main.wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &copied); err != nil || busy != 1 {
		t.Fatalf("pinned checkpoint: busy=%d frames=%d copied=%d err=%v", busy, frames, copied, err)
	}
	select {
	case err := <-done:
		t.Fatalf("writer completed with reader pinned: %v", err)
	default:
	}
	if got := walSize(t, s); got != size || got > walReserve {
		t.Fatalf("WAL grew while paused: before=%d after=%d", size, got)
	}
	s.stopWAL = s.wal.start(dsn.String())
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("writer did not resume after reader released")
	}
	if got := walSize(t, s); got >= walYieldBytes {
		t.Fatalf("WAL did not reset: %d bytes", got)
	}
}

func TestServingWALHardLimitRollsBack(t *testing.T) {
	s := open(t, t.TempDir())
	ctx := t.Context()
	if err := s.StartServing(ctx); err != nil {
		t.Fatal(err)
	}
	stopTestCheckpoint(t, s)
	if _, err := s.db.Exec("CREATE TABLE oversized_fixture(body BLOB)"); err != nil {
		t.Fatal(err)
	}
	_, err := s.db.Exec("INSERT INTO oversized_fixture VALUES(zeroblob(?))", 2*walReserve)
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) || sqliteErr.Code() != sqlite3.SQLITE_FULL {
		t.Fatalf("oversized transaction: %v", err)
	}
	if got := scalar(t, s, "SELECT count(*) FROM oversized_fixture"); got != 0 {
		t.Fatalf("failed transaction published %d rows", got)
	}
	if got := walSize(t, s); got > walReserve {
		t.Fatalf("WAL exceeded reserve: %d bytes", got)
	}
	dsn := s.writerURL
	dsn.RawQuery = walCheckpointQuery
	s.stopWAL = s.wal.start(dsn.String())
	if err := s.Probe(ctx); err != nil {
		t.Fatal(err)
	}
}

func walSize(t *testing.T, s *Store) int64 {
	t.Helper()
	info, err := os.Stat(s.wal.path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

const blockingSyncVFSName = "mycelium-test-block-checkpoint-sync"

type blockedSync struct {
	wal              bool
	entered, release chan struct{}
}

type syncMethods struct {
	once       sync.Once
	io         sqlite3.Tsqlite3_io_methods
	nativeSync uintptr
}

var (
	checkpointSync                      atomic.Pointer[blockedSync]
	blockingVFS                         sqlite3.Tsqlite3_vfs
	databaseSyncMethods, walSyncMethods syncMethods
	nativeOpen                          uintptr
)

// Only the checkpoint connection uses this VFS. Shared-memory locks and
// the serving writer's own syncs remain native.
var registerBlockingSyncVFS = sync.OnceValue(func() error {
	open := blockingOpen
	return registerWALVFS(&blockingVFS, blockingSyncVFSName, *(*uintptr)(unsafe.Pointer(&open)), &nativeOpen)
})

func blockingOpen(tls *libc.TLS, vfs, path, file uintptr, flags int32, out uintptr) int32 {
	rc := nativeVFSOpen(nativeOpen, tls, vfs, path, file, flags, out)
	if rc != sqlite3.SQLITE_OK {
		return rc
	}
	switch {
	case flags&sqlite3.SQLITE_OPEN_MAIN_DB != 0:
		databaseSyncMethods.install(tls, file, blockingDatabaseSync)
	case flags&sqlite3.SQLITE_OPEN_WAL != 0:
		walSyncMethods.install(tls, file, blockingWALSync)
	}
	return rc
}

func (s *syncMethods) install(tls *libc.TLS, file uintptr, syncFile func(*libc.TLS, uintptr, int32) int32) {
	s.once.Do(func() {
		copyWALMethods(tls, file, &s.io)
		s.nativeSync = s.io.FxSync
		s.io.FxSync = *(*uintptr)(unsafe.Pointer(&syncFile))
	})
	setWALMethods(tls, file, &s.io)
}

func blockingDatabaseSync(tls *libc.TLS, file uintptr, flags int32) int32 {
	return blockingSync(tls, file, flags, false, databaseSyncMethods.nativeSync)
}

func blockingWALSync(tls *libc.TLS, file uintptr, flags int32) int32 {
	return blockingSync(tls, file, flags, true, walSyncMethods.nativeSync)
}

func blockingSync(tls *libc.TLS, file uintptr, flags int32, wal bool, native uintptr) int32 {
	if b := checkpointSync.Load(); b != nil && b.wal == wal && checkpointSync.CompareAndSwap(b, nil) {
		close(b.entered)
		<-b.release
	}
	syncFile := *(*func(*libc.TLS, uintptr, int32) int32)(unsafe.Pointer(&struct{ uintptr }{native}))
	return syncFile(tls, file, flags)
}
