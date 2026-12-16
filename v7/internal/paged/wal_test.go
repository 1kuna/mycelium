package paged

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"mycelium/v7/internal/quietsql"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

// Check-in's private step, durable publication and reply read must finish
// while either file sync of a real passive checkpoint is still blocked.
func TestWALCheckpointSyncDoesNotHoldDecisionWriter(t *testing.T) {
	t.Run("database", func(t *testing.T) { checkpointSyncDoesNotHoldWriter(t, false) })
	t.Run("wal", func(t *testing.T) { checkpointSyncDoesNotHoldWriter(t, true) })
}

func checkpointSyncDoesNotHoldWriter(t *testing.T, wal bool) {
	s := open(t, t.TempDir())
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
	if _, err := s.db.Exec("CREATE TABLE checkpoint_fixture(n); INSERT INTO checkpoint_fixture VALUES(zeroblob(?))", walPressureBytes); err != nil {
		t.Fatal(err)
	}
	if size, err := s.WALBytes(); err != nil || size < walPressureBytes {
		t.Fatalf("checkpoint fixture did not cross WAL pressure: bytes=%d err=%v", size, err)
	}
	dsn := testWALCheckpointDSN(t, s)
	block := &blockedSync{wal: wal, entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(block.release) })
	checkpointSync.Store(block)
	defer checkpointSync.Store(nil)
	stop := startWALCheckpoints(dsn, s.walPath(), &s.walLag)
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
	committed := make(chan error, 1)
	go func() { committed <- publishWALDecision(ctx, s, key, "round") }()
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
		if v.Root().Position != (Position{1, 1, 1}) {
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

func TestWALCheckpointMeasuresCommitsDuringSync(t *testing.T) {
	s := openServingWALFixture(t)
	db := testWALCheckpointer(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	key := Key{Space: Worker, Owner: 1}
	if _, err := s.db.ExecContext(ctx, "CREATE TABLE checkpoint_fixture(n); INSERT INTO checkpoint_fixture VALUES(zeroblob(?))", walPressureBytes); err != nil {
		t.Fatal(err)
	}
	size, err := s.WALBytes()
	if err != nil || size <= walPressureBytes {
		t.Fatalf("fixture WAL bytes=%d err=%v", size, err)
	}

	block := &blockedSync{wal: true, entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(block.release) })
	checkpointSync.Store(block)
	defer checkpointSync.Store(nil)
	type checkpointResult struct {
		lag        int
		progressed bool
		err        error
	}
	result := make(chan checkpointResult, 1)
	go func() {
		defer close(result)
		lag, progressed, err := checkpointWAL(ctx, db)
		result <- checkpointResult{lag, progressed, err}
	}()
	defer func() {
		release()
		for range result {
		}
	}()
	select {
	case <-block.entered:
	case <-ctx.Done():
		t.Fatal("checkpoint did not reach WAL sync")
	}
	committed := make(chan error, 1)
	go func() { committed <- publishWALDecision(ctx, s, key, "during sync") }()
	select {
	case err := <-committed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		release()
		<-committed
		t.Fatal("decision did not commit with sync held")
	}
	release()
	got := <-result
	if got.err != nil || got.lag == 0 || !got.progressed {
		t.Fatalf("checkpoint missed the advancing WAL tip: %+v", got)
	}
	if lag, progressed, err := checkpointWAL(ctx, db); err != nil || lag != 0 || !progressed {
		t.Fatalf("catch-up pass lag=%d progressed=%t err=%v", lag, progressed, err)
	}

	// The next serving commit should reset the logical WAL while keeping
	// the existing file available for reuse, including above 8 MiB.
	size, err = s.WALBytes()
	if err != nil {
		t.Fatal(err)
	}
	before, _, err := readWALFrames(ctx, db, "PRAGMA main.wal_checkpoint(NOOP)")
	if err != nil {
		t.Fatal(err)
	}
	if err := publishWALDecision(ctx, s, key, "reuse"); err != nil {
		t.Fatal(err)
	}
	after, err := s.WALBytes()
	if err != nil || after != size {
		t.Fatalf("serving commit changed WAL file size from %d to %d: %v", size, after, err)
	}
	frames, _, err := readWALFrames(ctx, db, "PRAGMA main.wal_checkpoint(NOOP)")
	if err != nil || frames.tip <= 0 || frames.tip >= before.tip || frames.backfilled != 0 {
		t.Fatalf("serving commit did not reuse the WAL: %+v err=%v", frames, err)
	}
}

func openServingWALFixture(t *testing.T) *Store {
	t.Helper()
	s := open(t, t.TempDir())
	if err := s.PrepareIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.StartServing(t.Context()); err != nil {
		t.Fatal(err)
	}
	stopTestCheckpoint(t, s)
	return s
}

func testWALCheckpointDSN(t *testing.T, s *Store) string {
	t.Helper()
	if err := registerBlockingSyncVFS(); err != nil {
		t.Fatal(err)
	}
	dsn := s.writerURL
	dsn.RawQuery = walCheckpointQuery + "&vfs=" + blockingSyncVFSName
	return dsn.String()
}

func testWALCheckpointer(t *testing.T, s *Store) *sql.DB {
	t.Helper()
	db := quietsql.Open(testWALCheckpointDSN(t, s))
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func TestWALCheckpointSustainedDecisions(t *testing.T) {
	s := openServingWALFixture(t)
	const interval = 8 * time.Millisecond
	const slowSync = 65 * time.Millisecond
	checkpointWALSyncDelay.Store(int64(slowSync))
	defer checkpointWALSyncDelay.Store(0)
	stop := startWALCheckpoints(testWALCheckpointDSN(t, s), s.walPath(), &s.walLag)
	defer func() {
		if err := stop(); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	key := Key{Space: Worker, Owner: 1}
	body := strings.Repeat("x", 32<<10)
	window := time.Now()
	for i := 1; i <= 300; i++ {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if err := publishWALDecision(ctx, s, key, body); err != nil {
			t.Fatal(err)
		}
		if i%60 == 0 {
			size, err := s.WALBytes()
			if err != nil {
				t.Fatal(err)
			}
			lag := s.WALLagFrames()
			if lag == nil {
				t.Fatal("checkpoint did not report backfill lag")
			}
			t.Logf("%d decisions, last 60 averaged %s: WAL %d bytes, %d frames pending",
				i, (time.Since(window) / 60).Round(time.Microsecond), size, *lag)
			window = time.Now()
		}
	}
}

func stopTestCheckpoint(t *testing.T, s *Store) {
	t.Helper()
	if err := s.stopWAL(); err != nil {
		t.Fatal(err)
	}
	s.stopWAL = nil
}

// A bulk consumer pauses after reading bytes from a real read step. The
// generation must stay readable, but the step's SQLite snapshot must
// already be gone so a passive checkpoint can keep up with new decisions.
func TestPinnedReadStepDoesNotHoldWAL(t *testing.T) {
	s := open(t, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := s.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.StartServing(ctx); err != nil {
		t.Fatal(err)
	}
	stopTestCheckpoint(t, s)
	key := Key{Space: Worker, Owner: 1}
	if err := publishWALDecision(ctx, s, key, "old"); err != nil {
		t.Fatal(err)
	}
	base := s.Current()
	paused := make(chan struct{})
	done := make(chan error, 1)
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer func() {
		release()
		for range done {
		}
	}()
	go func() {
		defer close(done)
		done <- s.Read(ctx, func(v *View) error {
			return v.ReadStep(func(step *View) error {
				var body strings.Builder
				if err := step.Copy(key, &body); err != nil {
					return err
				}
				close(paused)
				select {
				case <-resume:
				case <-ctx.Done():
					return ctx.Err()
				}
				if err := step.Copy(key, &body); err != nil {
					return err
				}
				if step.Root() != base || body.String() != "oldold" {
					return fmt.Errorf("pinned read moved to a new generation")
				}
				return nil
			})
		})
	}()
	select {
	case <-paused:
	case err := <-done:
		t.Fatalf("read step exited before pausing: %v", err)
	case <-ctx.Done():
		t.Fatal("read step did not pause")
	}

	dsn := s.writerURL
	dsn.RawQuery = walCheckpointQuery
	checkpointer := quietsql.Open(dsn.String())
	defer checkpointer.Close()
	payload := strings.Repeat("x", 512<<10)
	var peak int64
	for range 3 {
		// A burst crosses the soft threshold. Checkpoint at a known
		// boundary, then prove the next burst can reuse the same space.
		for range 18 {
			if err := publishWALDecision(ctx, s, key, payload); err != nil {
				t.Fatal(err)
			}
		}
		size, err := s.WALBytes()
		if err != nil {
			t.Fatal(err)
		}
		peak = max(peak, size)
		if size < walPressureBytes || size > walReserve {
			t.Fatalf("unexpected WAL size after writer burst: %d bytes", size)
		}
		var busy, frames, copied int
		err = checkpointer.QueryRowContext(ctx, "PRAGMA main.wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &copied)
		if err != nil || busy != 0 || frames == 0 || copied != frames {
			t.Fatalf("paused read step pinned the WAL: busy=%d frames=%d copied=%d err=%v", busy, frames, copied, err)
		}
	}
	if got := s.Current().Index - base.Index; got != 54 {
		t.Fatalf("committed %d decisions during the paused read", got)
	}
	t.Logf("54 decisions committed with an old generation pinned; WAL peaked at %d bytes", peak)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func publishWALDecision(ctx context.Context, s *Store, key Key, value string) error {
	base := s.Current()
	next := Position{base.Index + 1, 1, base.Sequence + 1}
	binding := Binding{Base: base, Next: next, Command: sha256.Sum256(fmt.Appendf(nil, "round %d", next.Index))}
	for {
		seal, done, err := s.AdvanceIndexed(ctx, binding, 0, func(b *Batch, _ *Cursor) (bool, error) {
			return true, put(b, key, value)
		})
		if err != nil {
			return err
		}
		if done {
			return s.Publish(ctx, binding, seal)
		}
	}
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
	checkpointWALSyncDelay              atomic.Int64
	blockingVFS                         sqlite3.Tsqlite3_vfs
	databaseSyncMethods, walSyncMethods syncMethods
	nativeOpen                          uintptr
)

// Only the checkpoint connection uses this VFS. Shared-memory locks and
// the serving writer's own syncs remain native.
var registerBlockingSyncVFS = sync.OnceValue(func() error {
	tls := libc.NewTLS()
	defer tls.Close()
	ptr := uintptr(unsafe.Pointer(&blockingVFS))
	native := sqlite3.Xsqlite3_vfs_find(tls, 0)
	if native == 0 {
		return fmt.Errorf("paged: SQLite default VFS unavailable")
	}
	libc.Xmemcpy(tls, ptr, native, libc.Tsize_t(unsafe.Sizeof(blockingVFS)))
	name, err := libc.CString(blockingSyncVFSName)
	if err != nil {
		return err
	}
	blockingVFS.FpNext, blockingVFS.FzName = 0, name
	open := blockingOpen
	nativeOpen, blockingVFS.FxOpen = blockingVFS.FxOpen, *(*uintptr)(unsafe.Pointer(&open))
	if rc := sqlite3.Xsqlite3_vfs_register(tls, ptr, 0); rc != sqlite3.SQLITE_OK {
		return fmt.Errorf("register blocking SQLite VFS: %d", rc)
	}
	return nil
})

func blockingOpen(tls *libc.TLS, vfs, path, file uintptr, flags int32, out uintptr) int32 {
	open := *(*func(*libc.TLS, uintptr, uintptr, uintptr, int32, uintptr) int32)(unsafe.Pointer(&struct{ uintptr }{nativeOpen}))
	rc := open(tls, vfs, path, file, flags, out)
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
	if wal {
		if delay := checkpointWALSyncDelay.Load(); delay > 0 {
			time.Sleep(time.Duration(delay))
		}
	}
	syncFile := *(*func(*libc.TLS, uintptr, int32) int32)(unsafe.Pointer(&struct{ uintptr }{native}))
	return syncFile(tls, file, flags)
}

// The ccgo VFS passes native file handles as uintptr values.
//
//go:nocheckptr
func copyWALMethods(tls *libc.TLS, file uintptr, methods *sqlite3.Tsqlite3_io_methods) {
	var handle sqlite3.Tsqlite3_file
	libc.Xmemcpy(tls, uintptr(unsafe.Pointer(&handle)), file, libc.Tsize_t(unsafe.Sizeof(handle)))
	libc.Xmemcpy(tls, uintptr(unsafe.Pointer(methods)), handle.FpMethods, libc.Tsize_t(unsafe.Sizeof(*methods)))
}

//go:nocheckptr
func setWALMethods(tls *libc.TLS, file uintptr, methods *sqlite3.Tsqlite3_io_methods) {
	handle := sqlite3.Tsqlite3_file{FpMethods: uintptr(unsafe.Pointer(methods))}
	libc.Xmemcpy(tls, file, uintptr(unsafe.Pointer(&handle)), libc.Tsize_t(unsafe.Sizeof(handle)))
}
