package paged

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/url"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

// Freeze the database-file sync of a real passive checkpoint after it has
// backfilled the WAL. A check-in's private step, durable publication and
// reply read must all finish before this sync is released.
func TestWALCheckpointSyncDoesNotHoldDecisionWriter(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	stopBackgroundCheckpoint(t, s)
	if got := scalar(t, s, "PRAGMA wal_autocheckpoint"); got != 0 {
		t.Fatalf("writer auto-checkpoint threshold = %d", got)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := s.PrepareIndex(ctx); err != nil {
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
	block := &blockedSync{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(block.release) })
	checkpointSync.Store(block)
	defer checkpointSync.Store(nil)
	stop := startWALCheckpoints(dsn.String())
	defer func() {
		release()
		if err := stop(); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-block.entered:
	case <-ctx.Done():
		t.Fatal("passive checkpoint did not enter database sync")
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

// Tests inspecting the WAL with a manual checkpoint own backfill for the
// duration of the test. Otherwise they can race the background owner.
func stopBackgroundCheckpoint(t *testing.T, s *Store) {
	t.Helper()
	if err := s.stopWAL(); err != nil {
		t.Fatal(err)
	}
	s.stopWAL = nil
}

const blockingSyncVFSName = "mycelium-test-block-checkpoint-sync"

type blockedSync struct {
	entered, release chan struct{}
}

var (
	checkpointSync atomic.Pointer[blockedSync]
	blockingVFS    sqlite3.Tsqlite3_vfs
	blockingIO     sqlite3.Tsqlite3_io_methods
	blockingOnce   sync.Once
	nativeOpen     uintptr
	nativeSync     uintptr
)

// Clone the native VFS and intercept xSync on its database file only.
// WAL operations and SQLite's shared-memory locking stay native.
var registerBlockingSyncVFS = sync.OnceValue(func() error {
	tls := libc.NewTLS()
	defer tls.Close()
	ptr := uintptr(unsafe.Pointer(&blockingVFS))
	libc.Xmemcpy(tls, ptr, sqlite3.Xsqlite3_vfs_find(tls, 0), libc.Tsize_t(unsafe.Sizeof(blockingVFS)))
	name, err := libc.CString(blockingSyncVFSName)
	if err != nil {
		return err
	}
	blockingVFS.FpNext, blockingVFS.FzName = 0, name
	nativeOpen = blockingVFS.FxOpen
	open := blockingOpen
	blockingVFS.FxOpen = *(*uintptr)(unsafe.Pointer(&open))
	if rc := sqlite3.Xsqlite3_vfs_register(tls, ptr, 0); rc != sqlite3.SQLITE_OK {
		return fmt.Errorf("register blocking SQLite VFS: %d", rc)
	}
	return nil
})

func blockingOpen(tls *libc.TLS, vfs, path, file uintptr, flags int32, out uintptr) int32 {
	open := *(*func(*libc.TLS, uintptr, uintptr, uintptr, int32, uintptr) int32)(unsafe.Pointer(&struct{ uintptr }{nativeOpen}))
	rc := open(tls, vfs, path, file, flags, out)
	if rc == sqlite3.SQLITE_OK && flags&sqlite3.SQLITE_OPEN_MAIN_DB != 0 {
		blockingOnce.Do(func() { copyBlockingMethods(tls, file) })
		installBlockingMethods(tls, file)
	}
	return rc
}

// The ccgo VFS passes native file handles as uintptr values.
//
//go:nocheckptr
func copyBlockingMethods(tls *libc.TLS, file uintptr) {
	var handle sqlite3.Tsqlite3_file
	libc.Xmemcpy(tls, uintptr(unsafe.Pointer(&handle)), file, libc.Tsize_t(unsafe.Sizeof(handle)))
	libc.Xmemcpy(tls, uintptr(unsafe.Pointer(&blockingIO)), handle.FpMethods, libc.Tsize_t(unsafe.Sizeof(blockingIO)))
	nativeSync = blockingIO.FxSync
	syncFile := blockingSync
	blockingIO.FxSync = *(*uintptr)(unsafe.Pointer(&syncFile))
}

//go:nocheckptr
func installBlockingMethods(tls *libc.TLS, file uintptr) {
	handle := sqlite3.Tsqlite3_file{FpMethods: uintptr(unsafe.Pointer(&blockingIO))}
	libc.Xmemcpy(tls, file, uintptr(unsafe.Pointer(&handle)), libc.Tsize_t(unsafe.Sizeof(handle)))
}

func blockingSync(tls *libc.TLS, file uintptr, flags int32) int32 {
	if b := checkpointSync.Swap(nil); b != nil {
		close(b.entered)
		<-b.release
	}
	syncFile := *(*func(*libc.TLS, uintptr, int32) int32)(unsafe.Pointer(&struct{ uintptr }{nativeSync}))
	return syncFile(tls, file, flags)
}
