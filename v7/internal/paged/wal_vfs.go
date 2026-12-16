package paged

import (
	"fmt"
	"sync"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

const boundedWALVFSName = "mycelium-bounded-wal"

var (
	boundedWALVFS  sqlite3.Tsqlite3_vfs
	boundedWALIO   sqlite3.Tsqlite3_io_methods
	boundedOnce    sync.Once
	walNativeOpen  uintptr
	walNativeWrite uintptr
)

var registerBoundedWAL = sync.OnceValue(func() error {
	open := boundedWALOpen
	return registerWALVFS(&boundedWALVFS, boundedWALVFSName, *(*uintptr)(unsafe.Pointer(&open)), &walNativeOpen)
})

// Retain SQLite's native I/O and locks. The serving writer needs a hard
// size limit in xWrite because admission alone cannot bound the last
// transaction's frame count. SQLITE_FULL rolls back that transaction.
func boundedWALOpen(tls *libc.TLS, vfs, path, file uintptr, flags int32, out uintptr) int32 {
	rc := nativeVFSOpen(walNativeOpen, tls, vfs, path, file, flags, out)
	if rc == sqlite3.SQLITE_OK && flags&sqlite3.SQLITE_OPEN_WAL != 0 {
		boundedOnce.Do(func() {
			copyWALMethods(tls, file, &boundedWALIO)
			walNativeWrite = boundedWALIO.FxWrite
			write := boundedWALWrite
			boundedWALIO.FxWrite = *(*uintptr)(unsafe.Pointer(&write))
		})
		setWALMethods(tls, file, &boundedWALIO)
	}
	return rc
}

func boundedWALWrite(tls *libc.TLS, file, data uintptr, amount int32, offset int64) int32 {
	if offset > walReserve-int64(amount) {
		return sqlite3.SQLITE_FULL
	}
	write := *(*func(*libc.TLS, uintptr, uintptr, int32, int64) int32)(unsafe.Pointer(&struct{ uintptr }{walNativeWrite}))
	return write(tls, file, data, amount, offset)
}

func registerWALVFS(vfs *sqlite3.Tsqlite3_vfs, name string, open uintptr, nativeOpen *uintptr) error {
	tls := libc.NewTLS()
	defer tls.Close()
	ptr := uintptr(unsafe.Pointer(vfs))
	native := sqlite3.Xsqlite3_vfs_find(tls, 0)
	if native == 0 {
		return fmt.Errorf("paged: SQLite default VFS unavailable")
	}
	libc.Xmemcpy(tls, ptr, native, libc.Tsize_t(unsafe.Sizeof(*vfs)))
	id, err := libc.CString(name)
	if err != nil {
		return err
	}
	vfs.FpNext, vfs.FzName = 0, id
	*nativeOpen, vfs.FxOpen = vfs.FxOpen, open
	if rc := sqlite3.Xsqlite3_vfs_register(tls, ptr, 0); rc != sqlite3.SQLITE_OK {
		return fmt.Errorf("paged: register SQLite VFS %s: %d", name, rc)
	}
	return nil
}

func nativeVFSOpen(open uintptr, tls *libc.TLS, vfs, path, file uintptr, flags int32, out uintptr) int32 {
	call := *(*func(*libc.TLS, uintptr, uintptr, uintptr, int32, uintptr) int32)(unsafe.Pointer(&struct{ uintptr }{open}))
	return call(tls, vfs, path, file, flags, out)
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
