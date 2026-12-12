package store

import (
	"errors"
	"fmt"
	"sync"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

// SQLite's Unix xFullPathname expands /proc/self/fd/N back into a mutable
// path. Keep the kernel's descriptor path intact for the database and all
// of its sidecars. The other VFS operations (including locks) stay native.
func (f *seedFile) location(name string) (string, string, error) {
	if err := registerSeedVFS(); err != nil {
		return "", "", err
	}
	return fmt.Sprintf("/proc/self/fd/%d/%s", f.dir.Fd(), name), "vfs=" + seedVFSName + "&_pragma=temp_store(MEMORY)&", nil
}

const seedVFSName = "unix-mycelium-seed"

// SQLite retains the registration and its name for the process lifetime.
var seedVFS sqlite3.Tsqlite3_vfs

var registerSeedVFS = sync.OnceValue(func() error {
	tls := libc.NewTLS()
	defer tls.Close()
	native := sqlite3.Xsqlite3_vfs_find(tls, 0)
	if native == 0 {
		return errors.New("store: SQLite default VFS unavailable")
	}
	ptr := uintptr(unsafe.Pointer(&seedVFS))
	libc.Xmemcpy(tls, ptr, native, libc.Tsize_t(unsafe.Sizeof(seedVFS)))
	name, err := libc.CString(seedVFSName)
	if err != nil {
		return err
	}
	seedVFS.FzName = name
	seedVFS.FpNext = 0
	// Match modernc.org/sqlite's cFuncPointer ABI. Only a declared
	// function with no captured state can be used as a C callback.
	fullPath := seedFullPath
	seedVFS.FxFullPathname = *(*uintptr)(unsafe.Pointer(&fullPath))
	if rc := sqlite3.Xsqlite3_vfs_register(tls, ptr, 0); rc != sqlite3.SQLITE_OK {
		return fmt.Errorf("store: register seed VFS: SQLite %d", rc)
	}
	return nil
})

func seedFullPath(tls *libc.TLS, _ uintptr, path uintptr, capacity int32, out uintptr) int32 {
	n := libc.Xstrlen(tls, path)
	if capacity <= 0 || n >= libc.Tsize_t(capacity) {
		return sqlite3.SQLITE_CANTOPEN
	}
	libc.Xmemcpy(tls, out, path, n+1)
	return sqlite3.SQLITE_OK
}
