package store

import (
	"bytes"
	"errors"
	"sync"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

// Only the disposable backup destination uses this VFS. SQLite still builds
// a complete database through its online backup API, but identical writes to
// a previous stage leave the local file clean.
type backupVFS struct {
	sqlite3.Tsqlite3_vfs
	base uintptr
}

type backupMethods struct {
	sqlite3.Tsqlite3_io_methods
	base uintptr
}

var backupMethodsByFile = struct {
	sync.Mutex
	methods map[uintptr]uintptr
}{methods: map[uintptr]uintptr{}}

var (
	openBackupVFS  openFunc = backupOpen
	writeBackupVFS ioFunc   = backupWrite
)

var backupVFSName = sync.OnceValues(func() (string, error) {
	tls := libc.NewTLS()
	defer tls.Close()
	original := sqlite3.Xsqlite3_vfs_find(tls, 0)
	if original == 0 {
		return "", errors.New("store: SQLite has no file access for backup")
	}
	const name = "mycelium-backup"
	cname, err := libc.CString(name)
	if err != nil {
		return "", err
	}
	vfs := backupVFS{*at[sqlite3.Tsqlite3_vfs](original), original}
	vfs.FpNext, vfs.FzName, vfs.FxOpen = 0, cname, callable(openBackupVFS)
	p := inSQLite(tls, vfs)
	if p == 0 || sqlite3.Xsqlite3_vfs_register(tls, p, 0) != sqlite3.SQLITE_OK {
		libc.Xfree(tls, cname)
		libc.Xfree(tls, p)
		return "", errors.New("store: SQLite can't compare backup writes")
	}
	return name, nil
})

func backupOpen(tls *libc.TLS, vfs, name, file uintptr, flags int32, out uintptr) int32 {
	base := at[backupVFS](vfs).base
	rc := function[openFunc](at[sqlite3.Tsqlite3_vfs](base).FxOpen)(tls, base, name, file, flags, out)
	methods := at[uintptr](file)
	if rc != sqlite3.SQLITE_OK || *methods == 0 || flags&sqlite3.SQLITE_OPEN_MAIN_DB == 0 {
		return rc
	}
	backupMethodsByFile.Lock()
	defer backupMethodsByFile.Unlock()
	if backupMethodsByFile.methods[*methods] == 0 {
		m := backupMethods{*at[sqlite3.Tsqlite3_io_methods](*methods), *methods}
		m.FxWrite = callable(writeBackupVFS)
		wrapped := inSQLite(tls, m)
		if wrapped == 0 {
			function[func(*libc.TLS, uintptr) int32](m.FxClose)(tls, file)
			*methods = 0
			return sqlite3.SQLITE_NOMEM
		}
		backupMethodsByFile.methods[*methods] = wrapped
	}
	*methods = backupMethodsByFile.methods[*methods]
	return rc
}

func backupWrite(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32 {
	base := at[sqlite3.Tsqlite3_io_methods](at[backupMethods](*at[uintptr](file)).base)
	existing := tls.Alloc(int(n))
	defer tls.Free(int(n))
	rc := function[ioFunc](base.FxRead)(tls, file, existing, n, off)
	if rc == sqlite3.SQLITE_OK && bytes.Equal(bytesAt(existing, int(n)), bytesAt(buf, int(n))) {
		return sqlite3.SQLITE_OK
	}
	if rc != sqlite3.SQLITE_OK && rc != sqlite3.SQLITE_IOERR_SHORT_READ {
		return rc
	}
	return function[ioFunc](base.FxWrite)(tls, file, buf, n, off)
}
