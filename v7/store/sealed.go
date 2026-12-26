package store

import (
	"encoding/binary"
	"errors"
	"net/url"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

// A sealed database has a VFS of its own, which is SQLite's with the pages
// encrypted on their way to the disk (https://www.sqlite.org/vfs.html). It only
// opens a database and its WAL, so that nothing else SQLite might write, such
// as a rollback journal or a file to sort in, can reach the disk readable. The
// WAL's own headers and its index hold no more than page numbers, sizes and
// checksums, and stay as they are.
//
// These begin with what SQLite reads, and are in SQLite's memory. Its Go
// translation couldn't follow addresses in Go's.
type sealedVFS struct {
	sqlite3.Tsqlite3_vfs
	real uintptr
	seal *Seal // which kept has too, for the garbage collector
}

type sealedMethods struct {
	sqlite3.Tsqlite3_io_methods
	real uintptr
	seal *Seal
	wal  bool
}

// SQLite's own methods differ by file system.
type sealedKind struct {
	wal  bool
	real uintptr
}

var (
	kept    []*Seal
	ownFile string // SQLite's own VFS, once there is another
)

// Readable names a file for VACUUM INTO that anyone can read, though the
// database it is made from may be sealed.
func Readable(path string) (string, error) {
	name, err := sqlitePath(path)
	u := url.URL{Scheme: "file", Path: name}
	sealsMu.Lock()
	defer sealsMu.Unlock()
	if ownFile != "" {
		u.RawQuery = "vfs=" + ownFile
	}
	return u.String(), err
}

// inSQLite puts v in SQLite's memory for good, or returns 0.
func inSQLite[T any](tls *libc.TLS, v T) uintptr {
	n := int(unsafe.Sizeof(v))
	p := sqlite3.Xsqlite3_malloc(tls, int32(n))
	if p != 0 {
		clear(bytesAt(p, n))
		*at[T](p) = v
	}
	return p
}

func at[T any](p uintptr) *T { return *(**T)(unsafe.Pointer(&p)) }

// SQLite's Go translation calls functions by such an address, and keeps the
// function's own in it.
func callable[F any](f F) uintptr     { return *(*uintptr)(unsafe.Pointer(&f)) }
func function[F any](p uintptr) F     { return *(*F)(unsafe.Pointer(&p)) }
func bytesAt(p uintptr, n int) []byte { return unsafe.Slice(at[byte](p), n) }

type (
	openFunc = func(tls *libc.TLS, vfs, name, file uintptr, flags int32, out uintptr) int32
	ioFunc   = func(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32
)

var (
	openSealed  openFunc = sealedOpen
	readSealed  ioFunc   = sealedRead
	writeSealed ioFunc   = sealedWrite
)

// register makes the VFS. The caller holds sealsMu.
func (s *Seal) register() error {
	tls := libc.NewTLS()
	defer tls.Close()
	real := sqlite3.Xsqlite3_vfs_find(tls, 0)
	if real == 0 {
		return errors.New("store: SQLite has no file access")
	}
	s.vfs = "mycelium-" + s.ID()
	name, err := libc.CString(s.vfs)
	if err != nil {
		return err
	}
	v := sealedVFS{*at[sqlite3.Tsqlite3_vfs](real), real, s}
	v.FpNext, v.FzName, v.FxOpen = 0, name, callable(openSealed)
	if p := inSQLite(tls, v); p == 0 || sqlite3.Xsqlite3_vfs_register(tls, p, 0) != sqlite3.SQLITE_OK {
		return errors.New("store: SQLite can't be given encrypted files")
	}
	kept, ownFile = append(kept, s), libc.GoString(at[sqlite3.Tsqlite3_vfs](real).FzName)
	return nil
}

func sealedOpen(tls *libc.TLS, vfs, name, file uintptr, flags int32, out uintptr) int32 {
	v := at[sealedVFS](vfs)
	methods := at[uintptr](file)
	*methods = 0
	wal := flags&sqlite3.SQLITE_OPEN_WAL != 0
	if !wal && flags&sqlite3.SQLITE_OPEN_MAIN_DB == 0 {
		return sqlite3.SQLITE_CANTOPEN
	}
	rc := function[openFunc](at[sqlite3.Tsqlite3_vfs](v.real).FxOpen)(tls, vfs, name, file, flags, out)
	if *methods == 0 {
		return rc
	}
	kind := sealedKind{wal, *methods}
	sealsMu.Lock()
	defer sealsMu.Unlock()
	if v.seal.files[kind] == 0 {
		m := sealedMethods{*at[sqlite3.Tsqlite3_io_methods](*methods), *methods, v.seal, wal}
		m.FiVersion = min(m.FiVersion, 2) // the third could map the file into memory, past these
		m.FxRead, m.FxWrite = callable(readSealed), callable(writeSealed)
		if v.seal.files[kind] = inSQLite(tls, m); v.seal.files[kind] == 0 {
			function[func(*libc.TLS, uintptr) int32](m.FxClose)(tls, file)
			*methods = 0
			return sqlite3.SQLITE_NOMEM
		}
	}
	*methods = v.seal.files[kind]
	return rc
}

const (
	walHead   = 32
	frameHead = 24
)

func (m *sealedMethods) read(tls *libc.TLS, file, buf uintptr, n int, off int64) int32 {
	return function[ioFunc](at[sqlite3.Tsqlite3_io_methods](m.real).FxRead)(tls, file, buf, int32(n), off)
}

// frame is where in the WAL a piece lies: in the frame that begins at start.
func frame(off int64) (start int64, in int) {
	in = int((off - walHead) % (frameHead + sealedPage))
	return off - int64(in), in
}

// framed reads which page a frame has.
func (m *sealedMethods) framed(tls *libc.TLS, file uintptr, start int64) (uint32, int32) {
	no := tls.Alloc(8)
	defer tls.Free(8)
	rc := m.read(tls, file, no, 4, start)
	return binary.BigEndian.Uint32(bytesAt(no, 4)), rc
}

func sealedRead(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32 {
	m, size := at[sealedMethods](*at[uintptr](file)), int(n)
	if m.wal {
		start, in := frame(off)
		if off < walHead || in+size <= frameHead {
			return m.read(tls, file, buf, size, off)
		}
		if in != 0 && in != frameHead || in+size != frameHead+sealedPage {
			return sqlite3.SQLITE_IOERR_READ
		}
		rc := m.read(tls, file, buf, size, off)
		if rc != sqlite3.SQLITE_OK {
			return rc
		}
		got := bytesAt(buf, size)
		if in == 0 {
			m.seal.open(binary.BigEndian.Uint32(got), got[frameHead:])
			return rc
		}
		no, rc := m.framed(tls, file, start)
		if rc == sqlite3.SQLITE_OK {
			m.seal.open(no, got)
		}
		return rc
	}
	no, in := uint32(off/sealedPage)+1, int(off%sealedPage)
	if size == sealedPage && in == 0 {
		rc := m.read(tls, file, buf, size, off)
		if rc == sqlite3.SQLITE_OK {
			m.seal.open(no, bytesAt(buf, size))
		}
		return rc
	}
	if in+size > sealedPage {
		return sqlite3.SQLITE_IOERR_READ
	}
	page := tls.Alloc(sealedPage)
	defer tls.Free(sealedPage)
	rc := m.read(tls, file, page, sealedPage, off-int64(in))
	whole := bytesAt(page, sealedPage)
	if rc == sqlite3.SQLITE_OK {
		m.seal.open(no, whole)
	}
	copy(bytesAt(buf, size), whole[in:])
	return rc
}

func sealedWrite(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32 {
	m, size := at[sealedMethods](*at[uintptr](file)), int(n)
	write := function[ioFunc](at[sqlite3.Tsqlite3_io_methods](m.real).FxWrite)
	no, in := uint32(off/sealedPage)+1, int(off%sealedPage)
	if m.wal {
		var start int64
		if start, in = frame(off); off < walHead || in+size <= frameHead {
			return write(tls, file, buf, n, off)
		}
		in -= frameHead
		if in == 0 {
			var rc int32
			if no, rc = m.framed(tls, file, start); rc != sqlite3.SQLITE_OK {
				return rc
			}
		}
	}
	if in != 0 || size != sealedPage {
		return sqlite3.SQLITE_IOERR_WRITE
	}
	page := tls.Alloc(sealedPage)
	defer tls.Free(sealedPage)
	sealed := bytesAt(page, sealedPage)
	copy(sealed, bytesAt(buf, size))
	m.seal.seal(no, sealed)
	return write(tls, file, page, n, off)
}
