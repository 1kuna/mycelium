package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

// Count actual page accesses, including cache hits. Reading the entire
// overflow chain per chunk can look cheap on a warm filesystem.
func init() {
	tls := libc.NewTLS()
	defer tls.Close()
	register := registerPageCount
	if sqlite3.Xsqlite3_auto_extension(tls, *(*uintptr)(unsafe.Pointer(&register))) != sqlite3.SQLITE_OK {
		panic("register SQLite page counter")
	}
}

func registerPageCount(tls *libc.TLS, db, _, _ uintptr) int32 {
	name, err := libc.CString("test_page_count")
	if err != nil {
		return sqlite3.SQLITE_NOMEM
	}
	defer libc.Xfree(tls, name)
	count := pageCount
	return sqlite3.Xsqlite3_create_function(tls, db, name, 0, sqlite3.SQLITE_UTF8|sqlite3.SQLITE_DIRECTONLY,
		0, *(*uintptr)(unsafe.Pointer(&count)), 0, 0)
}

func pageCount(tls *libc.TLS, ctx uintptr, _ int32, _ uintptr) {
	values := tls.Alloc(8)
	defer tls.Free(8)
	db := sqlite3.Xsqlite3_context_db_handle(tls, ctx)
	var total int64
	for _, op := range []int32{sqlite3.SQLITE_DBSTATUS_CACHE_HIT, sqlite3.SQLITE_DBSTATUS_CACHE_MISS} {
		if rc := sqlite3.Xsqlite3_db_status(tls, db, op, values, values+4, 0); rc != sqlite3.SQLITE_OK {
			sqlite3.Xsqlite3_result_error_code(tls, ctx, rc)
			return
		}
		total += int64(binary.NativeEndian.Uint32(libc.GoBytes(values, 4)))
	}
	sqlite3.Xsqlite3_result_int64(tls, ctx, total)
}

// A full 4 MiB JSON manifest with 4,096 different relative paths.
// Change the prefix of every entry for each child, including the last page.
func outputManifest(piece int) []byte {
	const size = 4 << 20
	var data bytes.Buffer
	data.Grow(size)
	data.WriteByte('{')
	part := strings.Repeat("a", 180) + "/"
	for i := range 4096 {
		if i > 0 {
			data.WriteByte(',')
		}
		prefix := fmt.Sprintf("\"%03d/%04d/%s", piece, i, strings.Repeat(part, 5))
		suffix := fmt.Sprintf("\":{\"sha256\":\"%064x\",\"size_bytes\":1}", piece*4096+i)
		length := 1023
		if i == 0 {
			length--
		}
		data.WriteString(prefix)
		data.WriteString(strings.Repeat("b", length-len(prefix)-len(suffix)))
		data.WriteString(suffix)
	}
	data.WriteByte('}')
	return data.Bytes()
}

func TestBridgeLegacyPageReads(t *testing.T) {
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(100, 0))
	// Keep the overflow pages in the WAL. After checkpoint SQLite may
	// bypass the pager entirely with direct file reads, invisible to
	// both cache counters.
	if _, err := d.w.Exec("PRAGMA wal_autocheckpoint=0"); err != nil {
		t.Fatal(err)
	}
	manifest := outputManifest(7)
	if _, err := d.w.Exec("INSERT INTO jobs(id,data) VALUES('child',?)", manifest); err != nil {
		t.Fatal(err)
	}
	if _, err := d.w.Exec("INSERT INTO migration_journal VALUES(1,?)", manifest); err != nil {
		t.Fatal(err)
	}
	if err := d.Read(func(tx *Tx) error {
		count := func() int {
			var n int
			if err := tx.tx.QueryRow("SELECT test_page_count()").Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		var pageSize int
		if err := tx.tx.QueryRow("PRAGMA page_size").Scan(&pageSize); err != nil {
			return err
		}
		for _, table := range []string{Jobs, "migration_journal"} {
			var got bytes.Buffer
			read := func(data io.Reader) error {
				_, err := io.Copy(&got, data)
				return err
			}
			before := count()
			var err error
			if table == Jobs {
				var sum rowChecksum
				err = sum.scan(t.Context(), tx.tx, nil, func(_ string, _ int64, col int, _ string, _ uint64, _ int64, data io.Reader) error {
					if col == 2 {
						return read(data)
					}
					_, err := io.Copy(io.Discard, data)
					return err
				}, Jobs, "SELECT rowid,* FROM jobs")
			} else {
				err = readBlob(t.Context(), tx.tx, table, "batch", 1, int64(len(manifest)), read)
			}
			if err != nil || !bytes.Equal(got.Bytes(), manifest) {
				t.Fatalf("%s manifest differs: %v", table, err)
			}
			pages := count() - before
			t.Logf("%s: %d page accesses for %d bytes", table, pages, len(manifest))
			if pages < len(manifest)/pageSize || pages > 2*len(manifest)/pageSize+128 {
				t.Fatalf("%s page accesses out of bounds: %d", table, pages)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
