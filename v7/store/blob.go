package store

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"

	"mycelium/v7/internal/paged"
)

// database/sql doesn't expose a transaction's SQLite handle. A direct-only
// scalar runs on that exact connection, including the seed's uncommitted
// replay effects. No second connection or pathname lookup is involved.
func init() {
	tls := libc.NewTLS()
	defer tls.Close()
	register := registerBlobPage
	if sqlite3.Xsqlite3_auto_extension(tls, *(*uintptr)(unsafe.Pointer(&register))) != sqlite3.SQLITE_OK {
		panic("store: cannot register incremental SQLite reader")
	}
}

func registerBlobPage(tls *libc.TLS, db, _, _ uintptr) int32 {
	name, err := libc.CString("myce_blob_page")
	if err != nil {
		return sqlite3.SQLITE_NOMEM
	}
	defer libc.Xfree(tls, name)
	read := blobPage
	return sqlite3.Xsqlite3_create_function(tls, db, name, 4, sqlite3.SQLITE_UTF8|sqlite3.SQLITE_DIRECTONLY,
		0, *(*uintptr)(unsafe.Pointer(&read)), 0, 0)
}

func closeBlob(tls *libc.TLS, blob uintptr) {
	sqlite3.Xsqlite3_blob_close(tls, blob)
}

// Only the offset varies within a statement. Keep SQLite's overflow-page
// index with the statement so each page doesn't walk the chain from zero.
// SQLite owns the handle after set_auxdata and may release it immediately.
func blobPage(tls *libc.TLS, ctx uintptr, _ int32, argv uintptr) {
	const word = int(unsafe.Sizeof(uintptr(0)))
	args := (*[4]uintptr)(unsafe.Pointer(&libc.GoBytes(argv, 4*word)[0]))
	blob := sqlite3.Xsqlite3_get_auxdata(tls, ctx, 0)
	if blob == 0 {
		db := sqlite3.Xsqlite3_context_db_handle(tls, ctx)
		table := sqlite3.Xsqlite3_value_text(tls, args[0])
		column := sqlite3.Xsqlite3_value_text(tls, args[1])
		row := sqlite3.Xsqlite3_value_int64(tls, args[2])
		if table == 0 || column == 0 {
			sqlite3.Xsqlite3_result_error_code(tls, ctx, sqlite3.SQLITE_MISMATCH)
			return
		}
		out := tls.Alloc(word)
		defer tls.Free(word)
		rc := sqlite3.Xsqlite3_blob_open(tls, db, sqlite3.Xsqlite3_db_name(tls, db, 0), table, column, row, 0, out)
		if rc != sqlite3.SQLITE_OK {
			sqlite3.Xsqlite3_result_error_code(tls, ctx, rc)
			return
		}
		blob = *(*uintptr)(unsafe.Pointer(&libc.GoBytes(out, word)[0]))
		closeHandle := closeBlob
		defer sqlite3.Xsqlite3_set_auxdata(tls, ctx, 0, blob, *(*uintptr)(unsafe.Pointer(&closeHandle)))
	}
	off := sqlite3.Xsqlite3_value_int64(tls, args[3])
	size := int64(sqlite3.Xsqlite3_blob_bytes(tls, blob))
	if off < 0 || off >= size {
		sqlite3.Xsqlite3_result_error_code(tls, ctx, sqlite3.SQLITE_RANGE)
		return
	}
	n := int32(min(size-off, paged.PageSize))
	buf := sqlite3.Xsqlite3_malloc(tls, n)
	if buf == 0 {
		sqlite3.Xsqlite3_result_error_nomem(tls, ctx)
		return
	}
	if rc := sqlite3.Xsqlite3_blob_read(tls, blob, buf, n, int32(off)); rc != sqlite3.SQLITE_OK {
		sqlite3.Xsqlite3_free(tls, buf)
		sqlite3.Xsqlite3_result_error_code(tls, ctx, rc)
		return
	}
	free := sqlite3.Xsqlite3_free
	sqlite3.Xsqlite3_result_blob(tls, ctx, buf, n, *(*uintptr)(unsafe.Pointer(&free)))
}

type blobReader struct {
	rows *sql.Rows
	buf  []byte
}

func readBlob(ctx context.Context, tx *sql.Tx, table, column string, row, size int64, fn func(io.Reader) error) error {
	rows, err := tx.QueryContext(ctx, `WITH RECURSIVE pages(off) AS (
		VALUES(0) UNION ALL SELECT off+?1 FROM pages WHERE off+?1<?2
	) SELECT myce_blob_page(?3,?4,?5,off) FROM pages`, paged.PageSize, size, table, column, row)
	if err != nil {
		return err
	}
	defer rows.Close()
	r := &blobReader{rows: rows}
	return errors.Join(fn(r), rows.Close())
}

func (r *blobReader) Read(p []byte) (int, error) {
	if len(r.buf) == 0 {
		if !r.rows.Next() {
			if err := r.rows.Err(); err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		if err := r.rows.Scan(&r.buf); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}
