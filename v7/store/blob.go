package store

import (
	"bytes"
	"context"
	"database/sql"
	"io"
)

// readBlob reads one large value of a row in this exact transaction. SQLite
// refuses incremental blob reads on a table with a generated column.
func readBlob(ctx context.Context, tx *sql.Tx, table, column string, row, size int64, fn func(io.Reader) error) error {
	var data []byte
	if err := tx.QueryRowContext(ctx, "SELECT CAST("+column+" AS BLOB) FROM "+table+" WHERE rowid=?", row).Scan(&data); err != nil {
		return err
	}
	if int64(len(data)) != size {
		return io.ErrUnexpectedEOF
	}
	return fn(bytes.NewReader(data))
}
