package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"hash"
	"io"
	"slices"
	"strings"

	"mycelium/v7/internal/paged"
)

// Table order is part of the seed digest. Within a table rowid is the
// tie breaker, including on tables whose declared primary key is text.
var sourceTables = func() []string {
	tables := []string{"changes", "meta", "receipts", "sqlite_sequence"}
	for table := range keyed {
		tables = append(tables, table)
	}
	for table := range appended {
		tables = append(tables, table)
	}
	slices.Sort(tables)
	return append([]string{"sqlite_schema"}, tables...)
}()

func sourceColumns(table string) []string {
	switch table {
	case "sqlite_schema":
		return []string{"type", "name", "tbl_name", "sql"}
	case "receipts":
		return []string{"rowid", "id", "data"}
	case "sqlite_sequence":
		return []string{"rowid", "name", "seq"}
	}
	names := columns(table, false)
	if names == nil {
		return nil
	}
	if _, ok := appended[table]; ok {
		return append([]string{"rowid", "n"}, names...)
	}
	return append([]string{"rowid"}, names...)
}

type visitColumn func(table string, row int64, col int, class string, bits uint64, size int64, data io.Reader) error

// Read byte ranges, never character offsets. TEXT may include embedded
// zeroes and sequences that would not survive a JSON round trip.
type cellReader struct {
	ctx                    context.Context
	tx                     *sql.Tx
	query                  string
	row, offset, remaining int64
}

func (r *cellReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	n := min(int64(len(p)), r.remaining, paged.PageSize)
	var part []byte
	if err := r.tx.QueryRowContext(r.ctx, r.query, r.offset+1, n, r.row).Scan(&part); err != nil {
		return 0, err
	}
	if int64(len(part)) != n {
		return 0, io.ErrUnexpectedEOF
	}
	r.offset += n
	r.remaining -= n
	return copy(p, part), nil
}

func (sum *rowChecksum) scan(ctx context.Context, tx *sql.Tx, ordered hash.Hash, visit visitColumn, table, query string, args ...any) error {
	names := sourceColumns(table)
	if names == nil {
		return errJournalRecord
	}
	values := make([]cell, len(names))
	sizes := make([]int64, len(names))
	classes := make([]string, len(names))
	var dest []any
	if table == "sqlite_schema" {
		for i := range values {
			dest = append(dest, &values[i])
		}
	} else {
		// SQLite can answer octet_length from the record header. Keep the
		// normal small-cell path to one statement per table.
		var expr []string
		for i, name := range names {
			large := "typeof(" + name + ") IN ('blob','text') AND octet_length(" + name + ")>65536"
			expr = append(expr, "typeof("+name+")", "CASE WHEN "+large+" THEN octet_length("+name+") ELSE 0 END", "CASE WHEN "+large+" THEN NULL ELSE "+name+" END")
			dest = append(dest, &classes[i], &sizes[i], &values[i])
		}
		query = strings.Replace(query, "SELECT rowid,* FROM ", "SELECT "+strings.Join(expr, ",")+" FROM ", 1)
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	h := sha256.New()
	var ordinal int64
	var buf [16]byte
	var scratch []byte
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		ordinal++
		row := int64(values[0].Bits)
		if table == "sqlite_schema" {
			row = ordinal
		}
		h.Reset()
		h.Write([]byte(table + "\x00"))
		for i, c := range values {
			size := int64(len(c.Bytes))
			var data io.Reader = bytes.NewReader(c.Bytes)
			if sizes[i] > 0 {
				c.Class = classes[i]
				size = sizes[i]
				data = &cellReader{ctx: ctx, tx: tx, row: row, remaining: size, query: "SELECT substr(CAST(" + names[i] + " AS BLOB),?,?) FROM " + table + " WHERE rowid=?"}
			}
			h.Write([]byte(c.Class))
			binary.LittleEndian.PutUint64(buf[:8], c.Bits)
			binary.LittleEndian.PutUint64(buf[8:], uint64(size))
			h.Write(buf[:])
			if visit == nil {
				if sizes[i] > 0 && scratch == nil {
					scratch = make([]byte, paged.PageSize)
				}
				if n, err := io.CopyBuffer(h, data, scratch); err != nil || n != size {
					return errors.Join(err, io.ErrUnexpectedEOF)
				}
			} else if err := visit(table, row, i, c.Class, c.Bits, size, io.TeeReader(data, h)); err != nil {
				return err
			}
		}
		digest := h.Sum(nil)
		if ordered != nil {
			ordered.Write(digest)
		}
		for i, b := range digest {
			sum[i] ^= b
		}
	}
	return rows.Err()
}
