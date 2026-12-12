package store

import (
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// SQLite assigns a storage class to each value, even in the same column.
// TEXT is bytes too: a JSON string would replace invalid UTF-8. An empty
// BLOB scans as a typed nil []byte with the SQLite driver.
type cell struct {
	Class string
	Bits  uint64 `json:",omitzero"`
	Bytes []byte `json:",omitempty"`
}

func (c *cell) Scan(src any) error {
	switch v := src.(type) {
	case nil:
		*c = cell{Class: "null"}
	case int64:
		*c = cell{Class: "integer", Bits: uint64(v)}
	case float64:
		*c = cell{Class: "real", Bits: math.Float64bits(v)}
	case string:
		*c = cell{Class: "text", Bytes: []byte(v)}
	case []byte:
		*c = cell{Class: "blob", Bytes: slices.Clone(v)}
	default:
		return fmt.Errorf("store: unexpected SQLite type %T", src)
	}
	return nil
}

func (c cell) value() (any, error) {
	switch c.Class {
	case "null":
		return nil, nil
	case "integer":
		return int64(c.Bits), nil
	case "real":
		if v := math.Float64frombits(c.Bits); !math.IsNaN(v) {
			return v, nil
		}
	case "text":
		return string(c.Bytes), nil
	case "blob":
		return c.Bytes, nil
	}
	return nil, errors.New("store: invalid SQLite value")
}

// RowID is also n on append tables. Keep statement order, including
// multiple writes to a key and deletes followed by reuse of a rowid.
type effect struct {
	Table  string
	RowID  int64
	Delete bool   `json:",omitzero"`
	Values []cell `json:",omitempty"`
}

// This schema is the only source of SQL identifiers during replay.
func columns(table string) []string {
	if names, ok := keyed[table]; ok {
		return append([]string{"id", "data"}, names...)
	}
	if names, ok := appended[table]; ok {
		return append([]string{"data"}, names...)
	}
	switch table {
	case "meta":
		return []string{"key", "value"}
	case "changes":
		return []string{"seq", "n", "at", "tbl", "id", "op", "data"}
	}
	return nil
}

// RETURNING observes the values SQLite stored, after binding and affinity,
// without a second lookup or another execution of a selection predicate.
func (t *Tx) insert(table, stmt string, args ...any) (int64, error) {
	if t.batch == nil {
		res, err := t.tx.Exec(stmt, args...)
		if err != nil {
			return 0, err
		}
		return res.LastInsertId()
	}
	names := columns(table)
	rows, err := t.tx.Query(stmt+" RETURNING rowid"+prefixed(names), args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var last int64
	for rows.Next() {
		e := effect{Table: table, Values: make([]cell, len(names))}
		dest := []any{&e.RowID}
		for i := range e.Values {
			dest = append(dest, &e.Values[i])
		}
		if err := rows.Scan(dest...); err != nil {
			return 0, err
		}
		t.batch.Effects = append(t.batch.Effects, e)
		last = e.RowID
	}
	return last, rows.Err()
}

func (t *Tx) remove(table, where string, args ...any) (int64, error) {
	stmt := "DELETE FROM " + table + " WHERE " + where
	if t.batch == nil {
		res, err := t.tx.Exec(stmt, args...)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}
	rows, err := t.tx.Query(stmt+" RETURNING rowid", args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var n int64
	for rows.Next() {
		e := effect{Table: table, Delete: true}
		if err := rows.Scan(&e.RowID); err != nil {
			return 0, err
		}
		t.batch.Effects = append(t.batch.Effects, e)
		n++
	}
	return n, rows.Err()
}

func (e effect) apply(tx *sql.Tx) error {
	names := columns(e.Table)
	if names == nil || e.Delete && len(e.Values) != 0 || !e.Delete && len(e.Values) != len(names) {
		return errors.New("store: unknown table or wrong row width")
	}
	stmt := "DELETE FROM " + e.Table + " WHERE rowid=?"
	args := []any{e.RowID}
	if !e.Delete {
		marks := "?"
		for _, c := range e.Values {
			if c.Class == "blob" && len(c.Bytes) == 0 {
				// Binding a nil byte slice would store NULL.
				marks += ",zeroblob(0)"
				continue
			}
			v, err := c.value()
			if err != nil {
				return err
			}
			marks += ",?"
			args = append(args, v)
		}
		stmt = "INSERT INTO " + e.Table + "(rowid" + prefixed(names) + ") VALUES(" + marks + ")"
		if _, ok := keyed[e.Table]; ok || e.Table == "meta" {
			// A colliding rowid with a different key is a divergent base.
			set := make([]string, 0, len(names)-1)
			for _, name := range names[1:] {
				set = append(set, name+"=excluded."+name)
			}
			stmt += " ON CONFLICT(rowid) DO UPDATE SET " + strings.Join(set, ",") +
				" WHERE " + names[0] + "=excluded." + names[0]
		}
	}
	res, err := tx.Exec(stmt, args...)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return fmt.Errorf("store: %s row %d diverged", e.Table, e.RowID)
	}
	return nil
}
