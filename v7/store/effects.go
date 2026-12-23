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

// This schema is the only source of SQL identifiers during replay. Deletes
// carry the logical primary key as well as the source rowid.
func columns(table string, deleting bool) []string {
	var key, rest []string
	if names, ok := keyed[table]; ok {
		key, rest = []string{"id"}, append([]string{"data"}, names...)
	} else if names, ok := appended[table]; ok {
		key, rest = []string{}, append([]string{"data"}, names...) // n aliases rowid
	} else if table == manifests {
		key, rest = []string{"id"}, []string{"data"}
	} else if table == "meta" {
		key, rest = []string{"key"}, []string{"value"}
	} else if table == "changes" {
		key, rest = []string{"seq", "n"}, []string{"at", "tbl", "id", "op", "data"}
	}
	if deleting {
		return key
	}
	return append(key, rest...)
}

func (t *Tx) insert(table, stmt string, args ...any) (int64, error) {
	if t.batch == nil && t.stream == nil {
		res, err := t.tx.Exec(stmt, args...)
		if err != nil {
			return 0, err
		}
		return res.LastInsertId()
	}
	_, last, err := t.capture(table, false, stmt, args...)
	return last, err
}

func (t *Tx) remove(table, where string, args ...any) (int64, error) {
	stmt := "DELETE FROM " + table + " WHERE " + where
	if t.stream != nil && (table == "changes" || appended[table] != nil) {
		return t.stream.remove(table, where, args...)
	}
	return t.affected(table, true, stmt, args...)
}

func (t *Tx) affected(table string, deleting bool, stmt string, args ...any) (int64, error) {
	if t.batch == nil && t.stream == nil {
		res, err := t.tx.Exec(stmt, args...)
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	}
	count, _, err := t.capture(table, deleting, stmt, args...)
	return count, err
}

// RETURNING observes the values SQLite stored, after binding and affinity,
// without a second lookup or another execution of a selection predicate.
func (t *Tx) capture(table string, deleting bool, stmt string, args ...any) (count, last int64, err error) {
	names := columns(table, deleting)
	if names == nil {
		return 0, 0, fmt.Errorf("store: no replay schema for %s", table)
	}
	rows, err := t.tx.Query(stmt+" RETURNING rowid"+prefixed(names), args...)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		e, err := scanEffect(rows, table, deleting, len(names))
		if err != nil {
			return 0, 0, err
		}
		if t.stream != nil {
			if err := t.stream.add(e); err != nil {
				return 0, 0, err
			}
		} else {
			t.batch.Effects = append(t.batch.Effects, e)
		}
		last = e.RowID
		count++
	}
	return count, last, rows.Err()
}

func scanEffect(rows *sql.Rows, table string, deleting bool, width int) (effect, error) {
	e := effect{Table: table, Delete: deleting, Values: make([]cell, width)}
	dest := []any{&e.RowID}
	for i := range e.Values {
		dest = append(dest, &e.Values[i])
	}
	err := rows.Scan(dest...)
	return e, err
}

func (e effect) apply(tx *sql.Tx) error {
	names := columns(e.Table, e.Delete)
	if names == nil || len(e.Values) != len(names) {
		return errors.New("store: unknown table or wrong row width")
	}
	args := []any{e.RowID}
	marks := make([]string, len(names))
	for i, c := range e.Values {
		if c.Class == "blob" && len(c.Bytes) == 0 {
			// Binding a nil byte slice would store NULL.
			marks[i] = "zeroblob(0)"
			continue
		}
		v, err := c.value()
		if err != nil {
			return err
		}
		marks[i] = "?"
		args = append(args, v)
	}
	var stmt string
	if e.Delete {
		stmt = "DELETE FROM " + e.Table + " WHERE rowid=?"
		for i, name := range names {
			stmt += " AND " + name + " IS " + marks[i]
		}
	} else {
		stmt = "INSERT INTO " + e.Table + "(rowid" + prefixed(names) + ") VALUES(?" + prefixed(marks) + ")"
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
