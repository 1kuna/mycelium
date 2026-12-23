package store

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"

	"mycelium/v7/internal/paged"
)

// Cells is one stored row: its columns as SQLite holds them.
type Cells map[string]any

// Text is a column's bytes, whichever way SQLite stored them.
func (c Cells) Text(column string) string {
	switch value := c[column].(type) {
	case string:
		return value
	case []byte:
		return string(value)
	}
	return ""
}

// Differs names a column that is not the same in both rows.
func (c Cells) Differs(other Cells) string {
	for column, value := range c {
		if a, ok := value.([]byte); ok {
			if b, ok := other[column].([]byte); !ok || !bytes.Equal(a, b) {
				return column
			}
		} else if _, blob := other[column].([]byte); blob || value != other[column] {
			return column
		}
	}
	return ""
}

// CompareRows walks one table of the paged queue and of the queue in t side
// by side, by row number. visit gets every row that either holds, with nil
// for the side that lacks it.
func CompareRows(v *paged.View, t *Tx, table string, visit func(row int64, was, is Cells) error) error {
	names := sourceColumns(table)
	rows, err := t.tx.Query("SELECT " + strings.Join(names, ",") + " FROM " + table + " NOT INDEXED ORDER BY rowid")
	if err != nil {
		return err
	}
	defer rows.Close()
	var is Cells
	var at int64
	advance := func() error {
		is = nil
		if !rows.Next() {
			return rows.Err()
		}
		values, dest := make([]any, len(names)), make([]any, len(names))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		is, at = Cells{}, values[0].(int64)
		for i, name := range names {
			is[name] = values[i]
		}
		return nil
	}
	if err := advance(); err != nil {
		return err
	}
	if err := eachRow(v, table, func(row int64) error {
		for is != nil && at < row {
			if err := errors.Join(visit(at, nil, is), advance()); err != nil {
				return err
			}
		}
		was := Cells{}
		for i, name := range names {
			if was[name], err = pagedCell(v, table, row, i); err != nil {
				return fmt.Errorf("%s row %d: %w", table, row, err)
			}
		}
		if is == nil || at != row {
			return visit(row, was, nil)
		}
		return errors.Join(visit(row, was, is), advance())
	}); err != nil {
		return err
	}
	for is != nil {
		if err := errors.Join(visit(at, nil, is), advance()); err != nil {
			return err
		}
	}
	return nil
}

// CompareRest checks what CompareRows does not walk: the counters, the shared
// input lists, and that neither queue has a table nobody compares.
func CompareRest(v *paged.View, t *Tx) error {
	// The change log and the receipts of replicated commands stay behind. In
	// the new queue a change would mean that opening it decided something.
	empty := []string{"changes", "receipts", "migration_journal", "migration_pins"}
	for _, table := range sourceTables {
		if !slices.Contains(append(PagedTables(), "changes", "receipts", "meta", "sqlite_sequence", "sqlite_schema"), table) {
			return fmt.Errorf("nothing compares the old queue's table %s", table)
		}
	}
	past := paged.Key{Space: paged.Column, Owner: uint64(len(sourceTables) + 1)}
	if r, err := v.Seek(past); err == nil && r.Space == paged.Column {
		return fmt.Errorf("the old queue has rows in unknown table %d", r.Owner)
	}
	var tables []string
	rows, err := t.tx.Query("SELECT name FROM sqlite_schema WHERE type='table'")
	if err != nil {
		return err
	}
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			return errors.Join(err, rows.Close())
		}
		tables = append(tables, table)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, table := range tables {
		if slices.Contains(empty, table) {
			var n int64
			if err := t.tx.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil {
				return err
			}
			if n != 0 {
				return fmt.Errorf("the new queue has %d rows in %s, and should have none", n, table)
			}
		} else if !slices.Contains(append(PagedTables(), manifests, "meta", "sqlite_sequence"), table) {
			return fmt.Errorf("nothing compares the new queue's table %s", table)
		}
	}

	counter, last, err := pagedCounters(v)
	if err != nil {
		return err
	}
	if now, err := t.Sequence(); err != nil || int64(now) != counter {
		return errors.Join(fmt.Errorf("the new queue continues at sequence %d, not %d", now, counter), err)
	}
	for table := range appended {
		var now int64
		if err := t.tx.QueryRow("SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name=?),0)", table).Scan(&now); err != nil {
			return err
		}
		if now != last[table] {
			return fmt.Errorf("the new queue numbers %s from %d, not %d", table, now, last[table])
		}
	}
	var unused int64
	if err := t.tx.QueryRow("SELECT count(*) FROM " + manifests + " WHERE id NOT IN (SELECT " + jobInputs + " FROM jobs WHERE " + jobInputs + " IS NOT NULL)").Scan(&unused); err != nil {
		return err
	}
	if unused != 0 {
		return fmt.Errorf("no job names %d of the new queue's shared input lists", unused)
	}
	return nil
}
