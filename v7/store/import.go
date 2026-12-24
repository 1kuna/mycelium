package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/internal/quietsql"
	"mycelium/v7/localfs"
)

// An Import fills a new queue database with a paged queue's rows. Row
// numbers and counters stay as they were: log and ledger positions are
// public, and none may be given out twice. The rows bring no change log,
// because nothing outside the queue's own process reads it.
type Import struct {
	tx    *sql.Tx
	rows  map[string]*sql.Stmt
	count map[string]int64
}

// ImportPaged creates the database at path, which must not exist. The file
// is only whole once this returns: it is written without a journal, so
// after a crash the caller deletes it and starts again.
func ImportPaged(ctx context.Context, path string, clock contract.Clock, v *paged.View, fill func(*Import) error) error {
	// Its records are private, and SQLite gives its logs the same mode.
	own, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := own.Close(); err != nil {
		return err
	}
	d, err := Open(path, clock)
	if err != nil {
		return err
	}
	if err := d.Close(); err != nil {
		return err
	}
	file, err := sqlitePath(path)
	if err != nil {
		return err
	}
	db := quietsql.Open(sqliteDSN(file, "mode=rw&_pragma=journal_mode(OFF)&_pragma=synchronous(OFF)&_pragma=cache_size(-262144)"))
	db.SetMaxOpenConns(1)
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	m := &Import{tx: tx, rows: map[string]*sql.Stmt{}, count: map[string]int64{}}
	if err := fill(m); err != nil {
		return err
	}
	if err := m.finish(v); err != nil {
		return err
	}
	if err := errors.Join(tx.Commit(), db.Close()); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	return localfs.SyncParent(path)
}

// Row copies one row. data replaces its JSON unless it is nil.
func (m *Import) Row(v *paged.View, table string, row int64, data []byte) error {
	var args []any
	names := sourceColumns(table)
	for i, name := range names {
		if name == "n" {
			continue // the row number again
		}
		var value any = data
		if name != "data" || data == nil {
			var err error
			if value, err = pagedCell(v, table, row, i); err != nil {
				return fmt.Errorf("%s row %d: %w", table, row, err)
			}
		}
		args = append(args, value)
	}
	stmt := m.rows[table]
	if stmt == nil {
		names = slices.DeleteFunc(names, func(name string) bool { return name == "n" })
		var err error
		stmt, err = m.tx.Prepare("INSERT INTO " + table + "(" + strings.Join(names, ",") + ") VALUES(?" + strings.Repeat(",?", len(names)-1) + ")")
		if err != nil {
			return err
		}
		m.rows[table] = stmt
	}
	if _, err := stmt.Exec(args...); err != nil {
		return fmt.Errorf("%s row %d: %w", table, row, err)
	}
	m.count[table]++
	return nil
}

func (m *Import) PutInputs(s SharedInputs) error { return (&Tx{tx: m.tx, write: true}).PutInputs(s) }

// JobRow is how a job is stored.
func JobRow(j *Job) any { return storedRow(j) }

func (m *Import) PutSetting(id string, data []byte) error {
	_, err := m.tx.Exec("INSERT INTO "+Settings+"(id,data) VALUES(?,?)", id, data)
	m.count[Settings]++
	return err
}

func (m *Import) PutFile(f File) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	_, err = m.tx.Exec("INSERT INTO "+Files+"(id,data,seen) VALUES(?,?,?)", f.SHA256, data, f.Seen.UnixNano())
	m.count[Files]++
	return err
}

func pagedCell(v *paged.View, table string, row int64, col int) (any, error) {
	key := columnKey(table, row, col)
	r, err := v.Seek(key)
	if err != nil {
		return nil, err
	}
	if r.Key != key || r.Attribute < 0 || r.Attribute >= int64(len(storageClasses)) {
		return nil, paged.ErrCorrupt
	}
	var raw bytes.Buffer
	if err := v.Copy(key, &raw); err != nil {
		return nil, err
	}
	class := storageClasses[r.Attribute]
	if (class == "integer" || class == "real") && raw.Len() != 8 {
		return nil, paged.ErrCorrupt
	}
	switch class {
	case "integer":
		return int64(binary.LittleEndian.Uint64(raw.Bytes())), nil
	case "real":
		return math.Float64frombits(binary.LittleEndian.Uint64(raw.Bytes())), nil
	case "text":
		return raw.String(), nil
	case "blob":
		return append([]byte{}, raw.Bytes()...), nil
	}
	return nil, nil
}

// pagedCounters reads the sequence a queue continues from, and the last row
// number each append-only table gave out.
func pagedCounters(v *paged.View) (seq int64, last map[string]int64, err error) {
	seq, last = int64(v.Root().Sequence), map[string]int64{}
	if err := eachRow(v, "meta", func(row int64) error {
		cells, err := pagedCells(v, "meta", row)
		if err == nil && cells[1] == "seq" {
			seq = max(seq, cells[2].(int64))
		}
		return err
	}); err != nil {
		return 0, nil, err
	}
	return seq, last, eachRow(v, "sqlite_sequence", func(row int64) error {
		cells, err := pagedCells(v, "sqlite_sequence", row)
		if err == nil {
			last[cells[1].(string)] = cells[2].(int64)
		}
		return err
	})
}

// finish carries the counters and checks that every row arrived.
func (m *Import) finish(v *paged.View) error {
	seq, last, err := pagedCounters(v)
	if err != nil {
		return err
	}
	if _, err := m.tx.Exec("INSERT INTO meta(key,value) VALUES('seq',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", seq); err != nil {
		return err
	}
	for table := range appended {
		var top int64
		if err := m.tx.QueryRow("SELECT coalesce(max(n),0) FROM " + table).Scan(&top); err != nil {
			return err
		}
		if top > last[table] {
			return fmt.Errorf("store: import: %s row %d is past its counter %d", table, top, last[table])
		}
		if _, err := m.tx.Exec("DELETE FROM sqlite_sequence WHERE name=?", table); err != nil {
			return err
		}
		if _, err := m.tx.Exec("INSERT INTO sqlite_sequence(name,seq) VALUES(?,?)", table, last[table]); err != nil {
			return err
		}
	}
	for _, table := range PagedTables() {
		var n int64
		if err := m.tx.QueryRow("SELECT count(*) FROM " + table + " NOT INDEXED").Scan(&n); err != nil {
			return err
		}
		if n != m.count[table] {
			return fmt.Errorf("store: import: wrote %d rows to %s, and it holds %d", m.count[table], table, n)
		}
	}
	return nil
}

func pagedCells(v *paged.View, table string, row int64) (out []any, err error) {
	for i := range sourceColumns(table) {
		value, err := pagedCell(v, table, row, i)
		if err != nil {
			return nil, err
		}
		out = append(out, value)
	}
	return out, nil
}

func eachRow(v *paged.View, table string, visit func(int64) error) error {
	var after paged.Key
	for {
		row, more, err := NextRow(v, table, after)
		if err != nil || !more {
			return err
		}
		if err := visit(row); err != nil {
			return err
		}
		after = AfterRow(table, row)
	}
}

// PagedTables names every table whose rows a move carries.
func PagedTables() []string {
	return slices.DeleteFunc(slices.Clone(sourceTables), func(table string) bool {
		_, key := keyed[table]
		_, add := appended[table]
		return !key && !add
	})
}

// RemoveDatabase deletes a database that never became a queue.
func RemoveDatabase(path string) error {
	var errs []error
	for _, suffix := range []string{"", "-wal", "-shm", "-journal", ".lock", checkedSuffix, uncleanSuffix} {
		if err := os.Remove(filepath.Clean(path) + suffix); !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
