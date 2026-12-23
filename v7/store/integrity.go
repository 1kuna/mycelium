package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/v7/localfs"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var (
	// ErrCorrupt means the database holds bytes the queue never wrote.
	// Every later read and write returns it: a queue that guessed around a
	// damaged row could run work twice.
	ErrCorrupt = errors.New("store: queue database is corrupt; restore it from a backup")
	// ErrInUse means another process already runs this queue.
	ErrInUse = errors.New("store: another process is using this queue database")
)

// SQLite's integrity_check covers the shape of the file, never the content
// of a row. row_sum covers a row's table, key, data and index columns. It
// fills a stored generated column, so no statement can write a row without
// it, and a build that lacks the function cannot write at all.
func init() {
	sqlite.MustRegisterDeterministicScalarFunction("row_sum", -1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		h := sha256.New()
		var head [9]byte
		for _, arg := range args {
			var data []byte
			var bits uint64
			switch v := arg.(type) {
			case nil:
				head[0] = 'n'
			case int64:
				head[0], bits = 'i', uint64(v)
			case float64:
				head[0], bits = 'f', math.Float64bits(v)
			case string:
				head[0], bits, data = 't', uint64(len(v)), []byte(v)
			case []byte:
				head[0], bits, data = 'b', uint64(len(v)), v
			default:
				return nil, fmt.Errorf("store: unexpected SQLite type %T", arg)
			}
			binary.LittleEndian.PutUint64(head[1:], bits)
			h.Write(head[:])
			h.Write(data)
		}
		return h.Sum(nil)[:16], nil
	})
}

// summed lists the tables whose rows carry a checksum.
var summed = slices.DeleteFunc(append(slices.Clone(sourceTables), manifests), func(table string) bool {
	return columns(table, false) == nil
})

// keyColumn names a row in an error message.
func keyColumn(table string) string {
	if _, ok := appended[table]; ok {
		return "n"
	}
	if names := columns(table, false); names != nil {
		return names[0]
	}
	return "id"
}

// rowSum is the checksum of the row that alias names in a statement.
func rowSum(table, alias string) string {
	names := columns(table, false)
	if _, ok := appended[table]; ok {
		names = append([]string{"n"}, names...)
	}
	return "row_sum('" + table + "'," + alias + strings.Join(names, ","+alias) + ")"
}

func sumColumn(table string) string {
	return ", sum BLOB GENERATED ALWAYS AS (" + rowSum(table, "") + ") STORED"
}

// intact is a SQL condition: the row is exactly what was written. Seeds
// have their own digest and may predate row checksums.
func (t *Tx) intact(table, alias string) string {
	if t.db == nil || t.db.role != standalone || !slices.Contains(summed, table) {
		return "1"
	}
	return alias + "sum IS " + rowSum(table, alias)
}

func corruptRow(table, id string) error {
	return fmt.Errorf("%w: %s row %q does not match its checksum", ErrCorrupt, table, id)
}

// check remembers the first error that must stop the queue: corruption, from
// a checksum or from SQLite, or a commit whose result cannot be read back.
func (d *DB) check(err error) error {
	if err == nil {
		return nil
	}
	var native *sqlite.Error
	if errors.As(err, &native) && (native.Code()&0xff == sqlite3.SQLITE_CORRUPT || native.Code()&0xff == sqlite3.SQLITE_NOTADB) && !errors.Is(err, ErrCorrupt) {
		err = fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	if (errors.Is(err, ErrCorrupt) || errors.Is(err, errUnsettled)) && d.damage.CompareAndSwap(nil, &err) {
		close(d.damaged)
	}
	return err
}

func (d *DB) usable() error {
	if err := d.damage.Load(); err != nil {
		return *err
	}
	return nil
}

// Damaged closes when the database can no longer be trusted. Err says why.
func (d *DB) Damaged() <-chan struct{} { return d.damaged }

// Err is the error that stopped this database, if any.
func (d *DB) Err() error { return d.usable() }

// Verify reads the whole database: its structure, then every row.
func (d *DB) Verify(ctx context.Context) error {
	tx, err := d.r.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return d.check(err)
	}
	defer tx.Rollback()
	return d.check(verifyRows(ctx, tx))
}

func verifyRows(ctx context.Context, tx *sql.Tx) error {
	var result string
	if err := tx.QueryRowContext(ctx, "PRAGMA integrity_check(1)").Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("%w: %s", ErrCorrupt, result)
	}
	for _, table := range summed {
		// NOT INDEXED reads every row, even one its index has lost.
		var row string
		err := tx.QueryRowContext(ctx, "SELECT "+keyColumn(table)+" FROM "+table+" NOT INDEXED WHERE sum IS NOT "+rowSum(table, "")+" LIMIT 1").Scan(&row)
		if err == nil {
			return corruptRow(table, row)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	return nil
}

// addChecksums rebuilds each table written before rows carried a checksum.
// There is nothing to compare those rows with, so their bytes are taken as
// they are, once. SQLite cannot add a stored column to an existing table.
func addChecksums(tx *sql.Tx) error {
	for _, table := range summed {
		var exists, done bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1),
			EXISTS(SELECT 1 FROM pragma_table_xinfo(?1) WHERE name='sum')`, table).Scan(&exists, &done); err != nil {
			return err
		}
		if !exists || done {
			continue
		}
		// Dropping a table drops its triggers. One of them fences a queue
		// that was handed off.
		var triggers []string
		rows, err := tx.Query("SELECT sql FROM sqlite_schema WHERE type='trigger' AND tbl_name=?", table)
		if err != nil {
			return err
		}
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				rows.Close()
				return err
			}
			triggers = append(triggers, s)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		names := prefixed(columns(table, false))
		steps := []string{
			strings.Replace(tableSchema(table), " "+table+"(", " "+table+"_sums(", 1),
			"INSERT INTO " + table + "_sums(rowid" + names + ") SELECT rowid" + names + " FROM " + table + " ORDER BY rowid",
		}
		if _, ok := appended[table]; ok {
			// Numbers of pruned rows must not come back.
			steps = append(steps, "DELETE FROM sqlite_sequence WHERE name='"+table+"_sums'",
				"INSERT INTO sqlite_sequence SELECT '"+table+"_sums',seq FROM sqlite_sequence WHERE name='"+table+"'")
		}
		steps = append(steps, "DROP TABLE "+table, "ALTER TABLE "+table+"_sums RENAME TO "+table)
		for _, stmt := range append(steps, triggers...) {
			if _, err := tx.Exec(stmt); err != nil {
				return fmt.Errorf("add checksums to %s: %w", table, err)
			}
		}
	}
	return nil
}

// lockDatabase makes this process the queue's only owner until it exits.
// The lock is a file of its own: closing any descriptor of the database
// would drop SQLite's own locks on it.
func lockDatabase(path string) (*localfs.HeldLock, error) {
	real, err := filepath.EvalSymlinks(path)
	if errors.Is(err, os.ErrNotExist) {
		real = path
	} else if err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(real+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLock(lock); err != nil {
		lock.Close()
		if localfs.LockBusy(err) {
			return nil, fmt.Errorf("%w: %s", ErrInUse, path)
		}
		return nil, err
	}
	return &localfs.HeldLock{File: lock}, nil
}
