package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var (
	// ErrCorrupt means the database holds bytes the queue never wrote.
	// Every later read and write returns it: a queue that guessed around a
	// damaged row could run work twice.
	ErrCorrupt error = damageError("store: queue database is corrupt")
	// ErrInUse means another process already runs this queue.
	ErrInUse = errors.New("store: another process is using this queue database")
)

type damageError string

func (e damageError) Error() string { return string(e) }

// Lasting tells a start not to wait for damage to pass (see startup.Passing),
// even if a disk error revealed it.
func (damageError) Lasting() bool { return true }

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
var summed = append(rowTables(), "changes", "meta", manifests)

// rowTables lists the tables of records, in name order.
func rowTables() []string {
	return slices.Sorted(func(yield func(string) bool) {
		for _, tables := range []map[string][]string{keyed, appended} {
			for table := range tables {
				if !yield(table) {
					return
				}
			}
		}
	})
}

// keyColumn names a row in an error message.
func keyColumn(table string) string {
	if _, ok := appended[table]; ok {
		return "n"
	}
	if names := columns(table); names != nil {
		return names[0]
	}
	return "id"
}

// rowSum is the checksum of the row that alias names in a statement.
func rowSum(table, alias string) string {
	names := columns(table)
	if _, ok := appended[table]; ok {
		names = append([]string{"n"}, names...)
	}
	return "row_sum('" + table + "'," + alias + strings.Join(names, ","+alias) + ")"
}

func sumColumn(table string) string {
	return ", sum BLOB GENERATED ALWAYS AS (" + rowSum(table, "") + ") STORED"
}

// intact is a SQL condition: the row is exactly what was written.
func (t *Tx) intact(table, alias string) string {
	if !slices.Contains(summed, table) {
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
	err = Corrupt(err)
	if (errors.Is(err, ErrCorrupt) || errors.Is(err, errUnsettled)) && d.damage.CompareAndSwap(nil, &err) {
		if d.marks != "" && errors.Is(err, ErrCorrupt) {
			// A restart must not serve again until it finds the same damage.
			if err := recordDamage(d.marks, err); err != nil {
				log.Printf("queue: cannot record the damage: %v", err)
			}
		}
		close(d.damaged)
	}
	return err
}

// Corrupt marks damage that SQLite itself reports. A file that ends inside a
// page is damage too, although SQLite calls that a failed read.
func Corrupt(err error) error {
	var native *sqlite.Error
	if errors.As(err, &native) && (native.Code()&0xff == sqlite3.SQLITE_CORRUPT || native.Code()&0xff == sqlite3.SQLITE_NOTADB || native.Code() == sqlite3.SQLITE_IOERR_SHORT_READ) && !errors.Is(err, ErrCorrupt) {
		err = fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	return err
}

// damagedSuffix names the file beside a database that was found damaged. The
// next Open checks everything before it serves, and removes the file if the
// database is sound, for example after a restore.
const damagedSuffix = ".damaged"

// tryAgain is how long a start does not repeat long work on the database that
// failed or never finished. The service manager starts a failed queue again
// within seconds, without end.
const tryAgain = time.Hour

// refuseAgain returns the damage an earlier start found if this is still the
// same file. After tryAgain it is checked again, because a disk can recover.
func refuseAgain(path string) error {
	mark, err := os.Stat(path + damagedSuffix)
	if err != nil || diskClock.Now().Sub(mark.ModTime()) >= tryAgain {
		return nil
	}
	found, err := os.ReadFile(path + damagedSuffix)
	if err != nil {
		return nil
	}
	file, err := fileState(path)
	if err != nil || !bytes.HasSuffix(found, []byte(file)) {
		return nil
	}
	return fmt.Errorf("%w (found %s ago and unchanged since): %s", ErrCorrupt, diskClock.Now().Sub(mark.ModTime()).Round(time.Second), bytes.TrimSpace(bytes.TrimSuffix(found, []byte(file))))
}

// recordRefusal records the damage a start found and the file it found it in.
// The database must be closed: closing can change the file.
func recordRefusal(path string, found error) error {
	file, err := fileState(path)
	if err != nil {
		return err
	}
	return localfs.WriteDurable(path+damagedSuffix, []byte(found.Error()+"\n"+file))
}

func fileState(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("a start checked this file: %d bytes, changed %s\n", info.Size(), info.ModTime().UTC().Format(time.RFC3339Nano)), nil
}

// uncleanSuffix names the file that records a crash. Opening the database
// folds in the WAL, which is the only other trace of one, so without this file
// a start that is stopped during its check would let the next one skip it.
const uncleanSuffix = ".unclean"

func recordCrash(path string) error {
	if err := localfs.WriteDurable(path+uncleanSuffix, []byte("the last process did not close the database\n")); err != nil {
		return err
	}
	// Whatever was checked before the crash needs a full check again.
	if err := os.Remove(path + checkedSuffix); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func recordDamage(path string, found error) error {
	return localfs.WriteDurable(path+damagedSuffix, []byte(found.Error()+"\n"))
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

// Verify reads the whole database: every table with its indexes, then every
// row. It works in short transactions, because the WAL cannot be reused
// while one is open, and leaves the disk to others between them.
func (d *DB) Verify(ctx context.Context) error {
	path, err := sqlitePath(d.path)
	if err != nil {
		return err
	}
	c, err := checker(d.seal, path, "mode=ro&_pragma=query_only(1)")
	if err != nil {
		return err
	}
	defer c.Close()
	err = verifyTables(ctx, c, true)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return d.check(unreadable(err))
}

// unreadable marks a disk error during a check as damage: part of the database
// can no longer be read at all.
func unreadable(err error) error {
	var native *sqlite.Error
	if errors.As(err, &native) && native.Code()&0xff == sqlite3.SQLITE_IOERR && !errors.Is(err, ErrCorrupt) {
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	return err
}

// checker opens a connection for checks alone. One statement of a check can
// read for minutes, so ending ctx interrupts it: unlike the queue's own
// connections (see quietsql), this one has no transaction to lose.
func checker(seal *Seal, path, query string) (*sql.DB, error) {
	c, err := sql.Open("sqlite", sqliteDSN(seal, path, query))
	if err == nil {
		c.SetMaxOpenConns(1)
	}
	return c, err
}

// diskClock paces and times disk work, which takes real time even in a test
// that stops the queue's clock.
var diskClock contract.Clock = contract.SystemClock{}

// backgroundRate leaves most of a disk to the work that shares it.
const backgroundRate = 50 << 20

// Yield rests after background work that began at start and moved size bytes:
// at least as long as it took, and long enough to stay under backgroundRate.
// Disk priority is not enough, because the owner of the service can override it.
func Yield(ctx context.Context, start time.Time, size int64) error {
	took := diskClock.Now().Sub(start)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-diskClock.After(max(took, time.Duration(size)*time.Second/backgroundRate-took)):
		return nil
	}
}

// checkedSuffix names an empty file beside the database. Its time is when
// every page and row last passed a check, here or in a backup's copy.
const checkedSuffix = ".checked"

// checkEvery is how long that spares a restart from checking again.
const checkEvery = 24 * time.Hour

func (d *DB) checkedLately() bool {
	info, err := os.Stat(d.marks + checkedSuffix)
	return err == nil && diskClock.Now().Sub(info.ModTime()) < checkEvery
}

// markChecked records that every page and row passed a check. That is what the
// file from before a rebuild was kept for.
func (d *DB) markChecked() {
	if err := os.WriteFile(d.marks+checkedSuffix, []byte{'\n'}, 0o600); err != nil {
		log.Printf("queue: cannot record the check: %v", err)
	}
	if err := os.Remove(d.marks + keptSuffix); err == nil {
		log.Printf("queue: the rebuilt database passed its full check; removed the old one")
	} else if !errors.Is(err, os.ErrNotExist) {
		log.Printf("queue: cannot remove the database from before the rebuild: %v", err)
	}
}

// checkOpened checks the structure of a suspect database, and everything if
// it was found damaged before.
func (d *DB) checkOpened(ctx context.Context, suspect bool) (checked bool, err error) {
	if suspect {
		info, err := os.Stat(d.path)
		if err != nil {
			return false, err
		}
		start, size := diskClock.Now(), info.Size()>>20
		log.Printf("queue: the last process did not close the database, so its %d MiB are checked before serving: about %s on a disk that reads 180 MiB/s", size, time.Duration(size/180+1)*time.Second)
		if err := d.check(unreadable(structure(ctx, d.r, "quick_check(1)"))); err != nil {
			return false, err
		}
		if err := os.Remove(d.marks + uncleanSuffix); err != nil {
			return false, err
		}
		log.Printf("queue: the database passed the check in %s", diskClock.Now().Sub(start).Round(time.Millisecond))
	}
	before, err := os.ReadFile(d.marks + damagedSuffix)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	log.Printf("queue: checking the whole database before serving, because of: %s", bytes.TrimSpace(before))
	if err := d.Verify(ctx); err != nil {
		return true, err
	}
	return true, os.Remove(d.marks + damagedSuffix)
}

// provenFor is how long the full check waits if every page was just found to be
// what the queue last wrote. The machine that takes over then has more urgent
// work, and the check reads and decrypts several times the size of the file.
const provenFor = 10 * time.Minute

// verify is the full check while the queue runs, at low disk priority.
func (d *DB) verify(ctx context.Context, after time.Duration) {
	defer d.background.Done()
	if after > 0 {
		select {
		case <-ctx.Done():
			return
		case <-diskClock.After(after):
		}
	}
	defer localfs.BackgroundIO()()
	start := d.clock.Now()
	if err := d.Verify(ctx); err == nil {
		d.markChecked()
		log.Printf("queue: checked the whole database in %s", d.clock.Now().Sub(start).Round(time.Millisecond))
	} else if ctx.Err() == nil {
		log.Printf("queue: checking the whole database: %v", err)
	}
}

// structure runs one of SQLite's own checks.
func structure(ctx context.Context, q querier, check string) error {
	var result string
	if err := q.QueryRowContext(ctx, "PRAGMA "+check).Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("%w: %s", ErrCorrupt, result)
	}
	return nil
}

type querier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// verifyBatch is how many rows one transaction reads.
const verifyBatch = 1000

// verifyTables checks every row and, with shape, the structure of each table.
func verifyTables(ctx context.Context, c *sql.DB, shape bool) error {
	var tables []string
	rows, err := c.QueryContext(ctx, "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
	if err != nil {
		return err
	}
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			rows.Close()
			return err
		}
		tables = append(tables, table)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, table := range tables {
		if shape {
			start := diskClock.Now()
			if err := structure(ctx, c, "integrity_check('"+table+"')"); err != nil {
				return fmt.Errorf("table %s: %w", table, err)
			}
			if err := Yield(ctx, start, 0); err != nil {
				return err
			}
		}
		if !slices.Contains(summed, table) {
			continue
		}
		// NOT INDEXED reads every row, even one its index has lost.
		batch := "SELECT count(*), max(at), min(CASE WHEN bad THEN name END) FROM (SELECT rowid AS at, " + keyColumn(table) + " AS name, sum IS NOT " + rowSum(table, "") +
			" AS bad FROM " + table + " NOT INDEXED WHERE rowid>? ORDER BY rowid LIMIT ?)"
		for after, n := int64(math.MinInt64), verifyBatch; n == verifyBatch; {
			var last sql.NullInt64
			var bad sql.NullString
			start := diskClock.Now()
			if err := c.QueryRowContext(ctx, batch, after, verifyBatch).Scan(&n, &last, &bad); err != nil {
				return fmt.Errorf("table %s: %w", table, err)
			}
			if bad.Valid {
				return corruptRow(table, bad.String)
			}
			after = last.Int64
			if err := Yield(ctx, start, 0); err != nil {
				return err
			}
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
		names := prefixed(columns(table))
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
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLockCurrent(lock); err != nil {
		lock.Close()
		if localfs.LockBusy(err) {
			return nil, fmt.Errorf("%w: %s", ErrInUse, path)
		}
		return nil, err
	}
	return &localfs.HeldLock{File: lock}, nil
}
