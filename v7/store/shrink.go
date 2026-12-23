package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/internal/quietsql"
	"mycelium/v7/localfs"
)

// shrinkAbove is the waste worth a rebuild: a start pays for it only when it
// is this large and most of the file.
var shrinkAbove int64 = 1 << 30

// keptSuffix names the file a rebuild replaced.
const keptSuffix = ".before-shrink"

// triedSuffix names the file that marks a rebuild that has not succeeded. It
// spares the next starts from repeating one that fails or kills the process.
const triedSuffix = ".rebuild-tried"

// shrink rebuilds a closed database that is mostly waste: pages nothing uses,
// and change log rows of releases that stored whole rows there. It copies
// every other row, checked against its checksum, to a new file and replaces
// the old one in a single rename. Until then the old file is untouched, so a
// crash at any moment leaves a sound database. The change log starts empty:
// its only readers are streams of the process that wrote it.
//
// A large file is a nuisance and a lost row is gone, so shrink leaves the
// database alone if anything about it is in doubt, and keeps the old file
// under another name until everything in the new one has passed a check.
//
// This happens before the queue serves, because it needs the database still.
// It reads the rows it keeps, not the waste.
func shrink(ctx context.Context, path string) (done bool, err error) {
	defer func() { err = corrupt(err) }()
	next, kept := path+".shrink", path+keptSuffix
	if err := RemoveCopy(next); err != nil { // left by a crash
		return false, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return false, nil // Open reports a file it cannot read
	}
	if old, err := os.Stat(kept); err == nil && os.SameFile(old, info) {
		if err := os.Remove(kept); err != nil { // a crash came before the rename
			return false, err
		}
	}
	if info.Size() < shrinkAbove {
		return false, nil
	}
	if pending, err := pendingWAL(path); err != nil || pending {
		return false, err
	}
	for _, suffix := range []string{damagedSuffix, uncleanSuffix, keptSuffix, "-journal"} {
		if found, err := exists(path + suffix); err != nil || found {
			if found {
				log.Printf("queue: this start does not look for waste in the database, because %s exists", path+suffix)
			}
			return false, err
		}
	}
	tried := path + triedSuffix
	if mark, err := os.Stat(tried); err == nil && diskClock.Now().Sub(mark.ModTime()) < tryAgain {
		// It may have met damage before it ended, so this start must not count
		// on an earlier check.
		return false, fmt.Errorf("an earlier rebuild did not finish (%s)", tried)
	}
	start := diskClock.Now()
	old, err := sqlitePath(path)
	if err != nil {
		return false, err
	}
	c := quietsql.Open(sqliteDSN(old, "mode=rw"))
	defer c.Close()
	c.SetMaxOpenConns(1)
	var size, waste, pageSize int64
	var appID, version int
	if err := c.QueryRowContext(ctx, `SELECT page_count*page_size, freelist_count*page_size, page_size, application_id, user_version
		FROM pragma_page_count, pragma_freelist_count, pragma_page_size, pragma_application_id, pragma_user_version`).Scan(&size, &waste, &pageSize, &appID, &version); err != nil {
		return false, err
	}
	var logged, moving bool
	if err := c.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='changes'), EXISTS(SELECT 1 FROM sqlite_schema WHERE name='migration_pins')`).Scan(&logged, &moving); err != nil || !logged {
		return false, err
	}
	if moving { // a move to the paged queue compares the whole change log
		if err := c.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM migration_pins)").Scan(&moving); err != nil || moving {
			return false, err
		}
	}
	// Measuring every row of a large log takes longer than the copy. Row
	// numbers rise without gaps, so evenly spaced ones stand for the rest.
	var rows int64
	var each float64
	const sample = 1000
	if err := c.QueryRowContext(ctx, `WITH ends(first, held) AS (SELECT coalesce(min(rowid),0), coalesce(max(rowid)-min(rowid)+1,0) FROM changes),
		pick(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM pick WHERE i<?1-1)
		SELECT held, coalesce((SELECT avg(coalesce((SELECT octet_length(data) FROM changes WHERE rowid=first+i*held/?1),0)) FROM pick),0) FROM ends`, sample).Scan(&rows, &each); err != nil {
		return false, err
	}
	waste += int64(each * float64(rows))
	if waste < shrinkAbove || waste < size/2 {
		return false, nil
	}
	free, _, err := localfs.Usage(filepath.Dir(path))
	if err != nil {
		return false, err
	}
	if keep := uint64(max(size-waste, size/20)); free < 2*keep {
		return false, fmt.Errorf("a smaller copy needs %d free bytes, and %d are free", 2*keep, free)
	}
	if err := c.Close(); err != nil {
		return false, err
	}
	log.Printf("queue: rebuilding the database: about %d of its %d MiB are waste", waste>>20, size>>20)

	if err := localfs.WriteDurable(tried, []byte("a rebuild began and has not succeeded\n")); err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, RemoveCopy(next)) }() // renamed when done
	if err := createPrivate(next); err != nil {
		return false, err
	}
	file, err := sqlitePath(next)
	if err != nil {
		return false, err
	}
	// Without a journal or syncs: this file counts only once it is whole.
	n := quietsql.Open(sqliteDSN(file, fmt.Sprintf("mode=rw&_pragma=page_size(%d)&_pragma=journal_mode(OFF)&_pragma=synchronous(OFF)&_pragma=cache_size(-65536)", pageSize)))
	defer n.Close()
	n.SetMaxOpenConns(1)
	if _, err := n.ExecContext(ctx, "ATTACH ? AS old", sqliteDSN(old, "mode=rw")); err != nil {
		return false, err
	}
	if err := copyRows(ctx, n); err != nil {
		return false, err
	}
	if _, err := n.ExecContext(ctx, fmt.Sprintf("PRAGMA main.application_id=%d; PRAGMA main.user_version=%d", appID, version)); err != nil {
		return false, err
	}
	if err := structure(ctx, n, "main.quick_check(1)"); err != nil {
		return false, err
	}
	// The last connection to the old file removes its WAL and the WAL's index.
	// SQLite would use ones still there for the new file.
	if err := n.Close(); err != nil {
		return false, err
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if found, err := exists(path + suffix); err != nil || found {
			return false, errors.Join(err, errors.New("another process is reading the database"))
		}
	}
	f, err := os.OpenFile(next, os.O_RDWR, 0)
	if err != nil {
		return false, err
	}
	info, err = f.Stat()
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return false, err
	}
	// The new file has not passed a full check. The old one keeps a name
	// until it has, and there is a database at path at every moment.
	if err := os.Remove(path + checkedSuffix); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := os.Link(path, kept); err != nil {
		return false, fmt.Errorf("keep the old database: %w", err)
	}
	if err := errors.Join(localfs.SyncParent(kept), localfs.RenameDurable(next, path)); err != nil {
		return false, err
	}
	if err := os.Remove(tried); err != nil {
		log.Printf("queue: cannot remove the mark of an unfinished rebuild: %v", err)
	}
	log.Printf("queue: rebuilt the database in %s: %d MiB, was %d; the old file stays until the new one has passed a full check", diskClock.Now().Sub(start).Round(time.Millisecond), info.Size()>>20, size>>20)
	return true, nil
}

// copyRows fills the empty main database with everything in old except the
// change log.
func copyRows(ctx context.Context, c *sql.DB) error {
	tx, err := c.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	type object struct{ kind, name, sql string }
	var all []object
	rows, err := tx.QueryContext(ctx, `SELECT type, name, sql FROM old.sqlite_schema WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite\_%' ESCAPE '\' ORDER BY rowid`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var o object
		if err := rows.Scan(&o.kind, &o.name, &o.sql); err != nil {
			return errors.Join(err, rows.Close())
		}
		all = append(all, o)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	// A table missing from a damaged list of tables would go unnoticed.
	for _, table := range append(PagedTables(), "meta", manifests, "receipts") {
		if !slices.ContainsFunc(all, func(o object) bool { return o.kind == "table" && o.name == table }) {
			return fmt.Errorf("it has no table %s yet", table)
		}
	}
	for _, o := range all {
		if o.kind != "table" {
			continue
		}
		if _, err := tx.ExecContext(ctx, o.sql); err != nil {
			return fmt.Errorf("create %s: %w", o.name, err)
		}
		if o.name == "changes" {
			continue
		}
		if err := copyTable(ctx, tx, o.name); err != nil {
			return fmt.Errorf("copy %s: %w", o.name, err)
		}
	}
	// Numbers of pruned rows must not come back.
	if _, err := tx.ExecContext(ctx, "DELETE FROM main.sqlite_sequence; INSERT INTO main.sqlite_sequence(rowid,name,seq) SELECT rowid,name,seq FROM old.sqlite_sequence"); err != nil {
		return err
	}
	for _, o := range all { // after the rows: indexes build faster, triggers stay quiet
		if o.kind == "table" {
			continue
		}
		if _, err := tx.ExecContext(ctx, o.sql); err != nil {
			return fmt.Errorf("create %s: %w", o.name, err)
		}
	}
	return tx.Commit()
}

// copyTable copies a table and proves that no row stayed behind. A page the
// table has lost takes its rows out of every read of the table, so what counts
// is the table's indexes: SQLite first compares each with the table, and each
// must then hold as many rows as were copied.
func copyTable(ctx context.Context, tx *sql.Tx, table string) error {
	if err := structure(ctx, tx, "old.integrity_check('"+table+"')"); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, "SELECT name, type='INTEGER' AND pk=1 AND (SELECT count(*) FROM pragma_table_xinfo(?1,'old') WHERE pk>0)=1 FROM pragma_table_xinfo(?1,'old') WHERE hidden=0 ORDER BY cid", table)
	if err != nil {
		return err
	}
	names := []string{"rowid"}
	for rows.Next() {
		var name string
		var alias bool // another name for rowid
		if err := rows.Scan(&name, &alias); err != nil {
			return errors.Join(err, rows.Close())
		}
		if !alias {
			names = append(names, `"`+name+`"`)
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	list, where := strings.Join(names, ","), ""
	if slices.Contains(summed, table) {
		where = " WHERE sum IS " + rowSum(table, "")
	}
	// NOT INDEXED reads every row, even one its index has lost.
	res, err := tx.ExecContext(ctx, "INSERT INTO main."+table+"("+list+") SELECT "+list+" FROM old."+table+" NOT INDEXED"+where+" ORDER BY rowid")
	if err != nil {
		return err
	}
	copied, err := res.RowsAffected()
	if err != nil {
		return err
	}
	var held int64
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM old."+table+" NOT INDEXED").Scan(&held); err != nil {
		return err
	}
	if held != copied {
		return fmt.Errorf("%w: %d of %d rows match their checksum", ErrCorrupt, copied, held)
	}
	rows, err = tx.QueryContext(ctx, "SELECT name FROM pragma_index_list(?,'old') WHERE partial=0", table)
	if err != nil {
		return err
	}
	var indexes []string
	for rows.Next() {
		var index string
		if err := rows.Scan(&index); err != nil {
			return errors.Join(err, rows.Close())
		}
		indexes = append(indexes, index)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if len(indexes) == 0 && copied > 0 {
		return errors.New("it has no index that proves every row was copied")
	}
	for _, index := range indexes {
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM old."+table+` INDEXED BY "`+index+`"`).Scan(&held); err != nil {
			return err
		}
		if held != copied {
			return fmt.Errorf("%w: copied %d rows, and index %s holds %d", ErrCorrupt, copied, index, held)
		}
	}
	return nil
}

func exists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// pendingWAL reports commits that a clean stop would have folded into the
// database: the last process was killed.
func pendingWAL(path string) (bool, error) {
	info, err := os.Stat(path + "-wal")
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil && info.Size() > 0, err
}
