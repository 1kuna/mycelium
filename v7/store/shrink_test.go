package store

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/startup"
)

// bloated is a queue database as releases left it that logged whole rows.
func bloated(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	write(t, d, func(tx *Tx) error {
		for _, id := range []string{"j1", "j2"} {
			if err := tx.PutJob(&Job{ID: id, State: contract.StateQueued, Fingerprint: strings.Repeat("REALROW-"+id, 500)}); err != nil {
				return err
			}
		}
		if err := tx.PutAttempt(&Attempt{Ref: contract.AttemptRef{Job: "j1", Attempt: 1}}); err != nil {
			return err
		}
		for range 3 {
			if _, err := tx.Append(Logs, "line", "j1", 1); err != nil {
				return err
			}
		}
		_, err := tx.Expire(Logs, "n>1")
		return err
	})
	for _, stmt := range []string{
		"UPDATE jobs SET rowid=40 WHERE id='j2'",
		"INSERT INTO changes(seq,n,at,tbl,id,op,data) WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<400) SELECT 100+i,0,1,'jobs','j1','put',zeroblob(10000) FROM c",
		"CREATE TRIGGER queue_handed_off BEFORE INSERT ON meta WHEN NEW.key='fence' BEGIN SELECT RAISE(ABORT,'queue handed off'); END",
	} {
		if _, err := d.w.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	limit := shrinkAbove
	shrinkAbove = 1 << 20
	t.Cleanup(func() { shrinkAbove = limit })
	return path
}

func TestStartShrinksABloatedDatabase(t *testing.T) {
	path := bloated(t)
	limit := shrinkAbove
	shrinkAbove = 1 << 40
	d := openTest(t, path)
	was := map[string][][]any{}
	tables := append(rowTables(), manifests, "sqlite_sequence", "sqlite_schema")
	for _, table := range tables {
		was[table] = tableRows(t, d, table)
	}
	id, seq := d.ID(), d.Seq()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	shrinkAbove = limit
	if err := os.WriteFile(path+".shrink", []byte("left by a crash"), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second start has nothing to do
		d = openTest(t, path)
		for _, table := range tables {
			got := tableRows(t, d, table)
			if table == "sqlite_schema" { // pages move
				for _, rows := range [][][]any{got, was[table]} {
					for _, row := range rows {
						row[0], row[4] = nil, nil
					}
					slices.SortFunc(rows, func(a, b []any) int {
						return cmp.Compare(a[2].(string), b[2].(string)) // object names
					})
				}
			}
			if !reflect.DeepEqual(got, was[table]) {
				t.Fatalf("%s changed\ngot  %v\nwant %v", table, got, was[table])
			}
		}
		if d.ID() != id || d.Seq() != seq || len(tableRows(t, d, "changes")) != 0 {
			t.Fatalf("queue %d at %d, want %d at %d", d.ID(), d.Seq(), id, seq)
		}
		if _, err := d.w.Exec("INSERT INTO meta VALUES('fence',1)"); err == nil {
			t.Fatal("the handoff fence was dropped")
		}
		if err := errors.Join(d.Verify(t.Context()), d.Close()); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Stat(path); err != nil || info.Size() >= 1<<20 || info.Mode().Perm()&0o077 != 0 && os.PathSeparator == '/' {
			t.Fatalf("file %v %v", info, err)
		}
	}
	if left, _ := filepath.Glob(path + ".shrink*"); len(left) != 0 {
		t.Fatalf("left %v", left)
	}
}

// A rebuild must not give a damaged row a new, valid checksum.
func TestShrinkRefusesADamagedRow(t *testing.T) {
	path := bloated(t)
	flip(t, path, "REALROW-j1", "REALROW-jX")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, contract.SystemClock{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("opened a damaged database: %v", err)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("the damaged database was replaced or changed: %v", err)
	}
}

// Only a crash makes a start check the structure before it serves.
func TestStartChecksStructureAfterACrash(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	write(t, d, func(tx *Tx) error { return tx.PutAttempt(&Attempt{Ref: contract.AttemptRef{Job: "job", Attempt: 1}}) })
	d.markChecked()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if pending, err := pendingWAL(path); err != nil || pending {
		t.Fatalf("a clean stop looks like a crash: %v", err)
	}
	// An index that lost its row: no read of the row notices.
	c, err := checker(nil, path, "mode=rw&_pragma=writable_schema(1)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec("UPDATE sqlite_schema SET rootpage=(SELECT rootpage FROM sqlite_schema WHERE name='logs_job') WHERE name='attempts_job'"); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	d = openTest(t, path) // stopped cleanly and checked lately
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+"-wal", []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, contract.NewFakeClock(time.Unix(1000, 0))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("served after a crash without a check: %v", err)
	}
}

// Stop does not wait for a backup to finish, and leaves no copy or WAL.
func TestCloseEndsABackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	write(t, d, func(tx *Tx) error { return tx.Put(Settings, "large", strings.Repeat("x", 80<<20)) })
	stage := path + ".copy"
	done := make(chan error, 1)
	go func() { _, err := d.Backup(context.Background(), stage); done <- err }()
	for { // until it copies: at its pace it needs over a second
		if info, err := os.Stat(stage); err == nil && info.Size() > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	pending, err := pendingWAL(path)
	if _, stat := os.Stat(stage); err != nil || pending || !errors.Is(stat, os.ErrNotExist) {
		t.Fatalf("left a WAL (%v) or a copy: %v %v", pending, stat, err)
	}
	// Close waits for Backup, whose caller publishes its result afterwards.
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("backup: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the backup caller did not report its result")
	}
}

// direct runs statements without the queue and returns the last one's number.
func direct(t *testing.T, path string, stmts ...string) (n int64) {
	t.Helper()
	c, err := checker(nil, path, "mode=rw")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i, stmt := range stmts {
		if i == len(stmts)-1 && strings.HasPrefix(stmt, "SELECT") {
			err = c.QueryRow(stmt).Scan(&n)
		} else {
			_, err = c.Exec(stmt)
		}
		if err != nil {
			t.Fatal(stmt, err)
		}
	}
	return n
}

// bloatedPages is bloated with a jobs table of many pages.
func bloatedPages(t *testing.T) string {
	t.Helper()
	path := bloated(t)
	limit := shrinkAbove
	shrinkAbove = 1 << 40
	d := openTest(t, path)
	write(t, d, func(tx *Tx) error {
		for i := range 300 {
			if err := tx.PutJob(&Job{ID: fmt.Sprintf("m%04d", i), State: contract.StateQueued, Fingerprint: strings.Repeat("Z", 700)}); err != nil {
				return err
			}
		}
		return nil
	})
	d.markChecked()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	shrinkAbove = limit
	return path
}

// damageJobs changes the root page of the jobs table, or its first leaf.
func damageJobs(t *testing.T, path string, change func(root, leaf []byte)) {
	t.Helper()
	size := direct(t, path, "SELECT page_size FROM pragma_page_size")
	at := (direct(t, path, "SELECT rootpage FROM sqlite_schema WHERE name='jobs'") - 1) * size
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	root := raw[at : at+size]
	if root[0] != 5 || binary.BigEndian.Uint16(root[3:]) < 3 {
		t.Fatal("jobs has too few pages")
	}
	leaf := int64(binary.BigEndian.Uint32(root[binary.BigEndian.Uint16(root[12:]):])-1) * size
	change(root, raw[leaf:leaf+size])
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func loseLeaf(root, _ []byte) { // its rows are missing from every read of the table
	n := binary.BigEndian.Uint16(root[3:])
	copy(root[12:], root[14:12+2*int(n)])
	binary.BigEndian.PutUint16(root[3:], n-1)
}

func zeroLeaf(_, leaf []byte) { clear(leaf) }

// A rebuild must not turn a database that lost rows into a sound one.
func TestShrinkRefusesADamagedPage(t *testing.T) {
	for name, damage := range map[string]func(root, leaf []byte){"lost": loseLeaf, "zeroed": zeroLeaf} {
		for _, state := range []string{"clean", damagedSuffix, "-wal"} {
			t.Run(name+" "+state, func(t *testing.T) {
				path := bloatedPages(t)
				damageJobs(t, path, damage)
				if state != "clean" {
					if err := os.WriteFile(path+state, []byte("x"), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				for range 2 {
					if _, err := Open(path, contract.SystemClock{}); !errors.Is(err, ErrCorrupt) {
						t.Fatalf("opened a damaged database: %v", err)
					}
				}
				info, err := os.Stat(path)
				if _, marked := os.Stat(path + damagedSuffix); err != nil || marked != nil || info.Size() < 4<<20 {
					t.Fatalf("replaced (%v) or not recorded: %v %v", info, marked, err)
				}
			})
		}
	}
}

// crashedCopy is what a killed process leaves: d's files with their WAL.
func crashedCopy(t *testing.T, path string) string {
	t.Helper()
	to := filepath.Join(t.TempDir(), "queue.db")
	for _, suffix := range []string{"", "-wal"} {
		data, err := os.ReadFile(path + suffix)
		if err == nil {
			err = os.WriteFile(to+suffix, data, 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if pending, err := pendingWAL(to); err != nil || !pending {
		t.Fatalf("no WAL to recover: %v", err)
	}
	return to
}

// The start after a crash checks the database and does not rebuild it.
func TestCrashedDatabaseKeepsItsSizeUntilACleanStart(t *testing.T) {
	path := bloated(t)
	limit := shrinkAbove
	shrinkAbove = 1 << 40
	d := openTest(t, path)
	d.stop() // no checkpoint may fold the WAL before it is copied
	d.background.Wait()
	write(t, d, func(tx *Tx) error { return tx.Put(Settings, "inwal", strings.Repeat("w", 9000)) })
	was := tableRows(t, d, Settings)
	crashed := crashedCopy(t, path)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	shrinkAbove = limit
	for start, small := range []bool{false, true} {
		d := openTest(t, crashed)
		if got := tableRows(t, d, Settings); !reflect.DeepEqual(got, was) {
			t.Errorf("start %d changed the rows of the WAL", start)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Stat(crashed); err != nil || info.Size() < 1<<20 != small {
			t.Fatalf("start %d left %d bytes: %v", start, info.Size(), err)
		}
	}
}

// A start that ends before its check has folded in the WAL, the crash's trace.
func TestCrashIsRememberedUntilACheckPasses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := openTest(t, path)
	d.stop()
	d.background.Wait()
	// The first start fails after it has opened the database.
	if _, err := d.w.Exec("DROP TABLE logs; CREATE VIEW logs AS SELECT 1 AS job"); err != nil {
		t.Fatal(err)
	}
	crashed := crashedCopy(t, path)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(crashed+checkedSuffix, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if d, err := Open(crashed, contract.SystemClock{}); err == nil {
		d.Close()
		t.Fatal("opened a database whose schema cannot be completed")
	}
	if pending, err := pendingWAL(crashed); err != nil || pending {
		t.Fatalf("the first start left the WAL: %v", err)
	}
	if _, err := os.Stat(crashed + checkedSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a check from before the crash still counts: %v", err)
	}
	direct(t, crashed, "DROP VIEW logs")
	d = openTest(t, crashed)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if found, err := exists(crashed + uncleanSuffix); err != nil || found {
		t.Fatalf("the crash is still recorded after a check passed: %v", err)
	}
	// Now with damage that only the check after a crash finds.
	if err := recordCrash(crashed); err != nil {
		t.Fatal(err)
	}
	c, err := checker(nil, crashed, "mode=rw&_pragma=writable_schema(1)")
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Exec("UPDATE sqlite_schema SET rootpage=(SELECT rootpage FROM sqlite_schema WHERE name='logs_job') WHERE name='attempts_job'")
	if err := errors.Join(err, c.Close()); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(crashed, contract.SystemClock{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("the second start skipped the check: %v", err)
	}
}

func TestOldFileStaysUntilTheNewOnePasses(t *testing.T) {
	path := bloated(t)
	// A crash just before the rename leaves the database under both names.
	if err := os.Link(path, path+keptSuffix); err != nil {
		t.Fatal(err)
	}
	old, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := shrink(t.Context(), path); err != nil || !done {
		t.Fatalf("shrink: %v %v", done, err)
	}
	if kept, err := os.ReadFile(path + keptSuffix); err != nil || !bytes.Equal(kept, old) {
		t.Fatalf("the old file is gone or changed: %v", err)
	}
	sound, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	flip(t, path, "REALROW-j2", "REALROW-jX")
	d, err := Open(path, contract.SystemClock{})
	if err == nil {
		select {
		case <-d.Damaged():
		case <-time.After(10 * time.Second):
			t.Fatal("no full check of the new file")
		}
		d.Close()
	} else if !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
	if kept, err := os.ReadFile(path + keptSuffix); err != nil || !bytes.Equal(kept, old) {
		t.Fatalf("the old file is gone or changed though the new one is damaged: %v", err)
	}
	if err := errors.Join(RemoveCopy(path), os.WriteFile(path, sound, 0o600)); err != nil {
		t.Fatal(err)
	}
	d = openTest(t, path)
	defer d.Close()
	for _, suffix := range []string{keptSuffix, damagedSuffix} {
		if found, err := exists(path + suffix); err != nil || found {
			t.Fatalf("%s stayed after a full check: %v", suffix, err)
		}
	}
}

// Tables this release does not know move as they are, or not at all.
func TestShrinkKeepsForeignTables(t *testing.T) {
	path := bloated(t)
	direct(t, path,
		`CREATE TABLE future(a, b TEXT, c BLOB, d REAL, e INTEGER, g AS (e*2) VIRTUAL, h AS (e*3) STORED, "odd col")`,
		`INSERT INTO future(rowid,a,b,c,d,e,"odd col") VALUES(7,NULL,NULL,NULL,NULL,NULL,NULL),(900,x'00ff',x'0102','t',1.5,'nope',1),(5000000000,1,'x',x'',2,3,-0.0)`,
		`CREATE INDEX "odd index" ON future(b)`,
		`CREATE UNIQUE INDEX future_a ON future(a) WHERE a IS NOT NULL`,
		`CREATE TABLE lower(k integer primary key, v UNIQUE)`, `INSERT INTO lower VALUES(5,'a'),(-9,x'ff')`,
		`CREATE TABLE added(x UNIQUE)`, `INSERT INTO added VALUES(1)`, `ALTER TABLE added ADD COLUMN y DEFAULT 'def'`,
		`CREATE VIEW seen AS SELECT a FROM future`,
		`CREATE TRIGGER copied AFTER INSERT ON future BEGIN INSERT INTO added(x) VALUES(99); END`,
		`PRAGMA user_version=41`)
	dump := func() (out []string) {
		c, err := checker(nil, path, "mode=rw")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		for _, q := range []string{
			`SELECT concat_ws('|',rowid,typeof(a),quote(a),typeof(b),quote(b),typeof(c),quote(c),typeof(d),quote(d),typeof(e),quote(e),quote(g),quote(h),typeof("odd col"),quote("odd col")) FROM future ORDER BY rowid`,
			"SELECT concat_ws('|',k,quote(v)) FROM lower ORDER BY k", "SELECT concat_ws('|',rowid,x,y) FROM added",
			"SELECT concat_ws('|',type,name,sql) FROM sqlite_schema WHERE name IN('seen','copied','future_a','odd index','future','lower','added') ORDER BY name",
			"SELECT user_version FROM pragma_user_version"} {
			rows, err := c.Query(q)
			if err != nil {
				t.Fatal(q, err)
			}
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					t.Fatal(err)
				}
				out = append(out, line)
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				t.Fatal(err)
			}
		}
		return out
	}
	// Nothing can prove that a copy of these is complete.
	for name, create := range map[string]string{
		"noindex": "CREATE TABLE noindex AS SELECT 1 AS x",
		"norowid": "CREATE TABLE norowid(k TEXT PRIMARY KEY) WITHOUT ROWID",
	} {
		direct(t, path, create)
		if done, err := shrink(t.Context(), path); done || err == nil || errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: shrink: %v %v", name, done, err)
		}
		if err := os.Remove(path + triedSuffix); err != nil {
			t.Fatal(err)
		}
		direct(t, path, "DROP TABLE "+name)
	}
	was := dump()
	if done, err := shrink(t.Context(), path); err != nil || !done {
		t.Fatalf("shrink: %v %v", done, err)
	}
	if got := dump(); !reflect.DeepEqual(got, was) {
		t.Fatalf("got  %q\nwant %q", got, was)
	}
}

func TestShrinkRefusesAMissingTable(t *testing.T) {
	path := bloated(t)
	direct(t, path, "DROP TABLE settings")
	if done, err := shrink(t.Context(), path); done || err == nil {
		t.Fatalf("shrink: %v %v", done, err)
	}
}

func TestShrinkBehindASymlink(t *testing.T) {
	path := bloated(t)
	link := filepath.Join(t.TempDir(), "queue.db")
	if err := os.Symlink(path, link); err != nil {
		t.Skip(err) // Windows may not allow it
	}
	d := openTest(t, link)
	if _, err := Open(path, contract.SystemClock{}); !errors.Is(err, ErrInUse) {
		t.Errorf("a second owner opened the database: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if to, err := os.Readlink(link); err != nil || to != path {
		t.Errorf("the link is now %q: %v", to, err)
	}
	if info, err := os.Stat(path); err != nil || info.Size() >= 1<<20 {
		t.Errorf("not rebuilt where it is: %v %v", info, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if d, err := Open(link, contract.SystemClock{}); err == nil {
		d.Close()
		t.Error("made an empty queue behind a link to a missing one")
	} else if startup.Passing(err) {
		t.Errorf("a start would wait for ever: %v", err)
	}
}

// SQLite shares the WAL's index with a reader of the old file by its name.
func TestShrinkLeavesADatabaseThatIsBeingRead(t *testing.T) {
	path := bloated(t)
	c, err := checker(nil, path, "mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var jobs, again int
	if err := c.QueryRow("SELECT count(*) FROM jobs").Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if done, err := shrink(t.Context(), path); done {
		t.Fatalf("replaced the database under a reader: %v", err)
	}
	d := openTest(t, path)
	if err := c.QueryRow("SELECT count(*) FROM jobs").Scan(&again); err != nil || again != jobs {
		t.Errorf("the reader finds %d jobs, had %d: %v", again, jobs, err)
	}
	if err := errors.Join(d.Verify(t.Context()), d.Close()); err != nil {
		t.Fatal(err)
	}
}

// The service manager starts a failed queue again within seconds, for ever.
func TestStartsDoNotRepeatLongWork(t *testing.T) {
	path := bloatedPages(t)
	sound, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	damageJobs(t, path, loseLeaf)
	refused := func(again bool) {
		t.Helper()
		_, err := Open(path, contract.SystemClock{})
		if !errors.Is(err, ErrCorrupt) || startup.Passing(err) || strings.Contains(err.Error(), "unchanged since") != again {
			t.Fatalf("want a refusal without a check: %v, got %v", again, err)
		}
	}
	age := func(suffix string) {
		t.Helper()
		if err := os.Chtimes(path+suffix, time.Time{}, time.Now().Add(-tryAgain)); err != nil {
			t.Fatal(err)
		}
	}
	refused(false)
	refused(true)
	refused(true)
	age(damagedSuffix) // the disk may have recovered
	refused(false)
	refused(true)
	if err := os.WriteFile(path, sound, 0o600); err != nil { // restored
		t.Fatal(err)
	}
	if err := os.Remove(path + damagedSuffix); err != nil {
		t.Fatal(err)
	}
	// A rebuild that killed its process left its mark.
	if err := os.WriteFile(path+triedSuffix, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if done, err := shrink(t.Context(), path); done || err == nil {
		t.Fatalf("a start would trust the last check after an unfinished rebuild: %v %v", done, err)
	}
	for _, small := range []bool{false, false, true} {
		if small {
			age(triedSuffix)
		}
		if err := openTest(t, path).Close(); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Stat(path); err != nil || info.Size() < 1<<20 != small {
			t.Fatalf("rebuilt: %v, want %v: %v", info.Size() < 1<<20, small, err)
		}
	}
	if found, err := exists(path + triedSuffix); err != nil || found {
		t.Fatalf("the mark stayed after a rebuild: %v", err)
	}
}

// tableRows reads a table with its SQLite types and rowids.
func tableRows(t *testing.T, d *DB, table string) [][]any {
	t.Helper()
	where := ""
	if table == "meta" {
		where = " WHERE key<>'queue'" // each database has its own ID
	}
	rows, err := d.r.Query("SELECT rowid, * FROM " + table + where + " ORDER BY rowid")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	fields, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out [][]any
	for rows.Next() {
		values := make([]any, len(fields))
		args := make([]any, len(fields))
		for i := range values {
			args[i] = &values[i]
		}
		if err := rows.Scan(args...); err != nil {
			t.Fatal(err)
		}
		for i, v := range values {
			if f, ok := v.(float64); ok {
				values[i] = math.Float64bits(f)
			}
		}
		out = append(out, values)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
