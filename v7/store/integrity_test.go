package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/testhost"
)

func openTest(t *testing.T, path string) *DB {
	t.Helper()
	d, err := Open(path, contract.NewFakeClock(time.Unix(1000, 0)))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func write(t *testing.T, d *DB, fn func(*Tx) error) {
	t.Helper()
	if _, err := d.Write(fn); err != nil {
		t.Fatal(err)
	}
}

// flip changes one byte of every stored copy of old, on the disk itself.
func flip(t *testing.T, path, old, new string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(old)) {
		t.Fatalf("%q is not in the database file", old)
	}
	if err := os.WriteFile(path, bytes.ReplaceAll(raw, []byte(old), []byte(new)), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestFlippedByteStopsTheQueue(t *testing.T) {
	inputs, err := ShareInputs(contract.FileManifest{"INPUT-A": {SizeBytes: 1}})
	if err != nil {
		t.Fatal(err)
	}
	fill := func(tx *Tx) error {
		if err := tx.PutInputs(inputs); err != nil {
			return err
		}
		if err := tx.Put(Settings, "machine", "MACHINE-A"); err != nil {
			return err
		}
		if err := tx.Put(Attempts, "job/1", "ATTEMPT-A", "OWNER-A", true); err != nil {
			return err
		}
		_, err := tx.Append(Logs, "LOGLINE-A", "job", 1)
		return err
	}
	for _, c := range []struct{ name, old, new string }{
		{"data", "MACHINE-A", "MACHINE-B"},
		{"append-only data", "LOGLINE-A", "LOGLINE-B"},
		{"index column", "OWNER-A", "OWNER-B"}, // both the row and its index: SQLite sees nothing wrong
		{"shared inputs", "INPUT-A", "INPUT-B"},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "queue.db")
			d := openTest(t, path)
			write(t, d, fill)
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			flip(t, path, c.old, c.new)
			// Nothing reads the row: the check beside the queue finds it, at
			// the earliest while the queue is still opening.
			longAgo := time.Now().Add(-2 * checkEvery)
			if err := os.Chtimes(path+checkedSuffix, longAgo, longAgo); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			d, err := Open(path, contract.NewFakeClock(time.Unix(1000, 0)))
			if err == nil {
				select {
				case <-d.Damaged():
				case <-time.After(20 * time.Second):
					t.Error("the damage was not found")
				}
				err = errors.Join(d.Err(), d.Close())
			}
			if !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "row") {
				t.Fatalf("damage: %v", err)
			}
			// It does not serve again until the database is sound.
			if _, err := Open(path, contract.NewFakeClock(time.Unix(1000, 0))); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("opened a damaged database: %v", err)
			}
			flip(t, path, c.new, c.old)
			for range 2 {
				d = openTest(t, path)
				if err := d.Verify(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := os.Stat(path + damagedSuffix); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the damage record is still there: %v", err)
			}
		})
	}

	// A row damaged while the queue runs stops it at the read that meets it.
	for _, c := range []struct {
		row, old, new string
		read          func(*Tx) error
	}{
		{`settings row "machine"`, "MACHINE-A", "MACHINE-B", func(tx *Tx) error {
			var v string
			_, err := tx.Get(Settings, "machine", &v)
			return err
		}},
		{"manifests row", "INPUT-A", "INPUT-B", func(tx *Tx) error { _, err := tx.inputs(inputs.ID); return err }},
	} {
		t.Run("running, "+c.row, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "queue.db")
			d := openTest(t, path)
			write(t, d, fill)
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			// This record moves the full check before serving, so only the
			// read is left to find the damage.
			if err := os.WriteFile(path+damagedSuffix, []byte("test"), 0o600); err != nil {
				t.Fatal(err)
			}
			d = openTest(t, path)
			defer d.Close()
			flip(t, path, c.old, c.new)
			d.r.SetMaxIdleConns(0) // the next read has no page cache
			d.r.SetMaxIdleConns(2)
			if err := d.Read(c.read); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), c.row) {
				t.Fatalf("read a damaged row: %v", err)
			}
			select {
			case <-d.Damaged():
			default:
				t.Fatal("damage was not announced")
			}
			if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "other", 1) }); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("a damaged queue accepted a write: %v", err)
			}
			if err := d.Read(func(*Tx) error { return nil }); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("a damaged queue served a read: %v", err)
			}
		})
	}
}

func TestSecondProcessRefused(t *testing.T) {
	if path := os.Getenv("STORE_TEST_SECOND"); path != "" {
		_, err := Open(path, contract.SystemClock{})
		if !errors.Is(err, ErrInUse) {
			t.Fatalf("second process: %v", err)
		}
		return
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "queue.db")
	d := openTest(t, path)
	alias := filepath.Join(dir, "alias.db")
	if err := os.Symlink(path, alias); err != nil {
		t.Logf("no symlinks here: %v", err)
		alias = path
	}
	for _, name := range []string{path, alias} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestSecondProcessRefused$")
		cmd.Env = append(os.Environ(), "STORE_TEST_SECOND="+name)
		testhost.InheritSlot(cmd)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := openTest(t, path).Close(); err != nil {
		t.Fatal(err)
	}
}

// A ".." in a link means the folder above where the links before it lead.
func TestALinkedQueueIsTheOneTheSystemOpens(t *testing.T) {
	root := t.TempDir()
	home, real := filepath.Join(root, "home"), filepath.Join(root, "real", "queue.db")
	for _, dir := range []string{home, filepath.Join(root, "real", "deep")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{real, filepath.Join(root, "queue.db")} { // the second is where a plain join leads
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(home, "queue.db")
	if err := errors.Join(os.Symlink(filepath.Join("real", "deep"), filepath.Join(root, "alias")),
		os.Symlink(filepath.FromSlash("../alias/../queue.db"), link)); err != nil {
		t.Skip(err) // Windows may not allow it
	}
	want, err := filepath.EvalSymlinks(real)
	if err != nil {
		t.Fatal(err)
	}
	c, err := Take(link)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.path != want {
		t.Fatalf("claimed %s, want %s", c.path, want)
	}
}

// A process being started holds a copy of every open file until it runs its
// own program. That copy must not keep a closed queue locked.
func TestReopenWhileProcessesStart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	stop := make(chan struct{})
	ready := make(chan struct{}, 4)
	var starting sync.WaitGroup
	for range cap(ready) {
		starting.Go(func() {
			first := true
			for {
				select {
				case <-stop:
					return
				default:
				}
				cmd := exec.Command(os.Args[0], "-test.run=^$")
				testhost.InheritSlot(cmd)
				err := cmd.Run()
				if first {
					ready <- struct{}{}
					first = false
				}
				if err != nil {
					t.Errorf("run test subprocess: %v", err)
					return
				}
			}
		})
	}
	defer starting.Wait()
	defer close(stop)
	for range cap(ready) {
		<-ready
	}
	for n := range 200 {
		lock, err := lockDatabase(path)
		if err != nil {
			t.Fatalf("after %d reopens: %v", n, err)
		}
		if err := lock.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// before is the schema every release up to 600232374 created.
func before(t *testing.T, path string) *sql.DB {
	t.Helper()
	old, err := sql.Open("sqlite", sqliteDSN(nil, path, "mode=rwc&_pragma=journal_mode(WAL)"))
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range schema() {
		if i := strings.Index(stmt, ", sum BLOB GENERATED"); i >= 0 {
			stmt = stmt[:i] + stmt[strings.Index(stmt, ") STORED")+len(") STORED"):]
		}
		if _, err := old.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	return old
}

func TestDatabaseWithoutChecksumsOpens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	old := before(t, path)
	for _, stmt := range []string{
		`INSERT INTO meta VALUES('seq',7)`,
		`INSERT INTO settings(rowid,id,data) VALUES(40,'a','"kept"')`,
		`INSERT INTO attempts(id,data,job,live) VALUES('j/1','{}','j',1)`,
		`INSERT INTO logs(n,data,job,at) VALUES(5,'"line"','j',1),(9,'"pruned"','j',1)`,
		`DELETE FROM logs WHERE n=9`,
		`INSERT INTO changes VALUES(7,0,1,'settings','a','put','"kept"')`,
		`CREATE TRIGGER queue_handed_off BEFORE INSERT ON meta WHEN NEW.key='fence' BEGIN SELECT RAISE(ABORT,'queue handed off'); END`,
	} {
		if _, err := old.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second open finds the work done
		d := openTest(t, path)
		if err := d.Read(func(tx *Tx) error {
			var v string
			if ok, err := tx.Get(Settings, "a", &v); err != nil || !ok || v != "kept" {
				t.Errorf("settings: %q %v %v", v, ok, err)
			}
			if n, err := tx.Count(Settings, "rowid=40"); err != nil || n != 1 {
				t.Errorf("row number moved: %d %v", n, err)
			}
			if n, err := tx.Count(Attempts, "job='j' AND live=1"); err != nil || n != 1 {
				t.Errorf("attempts: %d %v", n, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var changes []Commit
		err := d.VisitChanges(context.Background(), 6, d.Seq(), func(row Commit) bool {
			changes = append(changes, row)
			return true
		})
		if err != nil || len(changes) != 1 || changes[0].Seq != 7 || len(changes[0].Changes) != 1 {
			t.Fatalf("changes: %+v %v", changes, err)
		}
		change := changes[0].Changes[0]
		if change.Table != Settings || change.ID != "a" || change.Op != "put" || string(change.Data) != `"kept"` {
			t.Fatalf("stored change did not survive: %+v", change)
		}
		if _, err := d.w.Exec("INSERT INTO meta VALUES('fence',1)"); err == nil {
			t.Fatal("the handoff fence was dropped")
		}
		if err := d.Verify(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
	d := openTest(t, path)
	defer d.Close()
	write(t, d, func(tx *Tx) error {
		if n, err := tx.Append(Logs, "next", "j", 2); err != nil || n != 10 {
			t.Errorf("log number %d after pruned row 9: %v", n, err)
		}
		return nil
	})
	if d.Seq() <= 7 {
		t.Fatalf("sequence went back to %d", d.Seq())
	}
}
