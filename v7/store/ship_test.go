package store

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/internal/quietsql"
)

// The writer's connection is renewed after a failed commit. With no other one
// open, SQLite would then fold the WAL into the file and start another, and
// the next commit's pages would not be found.
func TestARenewedWriterStillShips(t *testing.T) {
	pages := 0
	_, d := shipped(t, &Shipping{Begin: func() (func(Pages, error) error, error) {
		return func(p Pages, err error) error { pages = len(p.No); return err }, nil
	}})
	defer d.Close()
	for i := range 3 {
		d.renewWriter()
		if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "a", i) }); err != nil || pages == 0 {
			t.Fatalf("shipped %d pages: %v", pages, err)
		}
	}
}

// SQLite reuses the WAL once all of it is in the database file. What another
// program wrote could then be gone before anyone read it, and later pages would
// be shipped to copies that lack it.
func TestAnotherProgramsWriteEndsTheRun(t *testing.T) {
	const write = "DELETE FROM settings WHERE id='b'; PRAGMA wal_checkpoint"
	for name, tc := range map[string]struct {
		does   string
		renews bool // the queue's own connection, just before
		ends   bool
	}{
		"writes":                      {write, false, true},
		"writes to a new connection":  {write, true, true},
		"empties the WAL":             {"PRAGMA wal_checkpoint(TRUNCATE)", false, true},
		"reads":                       {"SELECT * FROM settings; PRAGMA wal_checkpoint", false, false},
		"reads with a new connection": {"SELECT * FROM settings; PRAGMA wal_checkpoint", true, false},
	} {
		t.Run(name, func(t *testing.T) {
			sent := 0
			_, d := shipped(t, &Shipping{Begin: func() (func(Pages, error) error, error) {
				return func(_ Pages, err error) error {
					if err == nil {
						sent++
					}
					return err
				}, nil
			}})
			defer d.Close()
			save(t, d, "a"+strings.Repeat("x", 100<<10))
			save(t, d, "b")
			before := sent
			if tc.renews {
				d.renewWriter()
			}
			other := quietsql.Open(sqliteDSN(d.path, "mode=rw"))
			_, err := other.Exec(tc.does)
			if err := errors.Join(err, other.Close()); err != nil {
				t.Fatal(err)
			}
			_, err = d.Write(func(tx *Tx) error { return tx.Put(Settings, "c", 1) })
			if ends := errors.Is(err, errUnsettled); ends != tc.ends || !ends && err != nil || ends != (sent == before) {
				t.Errorf("sent %d: %v", sent-before, err)
			}
			if tc.ends {
				<-d.Damaged()
			}
		})
	}
}

// A power cut may land between any two steps of turning the log on or off.
func TestTurningTheLogOnOrOffIsCutShort(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	c, err := Take(path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	try := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	open := func(want string) {
		t.Helper()
		d, err := c.Open(contract.SystemClock{}, nil)
		try("open", err)
		var got string
		try("read", d.Read(func(tx *Tx) error { _, err := tx.Get(Settings, "a", &got); return err }))
		if got != want {
			t.Fatalf("holds %q, want %q", got, want)
		}
		_, err = d.Write(func(tx *Tx) error { return tx.Put(Settings, "a", want+"+") })
		try("write", errors.Join(err, d.Close()))
	}
	open("")

	// Two names for one file, and the link not yet there. The file goes on as
	// it was.
	try("folder", c.MakeDir())
	try("second name", os.Link(path, c.Copy("1")))
	open("+")
	try("clean up", c.Plain(""))
	open("++")

	// The file is back in its place, and the folder still there.
	try("folder", c.MakeDir())
	try("ship", c.Ship("1"))
	try("mark", recordDamage(c.Reading(), errors.New("found")))
	try("rename", os.Rename(c.Copy("1"), path))
	try("clean up", c.Plain(""))
	if there, err := exists(path + damagedSuffix); !there {
		t.Errorf("the next start would trust a database that was found damaged: %v", err)
	}
	open("+++")
	if there, _ := exists(c.Dir()); there {
		t.Error("the folder is still there")
	}
}

// shipped opens a queue whose log is the test's.
func shipped(t *testing.T, s *Shipping) (*Claim, *DB) {
	t.Helper()
	c, err := Take(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	if s.Begin == nil {
		s.Begin = func() (func(Pages, error) error, error) { return func(_ Pages, err error) error { return err }, nil }
	}
	s.File, s.Settle = filepath.Join(t.TempDir(), "queue.db"), func() func() error { return func() error { return nil } }
	err = c.MakeDir()
	var d *DB
	if err == nil {
		d, err = c.Open(contract.SystemClock{}, s)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, d
}

func save(t *testing.T, d *DB, value string) {
	t.Helper()
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, value[:1], value) }); err != nil {
		t.Fatal(err)
	}
}

// Another program that reads the running queue's database must not be the last
// to leave it, or it takes away the WAL that the commits are read from.
func TestAnotherReaderLeavesTheWALAlone(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip(err)
	}
	c, d := shipped(t, &Shipping{})
	defer d.Close()
	save(t, d, "a"+strings.Repeat("x", 5*checkpointPages<<10))
	save(t, d, "b")
	if out, err := exec.Command(python, "-c", "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('SELECT count(*) FROM meta').fetchall(); c.close()", c.Reading()).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if _, err := os.Stat(d.path + "-wal"); err != nil {
		t.Error(err)
	}
	save(t, d, "c")
	if err := d.Verify(t.Context()); err != nil {
		t.Error(err)
	}
}

func TestAnotherFolderOfThatNameStays(t *testing.T) {
	c, err := Take(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	theirs := filepath.Join(c.Dir(), "queue.db")
	if err := errors.Join(os.Mkdir(c.Dir(), 0o700), os.WriteFile(theirs, []byte("theirs"), 0o600), c.Plain("")); err != nil {
		t.Fatal(err)
	}
	if err := c.MakeDir(); err == nil {
		t.Error("the log goes among someone else's files")
	}
	if _, err := os.Stat(theirs); err != nil {
		t.Error(err)
	}
}
