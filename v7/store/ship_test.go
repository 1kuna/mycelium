package store

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// The writer's connection is renewed after a failed commit. With no other one
// open, SQLite would then fold the WAL into the file and start another, and
// the next commit's pages would not be found.
func TestARenewedWriterStillShips(t *testing.T) {
	c, err := Take(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	d, err := c.Open(contract.SystemClock{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.MakeDir(); err != nil {
		t.Fatal(err)
	}
	if err := c.Ship(); err != nil {
		t.Fatal(err)
	}
	pages := 0
	d, err = c.Open(contract.SystemClock{}, &Shipping{
		Begin: func() (func(Pages, error) error, error) {
			return func(p Pages, err error) error { pages = len(p.No); return err }, nil
		},
		Settle: func() func() error { return func() error { return nil } },
		Based:  func() error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for i := range 3 {
		d.renewWriter()
		if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "a", i) }); err != nil || pages == 0 {
			t.Fatalf("shipped %d pages: %v", pages, err)
		}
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
	try("second name", os.Link(path, c.Data()))
	open("+")
	try("clean up", c.Plain())
	open("++")

	// The file is back in its place, and the folder still there.
	try("folder", c.MakeDir())
	try("ship", c.Ship())
	try("mark", recordDamage(c.Data(), errors.New("found")))
	try("rename", os.Rename(c.Data(), path))
	try("clean up", c.Plain())
	if there, err := exists(path + damagedSuffix); !there {
		t.Errorf("the next start would trust a database that was found damaged: %v", err)
	}
	open("+++")
	if there, _ := exists(c.Dir()); there {
		t.Error("the folder is still there")
	}
}

// shipped opens a queue whose log is the test's.
func shipped(t *testing.T, s *Shipping) *DB {
	t.Helper()
	c, err := Take(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := c.Open(contract.SystemClock{}, nil)
	if err == nil {
		err = errors.Join(d.Close(), c.MakeDir(), c.Ship())
	}
	if err == nil {
		s.Begin = func() (func(Pages, error) error, error) { return func(_ Pages, err error) error { return err }, nil }
		d, err = c.Open(contract.SystemClock{}, s)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return d
}

func save(t *testing.T, d *DB, value string) {
	t.Helper()
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, value[:1], value) }); err != nil {
		t.Fatal(err)
	}
}

// The queue stops while its checkpoint waits for a slow log. A commit the log
// doesn't have yet must not reach the file: a crash then would replay older
// pages over it.
func TestStoppingDuringACheckpointKeepsUnloggedCommitsOut(t *testing.T) {
	waits := make(chan chan struct{})
	d := shipped(t, &Shipping{Based: func() error { return nil }, Settle: func() func() error {
		return func() error { logged := make(chan struct{}); waits <- logged; <-logged; return nil }
	}})
	save(t, d, "a"+strings.Repeat("x", 5*shippedPages<<10)) // enough for a checkpoint
	first := <-waits
	save(t, d, "b not in the log yet")
	closed := make(chan error, 1)
	go func() { closed <- d.Close() }()
	time.Sleep(200 * time.Millisecond)
	close(first)
	second := <-waits // the first pass over the file is done
	file, err := os.ReadFile(d.path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(file, []byte("b not in the log yet")) {
		t.Error("the file holds a commit the log lacks")
	}
	close(second)
	for { // Close's own
		select {
		case last := <-waits:
			close(last)
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
			return
		}
	}
}

// Closing any descriptor of the file drops SQLite's locks on it. Another
// program that reads the database would then take itself for the last one.
func TestAnotherReaderLeavesTheWALAlone(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip(err)
	}
	based := make(chan struct{}, 10)
	d := shipped(t, &Shipping{Based: func() error { based <- struct{}{}; return nil }, Settle: func() func() error { return func() error { return nil } }})
	defer d.Close()
	save(t, d, "a"+strings.Repeat("x", 5*shippedPages<<10))
	<-based
	save(t, d, "b")
	if out, err := exec.Command(python, "-c", "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('SELECT count(*) FROM meta').fetchall(); c.close()", d.path).CombinedOutput(); err != nil {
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
	if err := errors.Join(os.Mkdir(c.Dir(), 0o700), os.WriteFile(theirs, []byte("theirs"), 0o600), c.Plain()); err != nil {
		t.Fatal(err)
	}
	if err := c.MakeDir(); err == nil {
		t.Error("the log goes among someone else's files")
	}
	if _, err := os.Stat(theirs); err != nil {
		t.Error(err)
	}
}
