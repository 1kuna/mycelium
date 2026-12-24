package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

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
	if err := os.Mkdir(c.Dir(), 0o700); err != nil {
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
	try("folder", os.Mkdir(c.Dir(), 0o700))
	try("second name", os.Link(path, c.Data()))
	open("+")
	try("clean up", c.Plain())
	open("++")

	// The file is back in its place, and the folder still there.
	try("folder", os.Mkdir(c.Dir(), 0o700))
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
