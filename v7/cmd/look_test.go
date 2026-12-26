package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// A look must not write to the running queue: SQLite opens a database that a
// query attaches for writing, whatever the first one was opened for.
func TestALookOnlyReads(t *testing.T) {
	t.Chdir(t.TempDir())
	db, err := filepath.Abs("queue.db")
	if err != nil {
		t.Fatal(err)
	}
	c, err := store.Take(db)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	d, err := c.Open(contract.SystemClock{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := d.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, "a", 1) }); err != nil {
		t.Fatal(err)
	}
	look := func(what, arg string) (string, error) {
		var out bytes.Buffer
		err := lookAtQueue(t.Context(), what, []string{"--db", "queue.db", arg}, &out, io.Discard)
		return out.String(), err
	}
	const count = "SELECT 'rows', count(*) FROM settings"
	before, err := look("read", count)
	if err != nil {
		t.Fatal(err)
	}
	for _, write := range []string{
		"DELETE FROM settings",
		"ATTACH '" + db + "' AS q; DELETE FROM q.settings",
		"VACUUM INTO 'copy.db'",
	} {
		if _, err := look("read", write); err == nil {
			t.Errorf("read did not refuse %s", write)
		}
	}
	if after, err := look("read", count); err != nil || after != before {
		t.Errorf("%q became %q: %v", before, after, err)
	}
	if _, err := look("read", "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n) SELECT zeroblob(1<<20) FROM n"); err == nil {
		t.Error("an answer may take all memory")
	}
	if _, err := os.Stat("copy.db"); err == nil {
		t.Error("read made a copy")
	}
	if _, err := look("copy", "copy.db"); err != nil {
		t.Error(err)
	}
	if err := store.RoomFor(1<<62, "copy.db"); err == nil {
		t.Error("a copy may fill the disk")
	}
}
