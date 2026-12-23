package store

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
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
		_, err := tx.Exec(Logs, "n>1")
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
	tables := append(PagedTables(), manifests, "receipts", "sqlite_sequence", "sqlite_schema")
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
				}
				if len(got) != len(was[table]) {
					t.Fatalf("%d tables, indexes and triggers, want %d", len(got), len(was[table]))
				}
				continue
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
	c, err := checker(path, "mode=rw&_pragma=writable_schema(1)")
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
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("backup: %v", err)
		}
	default:
		t.Fatal("the backup outlived the database")
	}
	pending, err := pendingWAL(path)
	if _, stat := os.Stat(stage); err != nil || pending || !errors.Is(stat, os.ErrNotExist) {
		t.Fatalf("left a WAL (%v) or a copy: %v %v", pending, stat, err)
	}
}
