package store

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Nothing the queue writes on another machine, or sends it, may be readable:
// what jobs say, and also names, keys, paths, table names and what was deleted.
// The queue reads back just what it wrote, and any SQLite program can once the
// owner turns this off.
func TestASealedQueueSaysNothing(t *testing.T) {
	key, err := NewSeal(NewSealKey())
	if err != nil {
		t.Fatal(err)
	}
	c, err := Take(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	write := func(d *DB, n int) {
		t.Helper()
		secret := func(what string) string { return fmt.Sprintf("secret-%s-%d-", what, n) + strings.Repeat("x", 3000) }
		if _, err := d.Write(func(tx *Tx) error {
			job := &Job{ID: fmt.Sprint("secret-id-", n), State: contract.StateQueued, Spec: contract.Spec{Project: "secret-project", Name: secret("name"), SubmissionKey: secret("key"), Environment: contract.Environment{Files: map[string][]byte{secret("lock"): nil}},
				Run: contract.RunSpec{Command: []string{secret("command")}, Env: map[string]string{"sealed": secret("env")}}}}
			_, err := tx.Append(Logs, LogRow{Job: job.ID, Attempt: 1, Text: secret("log")}, job.ID, int64(n))
			return errors.Join(err, tx.PutJob(job), tx.Put(Receivers, secret("receiver"), contract.Receiver{URL: secret("url")}))
		}); err != nil {
			t.Fatal(err)
		}
	}
	first, err := c.Open(contract.SystemClock{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	write(first, 0)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(c.File())
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	run := filepath.Join(dir, "queue.db")
	copied, err := c.Rewrite(c.File(), key)
	if err == nil {
		err = os.Rename(copied, run)
	}
	made := time.Unix(1e9, 0)
	if err := errors.Join(err, os.Chtimes(run, made, made)); err != nil {
		t.Fatal(err)
	}
	var sent bytes.Buffer
	d, err := c.openShipped(contract.SystemClock{}, &Shipping{File: run, Made: made,
		Begin: func() (func(Pages, error) error, error) {
			return func(p Pages, err error) error { sent.Write(p.Data); return err }, nil
		},
		Settle: func() func() error { return func() error { return nil } }})
	if err != nil {
		t.Fatal(err)
	}
	const rows = 400 // enough to use the WAL again
	for n := 1; n < rows; n++ {
		write(d, n)
		if n%3 == 0 { // freed pages, and rows that move
			if _, err := d.Write(func(tx *Tx) error {
				_, err := tx.Expire(Logs, "job=?", fmt.Sprint("secret-id-", n-1))
				return err
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	backup := filepath.Join(dir, "backup.db")
	if _, err := d.Backup(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(func(tx *Tx) error {
		return tx.Put(Settings, "after-backup", "secret-after-backup")
	}); err != nil {
		t.Fatal(err)
	}
	if seq, err := d.RefreshBackup(t.Context(), backup); err != nil || seq != d.Seq() {
		t.Fatalf("refresh sealed backup at sequence %d, want %d: %v", seq, d.Seq(), err)
	}
	if err := d.Verify(t.Context()); err != nil {
		t.Fatal(err)
	}
	// As sorting much would, had it to use the disk.
	if _, err := d.r.Exec("SELECT data FROM (SELECT data FROM logs UNION ALL SELECT data FROM jobs) ORDER BY data"); err != nil {
		t.Error(err)
	}
	// Use longer plaintext markers. Short words can appear by chance in
	// the many megabytes of ciphertext scanned below.
	markers := []string{"secret-", "CREATE TABLE ", "CREATE INDEX ", `"state":"queued"`, sqliteIs}
	said := func(what string, data []byte) (n int) {
		for _, marker := range markers {
			if at := bytes.Index(data, []byte(marker)); at >= 0 {
				n++
				if what != "" {
					t.Errorf("%s says %q at %d", what, marker, at)
				}
			}
		}
		return n
	}
	if n := said("", before); n != len(markers) {
		t.Fatalf("found %d of %d plaintext markers in the unsealed database", n, len(markers))
	}
	if sent.Len() < rows*sealedPage {
		t.Fatalf("only %d bytes were sent", sent.Len())
	}
	said("what is sent", sent.Bytes())
	names, err := filepath.Glob(filepath.Join(dir, "*"))
	if err != nil || len(names) != 4 { // with the WAL and its index
		t.Fatal(names, err)
	}
	for _, name := range names {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		said(filepath.Base(name), data)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// Without the key it is refused, and not taken for a damaged one.
	sealsMu.Lock()
	delete(seals, key.ID())
	sealsMu.Unlock()
	if _, err := OpenReader(run); !errors.Is(err, ErrSealed) {
		t.Errorf("opened without the key: %v", err)
	}
	if _, err := OpenPlain(run); !errors.Is(err, ErrSealed) {
		t.Errorf("read without the key: %v", err)
	}
	if id, err := KeyID(run); id != key.ID() || err != nil {
		t.Fatalf("it asks for the key %q, want %q: %v", id, key.ID(), err)
	}
	seals[key.ID()] = key

	// Readable again, for a program that knows nothing of this.
	for _, file := range []string{run, backup} {
		plain, err := c.Rewrite(file, nil)
		if err != nil {
			t.Fatal(err)
		}
		db, err := sql.Open("sqlite", "file:"+plain)
		if err != nil {
			t.Fatal(err)
		}
		var check string
		var jobs, last int
		if err := errors.Join(db.QueryRow("PRAGMA integrity_check").Scan(&check),
			db.QueryRow("SELECT count(*), max(json_extract(data,'$.spec.run.env.sealed') LIKE 'secret-env-399-%') FROM jobs").Scan(&jobs, &last), db.Close()); err != nil {
			t.Fatal(err)
		}
		if check != "ok" || jobs != rows || last != 1 {
			t.Errorf("%s: %s, %d jobs of %d, the last one %d", filepath.Base(file), check, jobs, rows, last)
		}
	}
	// A copy of what nobody changed is the same file.
	copied, err = c.Rewrite(c.File(), key)
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenPlain(copied)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if after, err := io.ReadAll(r); err != nil || !bytes.Equal(before, after) {
		t.Errorf("the queue isn't what it was: %v", err)
	}
}
