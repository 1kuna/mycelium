package quietsql

import (
	"context"
	"database/sql"
	"math/rand/v2"
	"path/filepath"
	"testing"
	"time"
)

// Queries whose context ends mid-transaction leave no read open: a passive
// checkpoint afterwards covers every frame. With sql.Open the same loop
// leaves the WAL pinned (12-14: 33 of 1650 frames).
func TestCancelledQueriesLeaveWALCheckpointable(t *testing.T) {
	checkpointed(t, Open)
}

func checkpointed(t *testing.T, open func(string) *sql.DB) {
	db := open("file:" + filepath.Join(t.TempDir(), "x.db") + "?_pragma=journal_mode(WAL)&_pragma=wal_autocheckpoint(0)")
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("CREATE TABLE f(k INTEGER PRIMARY KEY, v BLOB)"); err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		if _, err := db.Exec("INSERT INTO f VALUES(?, randomblob(500))", i); err != nil {
			t.Fatal(err)
		}
	}
	read := func(ctx context.Context) error {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return err
		}
		defer tx.Rollback()
		for k := range 200 {
			var v []byte
			if err := tx.QueryRowContext(ctx, "SELECT v FROM f WHERE k>=? ORDER BY k LIMIT 1", k*5).Scan(&v); err != nil {
				return err
			}
		}
		return nil
	}
	start := time.Now()
	if err := read(t.Context()); err != nil {
		t.Fatal(err)
	}
	whole := time.Since(start)
	cancelled := 0
	for range 200 {
		ctx, cancel := context.WithTimeout(t.Context(), rand.N(whole))
		if err := read(ctx); err != nil {
			cancelled++
		}
		cancel()
		if _, err := db.Exec("INSERT INTO f(v) VALUES(randomblob(8192))"); err != nil {
			t.Fatal(err)
		}
	}
	var busy, frames, done int64
	if err := db.QueryRow("PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &done); err != nil {
		t.Fatal(err)
	}
	if cancelled == 0 || done != frames {
		t.Fatalf("%d cancelled reads; a reader still pins the WAL: %d of %d frames checkpointed", cancelled, done, frames)
	}
}
