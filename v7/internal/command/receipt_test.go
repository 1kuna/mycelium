package command

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

func receiptDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		t.Fatal(err)
	}
	return db
}

func begin(t *testing.T, db *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	return tx
}

func stagedID(t *testing.T, epoch uint64, id string) Identity {
	t.Helper()
	var raw, record, recovered bytes.Buffer
	in, err := Capture(&raw, Request{Op: Pause, First: "job", Epoch: epoch, RetryID: id})
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Encode(&record, &raw, choices); err != nil {
		t.Fatal(err)
	}
	got, _, err := Decode(&recovered, &record)
	if err != nil {
		t.Fatal(err)
	}
	key, err := got.Identity(bytes.NewReader(recovered.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestCommandEpoch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "writer.db")
	snapshot := filepath.Join(t.TempDir(), "snapshot.db")
	db := receiptDB(t, path)
	if _, err := db.Exec(ReceiptSchema); err != nil {
		t.Fatal(err)
	}
	tx := begin(t, db)
	e, err := Issue(tx, 1, 100)
	if err != nil || e != (Epoch{1, 100}) {
		t.Fatalf("published first epoch: %+v %v", e, err)
	}
	if _, err := Issue(tx, 2, 99); !errors.Is(err, ErrEpoch) {
		t.Fatal("decreasing deadline")
	}
	second, err := Issue(tx, 2, 150)
	if err != nil || second != (Epoch{2, 150}) {
		t.Fatalf("published second epoch: %+v %v", second, err)
	}
	opaque := strings.Repeat("a", page) + "\x00end"
	id := stagedID(t, e.Number, opaque)
	next := stagedID(t, second.Number, opaque)
	first := Receipt{1, sha256.Sum256([]byte("submit/one")), 10}
	later := Receipt{1, sha256.Sum256([]byte("cancel/two")), 11}
	if err := id.Remember(tx, 3, first); err != nil {
		t.Fatal(err)
	}
	if err := next.Remember(tx, 4, later); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	lookup := func(tx *sql.Tx, key Identity, now int64, want Receipt, wantErr error) {
		t.Helper()
		got, err := key.Lookup(tx, now, func(v uint16) ([32]byte, error) {
			if v != want.Canonicalizer {
				t.Fatalf("canonicalizer %d", v)
			}
			return want.Semantic, nil
		})
		if !errors.Is(err, wantErr) || err == nil && (got == nil || *got != want) {
			t.Fatalf("lookup epoch %d at %d: %+v %v, want %v", key.epoch, now, got, err, wantErr)
		}
	}
	tx = begin(t, db)
	lookup(tx, id, 100, first, nil)
	lookup(tx, id, 100, later, ErrConflict)
	lookup(tx, stagedID(t, 3, opaque), 90, first, ErrEpoch)
	lookup(tx, id, 101, first, ErrEpoch)
	if err := id.Remember(tx, 100, later); err == nil {
		t.Fatal("overwrote receipt")
	}
	if mark, err := Retire(tx, 100); err != nil || mark != 0 {
		t.Fatalf("retired at deadline: %d %v", mark, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if removed, err := PruneOne(db); err != nil || removed {
		t.Fatalf("pruned before retirement: %v", err)
	}
	tx = begin(t, db)
	if mark, err := Retire(tx, 101); err != nil || mark != 1 {
		t.Fatalf("retire: %d %v", mark, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if removed, err := PruneOne(db); err != nil || removed {
		t.Fatalf("uncommitted retirement pruned a receipt: %v", err)
	}
	tx = begin(t, db)
	lookup(tx, id, 100, first, nil)
	if _, err := Retire(tx, 101); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	// Crash after the watermark commits, while old receipts still exist.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = receiptDB(t, path)
	check := func(db *sql.DB) {
		t.Helper()
		tx := begin(t, db)
		defer tx.Rollback()
		lookup(tx, id, 99, first, ErrEpoch)
		lookup(tx, next, 120, later, nil)
		if err := id.Remember(tx, 99, first); !errors.Is(err, ErrEpoch) {
			t.Fatalf("reused retired ID: %v", err)
		}
		if mark, err := Retire(tx, 0); err != nil || mark != 1 {
			t.Fatalf("watermark regressed: %d %v", mark, err)
		}
	}
	check(db)
	for i := 0; i < 3; i++ {
		removed, err := PruneOne(db)
		if err != nil || removed != (i < 2) {
			t.Fatalf("prune step %d: %v %v", i, removed, err)
		}
	}
	check(db)
	if _, err := db.Exec("VACUUM INTO ?", snapshot); err != nil {
		t.Fatal(err)
	}
	restored := receiptDB(t, snapshot)
	check(restored)
	tx = begin(t, restored)
	if e, err := Issue(tx, 120, 200); err != nil || e.Number != 3 {
		t.Fatalf("reissued epoch: %+v %v", e, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestCommandReceiptCollision(t *testing.T) {
	db := receiptDB(t, filepath.Join(t.TempDir(), "collision.db"))
	if _, err := db.Exec(ReceiptSchema); err != nil {
		t.Fatal(err)
	}
	tx := begin(t, db)
	defer tx.Rollback()
	if _, err := Issue(tx, 1, 10); err != nil {
		t.Fatal(err)
	}
	id := stagedID(t, 1, "opaque")
	r := Receipt{1, sha256.Sum256([]byte("pause")), 1}
	if err := id.Remember(tx, 2, r); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("UPDATE opaque_id SET value=?", []byte("forged")); err != nil {
		t.Fatal(err)
	}
	_, err := id.Lookup(tx, 3, func(uint16) ([32]byte, error) { return r.Semantic, nil })
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("digest hit used different ID: %v", err)
	}
}

// Model a later reader with two retained decoders. The wire field gained
// meaning in v2. The same retry must still match an earlier v1 acceptance.
func TestCommandCanonicalizerUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "upgrade.db")
	db := receiptDB(t, path)
	if _, err := db.Exec(ReceiptSchema); err != nil {
		t.Fatal(err)
	}
	tx := begin(t, db)
	if _, err := Issue(tx, 1, 10); err != nil {
		t.Fatal(err)
	}
	old, current := stagedID(t, 1, "old"), stagedID(t, 1, "current")
	v1 := sha256.Sum256([]byte("pause/{}"))
	v2 := sha256.Sum256([]byte(`pause/{"priority":3}`))
	if err := old.Remember(tx, 2, Receipt{1, v1, 10}); err != nil {
		t.Fatal(err)
	}
	if err := current.Remember(tx, 3, Receipt{1, v1, 11}); err != nil {
		t.Fatal(err)
	}
	// Seed the later release's row without enabling a v2 writer.
	if _, err := tx.Exec("UPDATE opaque_receipt SET version=2,semantic=? WHERE sequence=11", v2[:]); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	tx = begin(t, receiptDB(t, path))
	defer tx.Rollback()
	for _, tc := range []struct {
		key  Identity
		want Receipt
	}{
		{old, Receipt{1, v1, 10}}, {current, Receipt{2, v2, 11}},
	} {
		got, err := tc.key.Lookup(tx, 4, func(saved uint16) ([32]byte, error) {
			switch saved {
			case 1:
				return v1, nil
			case 2:
				return v2, nil
			default:
				return [32]byte{}, ErrFormat
			}
		})
		if err != nil || got == nil || *got != tc.want {
			t.Fatalf("stored canonicalizer %d: %+v %v", tc.want.Canonicalizer, got, err)
		}
	}
}
