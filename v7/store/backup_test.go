package store

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBackupRefusesToReplaceAnExistingCopy(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, filepath.Join(dir, "queue.db"))
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	path := filepath.Join(dir, "backup.db")
	if _, err := db.Backup(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Backup(t.Context(), path); !errors.Is(err, os.ErrExist) {
		t.Fatalf("retry error = %v, want a refusal to replace the existing copy", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("retry changed the existing backup")
	}
}

func TestDamagedBackupStageDoesNotStopQueue(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, filepath.Join(dir, "queue.db"))
	defer db.Close()
	stage := filepath.Join(dir, "backup.db")
	if err := os.WriteFile(stage, bytes.Repeat([]byte("bad"), 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RefreshBackup(t.Context(), stage); err == nil {
		t.Fatal("refresh accepted a non-database stage")
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed stage was left behind: %v", err)
	}
	if _, err := db.Write(func(tx *Tx) error { return tx.Put(Settings, "live", true) }); err != nil {
		t.Fatalf("a damaged backup stage stopped the queue: %v", err)
	}
}

func TestBackupRefreshWithConcurrentSchemaChangeVacuumAndCheckpoint(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db := openTest(t, filepath.Join(dir, "queue.db"))
	defer db.Close()
	for _, stmt := range []string{
		"CREATE TABLE large_fixture (payload BLOB)",
		"INSERT INTO large_fixture VALUES (zeroblob(4194304))",
	} {
		if _, err := db.w.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	stage := filepath.Join(dir, "backup.db")
	old, err := db.Backup(ctx, stage)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(stage)
	if err != nil {
		t.Fatal(err)
	}
	changed := false
	seq, err := db.backup(ctx, stage, true, func(ctx context.Context, _ time.Time, _ int64) error {
		if changed {
			return nil
		}
		changed = true
		if _, err := db.Write(func(tx *Tx) error { return tx.Put(Settings, "later", true) }); err != nil {
			return err
		}
		for _, stmt := range []string{"DROP TABLE large_fixture", "CREATE TABLE migrated (id INTEGER)", "VACUUM"} {
			if _, err := db.w.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		var busy, written, copied int
		return db.w.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &written, &copied)
	})
	if err != nil || !changed || seq != old {
		t.Fatalf("in-flight snapshot sequence = %d, want %d: %v", seq, old, err)
	}
	hasTable := func(table string, want bool) {
		t.Helper()
		c, err := checker(nil, stage, "mode=ro")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		var found bool
		err = c.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = ?)", table).Scan(&found)
		if err != nil || found != want {
			t.Fatalf("stage table %q present = %t, want %t: %v", table, found, want, err)
		}
	}
	hasTable("large_fixture", true)
	hasTable("migrated", false)
	if seq, err := db.RefreshBackup(ctx, stage); err != nil || seq != db.Seq() || seq == old {
		t.Fatalf("next snapshot sequence = %d, want %d after %d: %v", seq, db.Seq(), old, err)
	}
	hasTable("large_fixture", false)
	hasTable("migrated", true)
	after, err := os.Stat(stage)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size()/2 {
		t.Fatalf("stage did not shrink after vacuum: %d to %d bytes", before.Size(), after.Size())
	}
}
