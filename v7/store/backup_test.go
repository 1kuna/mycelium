package store

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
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
