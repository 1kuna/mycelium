package myce

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestQueueStateDirectoryUpgrade(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "queue.db")
	open := func() {
		t.Helper()
		q, err := Open(db, t.TempDir(), RealClock{})
		if err != nil {
			t.Fatal(err)
		}
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
	}
	open()
	dirs := []string{dir, db + ".uploads", db + ".files", db + ".joining"}
	if err := os.Mkdir(db+".joining", 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range dirs {
		if err := os.Chmod(path, 0775); err != nil {
			t.Fatal(err)
		}
	}
	open()
	for _, path := range dirs {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0700 {
			t.Errorf("%s mode = %04o, want 0700", filepath.Base(path), info.Mode().Perm())
		}
	}
}

func TestQueueStateDirectoryResolvedDatabase(t *testing.T) {
	configured, target := t.TempDir(), t.TempDir()
	path, db := filepath.Join(configured, "queue.db"), filepath.Join(target, "actual.db")
	if err := PrepareStateRoots(configured); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(db, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(target, 0775); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(db, path); err != nil {
		t.Fatal(err)
	}
	q, err := Open(path, t.TempDir(), RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0700 {
		t.Fatalf("resolved directory mode = %04o, want 0700", info.Mode().Perm())
	}
	if _, err := os.Stat(db + "-wal"); err != nil {
		t.Fatalf("WAL beside resolved database: %v", err)
	}
}

func TestQueueStateDirectoryACL(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("Darwin ACL fixture")
	}
	dir := t.TempDir()
	if output, err := exec.Command("/bin/chmod", "+a", "everyone allow list,search", dir).CombinedOutput(); err != nil {
		t.Fatalf("set fixture ACL: %v\n%s", err, output)
	}
	q, err := Open(filepath.Join(dir, "queue.db"), t.TempDir(), RealClock{})
	if err == nil {
		q.Close()
		t.Fatal("queue started with an exposed directory ACL")
	}
	if !strings.Contains(err.Error(), "ACL") {
		t.Fatalf("expected an ACL finding, got %v", err)
	}
}
