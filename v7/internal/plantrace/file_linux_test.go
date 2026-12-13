package plantrace

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPrivateDestination(t *testing.T) {
	dir, err := os.MkdirTemp("/dev/shm", "queue-trace-")
	if err != nil {
		t.Skip("no writable shared memory filesystem")
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "capture")
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path); err == nil {
		t.Fatal("accepted shared directory")
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(filepath.Join(alias, "capture")); err == nil {
		t.Fatal("accepted symlinked directory")
	}
	f, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("recording is not private")
	}
	if _, err := Open(path); err == nil {
		t.Fatal("overwrote previous capture")
	}
}
