//go:build darwin || linux

package confine

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// A job owns its folder and can plant anything in it; the worker reading on
// its behalf reaches only regular files inside it, by no symlink at all.
func TestOpenStaysInsideTheFolder(t *testing.T) {
	outside := t.TempDir()
	token := filepath.Join(outside, "token")
	if err := os.WriteFile(token, []byte("fleet-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	job := t.TempDir()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.MkdirAll(filepath.Join(job, "real", "sub"), 0o700))
	must(os.WriteFile(filepath.Join(job, "real", "sub", "ok.txt"), []byte("ok"), 0o600))
	must(os.Symlink(outside, filepath.Join(job, "parent")))                 // a symlinked parent folder
	must(os.Symlink(token, filepath.Join(job, "leaf")))                     // a symlinked file
	must(os.Symlink("real", filepath.Join(job, "inside")))                  // a symlink that stays inside
	must(syscall.Mkfifo(filepath.Join(job, "pipe"), 0o600))                 // never blocks the worker
	must(os.Symlink(filepath.Join(job, "real"), filepath.Join(job, "abs"))) // absolute, still a symlink

	f, err := Open(job, "real/sub/ok.txt")
	must(err)
	data, _ := io.ReadAll(f)
	f.Close()
	if string(data) != "ok" {
		t.Fatalf("read %q", data)
	}
	for _, rel := range []string{"parent/token", "leaf", "inside/sub/ok.txt", "abs/sub/ok.txt", "pipe", "real", "real/sub"} {
		if f, err := Open(job, rel); !errors.Is(err, ErrNotRegular) {
			if f != nil {
				f.Close()
			}
			t.Errorf("%s: %v, want ErrNotRegular", rel, err)
		}
	}
	for _, rel := range []string{"../token", "real/../../token", "/etc/hosts", "", "real//sub/ok.txt"} {
		if _, err := Open(job, rel); !errors.Is(err, fs.ErrInvalid) {
			t.Errorf("%q: %v, want ErrInvalid", rel, err)
		}
	}
	if _, err := Open(job, "real/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("missing: %v", err)
	}
	// The folder itself swapped for a symlink.
	moved := filepath.Join(t.TempDir(), "work")
	must(os.Symlink(outside, moved))
	if _, err := Open(moved, "token"); !errors.Is(err, ErrNotRegular) {
		t.Errorf("symlinked folder: %v", err)
	}
	if _, err := ReadFile(job, "real/sub/ok.txt", 1); err == nil {
		t.Error("a file over the limit was read")
	}
}
