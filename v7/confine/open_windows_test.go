package confine

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func TestWindowsConfinedRead(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(outside, filepath.Join(dir, "hardlink")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "nested", "result"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if b, err := ReadFile(dir, "nested/result", 20); err != nil || string(b) != "ok" {
		t.Fatalf("normal output: %q, %v", b, err)
	}
	for name, want := range map[string]error{
		"hardlink": ErrNotRegular, "nested": ErrNotRegular,
		"nested/missing": fs.ErrNotExist, "../outside": fs.ErrInvalid, "nested/result:secret": fs.ErrInvalid,
	} {
		if _, err := ReadFile(dir, name, 20); !errors.Is(err, want) {
			t.Errorf("%s: got %v, want %v", name, err, want)
		}
	}
}
