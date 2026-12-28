package runtime

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestDarwinPublicTempRemovesOnlyTheInspectedOwnersTree(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("cleanup runs as an unprivileged UID")
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	// The public cleanup requires the real sticky directory. Use a unique
	// entry and pass only that entry to the same routine maintenance uses.
	path, err := os.MkdirTemp(darwinPublicTemp[0], "myce-test-temp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(path) })
	if err := os.Symlink(outside, filepath.Join(path, "link")); err != nil {
		t.Fatal(err)
	}
	root, err := os.Open(darwinPublicTemp[0])
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	fd := int(root.Fd())
	name := filepath.Base(path)
	var info unix.Stat_t
	if err := unix.Fstatat(fd, name, &info, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatal(err)
	}
	entry := darwinTempEntry{Name: name, Inode: info.Ino}
	if err := removeDarwinTempEntry(t.Context(), fd, 0, entry); !errors.Is(err, unix.ESTALE) {
		t.Fatalf("wrong owner: %v", err)
	}
	stale := entry
	stale.Inode++
	if err := removeDarwinTempEntry(t.Context(), fd, info.Uid, stale); !errors.Is(err, unix.ESTALE) {
		t.Fatalf("changed inode: %v", err)
	}
	if err := removeDarwinTempEntry(t.Context(), fd, info.Uid, entry); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("inspected entry survived: %v", err)
	}
	if data, err := os.ReadFile(outside); err != nil || string(data) != "keep" {
		t.Fatalf("symlink target changed: %q, %v", data, err)
	}
}
