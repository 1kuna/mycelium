package files

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// On Dec 14 input staging left gigabytes dirty behind a write cap, and every
// fsync on the volume, the queue's included, waited for it.
func TestStagedCopyKeepsItsDirtyBacklogBounded(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 5*drainWindow+123)
	var handed []int64
	var backlog int64
	writeback = func(f *os.File, off, n int64) error {
		info, err := f.Stat()
		if err != nil {
			return err
		}
		backlog = max(backlog, info.Size()-off)
		handed = append(handed, off)
		return writebackRange(f, off, n)
	}
	t.Cleanup(func() { writeback = writebackRange })
	dest := filepath.Join(t.TempDir(), "input")
	if err := copyVerified(bytes.NewReader(data), dest, refOf(data)); err != nil {
		t.Fatal(err)
	}
	if len(handed) != 5 {
		t.Fatalf("handed %d windows to writeback while copying, want 5", len(handed))
	}
	for i, off := range handed {
		if off != int64(i)*drainWindow {
			t.Fatalf("window %d starts at %d, want %d", i, off, int64(i)*drainWindow)
		}
	}
	if backlog > 2*drainWindow {
		t.Fatalf("up to %d bytes waited for writeback, want at most %d", backlog, 2*drainWindow)
	}
}
