package store

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestBackupStageWritesOnlyChangedPages(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "queue.db")
	db := openTest(t, path)
	stage := filepath.Join(dir, "stage.db")
	if _, err := db.Write(func(tx *Tx) error {
		return tx.Put(Settings, "payload", strings.Repeat("x", 4<<20))
	}); err != nil {
		db.Close()
		t.Fatal(err)
	}
	// Drain the setup WAL and join its background checkpoint before sampling
	// process writes. The small change below stays under the checkpoint threshold.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openTest(t, path)
	defer db.Close()
	fullStart := writtenByProcess(t)
	if _, err := db.Backup(t.Context(), stage); err != nil {
		t.Fatal(err)
	}
	full := writtenByProcess(t) - fullStart
	seq, err := db.Write(func(tx *Tx) error {
		return tx.Put(Settings, "new", "new value")
	})
	if err != nil {
		t.Fatal(err)
	}
	deltaStart := writtenByProcess(t)
	got, err := db.RefreshBackup(t.Context(), stage)
	delta := writtenByProcess(t) - deltaStart
	if err != nil || got != seq {
		t.Fatalf("refreshed stage holds sequence %d, want %d: %v", got, seq, err)
	}
	t.Logf("staging writes: %d bytes full copy, %d bytes incremental", full, delta)
	if full < 4<<20 || delta < 4096 || delta >= full/4 {
		t.Fatalf("expected a full copy followed by a small, nonempty update")
	}
}

// wchar counts bytes sent to write/pwrite even before they reach the disk.
func writtenByProcess(t *testing.T) uint64 {
	t.Helper()
	raw, err := os.ReadFile("/proc/self/io")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if value, ok := strings.CutPrefix(line, "wchar: "); ok {
			n, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatal("no wchar in /proc/self/io")
	return 0
}
