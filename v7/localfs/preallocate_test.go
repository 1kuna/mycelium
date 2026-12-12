//go:build darwin || linux

package localfs

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestPreallocateReservesPhysicalBlocks(t *testing.T) {
	const size = 8 << 20
	file, err := os.Create(filepath.Join(t.TempDir(), "publication"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	allocated, err := Preallocate(file, size)
	if err != nil {
		t.Fatal(err)
	}
	if !allocated {
		if os.Getenv("MYCELIUM_TEST_REQUIRE_PREALLOCATION") == "1" {
			t.Fatal("filesystem did not preallocate physical blocks")
		}
		t.Skip("filesystem does not support physical preallocation")
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	physical := info.Sys().(*syscall.Stat_t).Blocks * 512
	if info.Size() != size || physical < size {
		t.Fatalf("logical size = %d, physical bytes = %d, want at least %d physical bytes", info.Size(), physical, size)
	}
	t.Logf("allocated %d physical bytes for a %d-byte file", physical, size)
}
