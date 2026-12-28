package author

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"unsafe"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Darwin charges dirty pages to the writing process even if a receipt is
// reclaimed before the test ends. Inode numbers cannot tell us that.
func TestUnchangedSubmitWritesNoSource(t *testing.T) {
	root := project(t, "synth", true)
	t.Chdir(root)
	if err := localfs.Clone("uv.lock", filepath.Join(t.TempDir(), "probe")); err != nil {
		t.Skipf("no copy-on-write clones: %v", err)
	}
	const size = 8 << 20
	if err := os.WriteFile("payload", make([]byte, size), 0600); err != nil {
		t.Fatal(err)
	}
	first, release := freezeEntry(t, "", "", contract.Overrides{Key: "first"})
	release()
	if err := RecordJob(first.Receipt, contract.Job{ID: "accepted", State: contract.StateSucceeded}); err != nil {
		t.Fatal(err)
	}
	written := func() uint64 {
		// SYS_proc_info, PROC_INFO_CALL_PIDRUSAGE, RUSAGE_INFO_V4.
		var usage [64]uint64
		if _, _, errno := syscall.Syscall6(336, 9, uintptr(os.Getpid()), 4, 0, uintptr(unsafe.Pointer(&usage)), 0); errno != 0 {
			t.Fatal(errno)
		}
		return usage[19] // ri_diskio_byteswritten
	}
	before := written()
	second, done := freezeEntry(t, "", "", contract.Overrides{Key: "second"})
	defer done()
	if len(second.Spec.Files) < 3 {
		t.Fatal("fixture did not split the source")
	}
	if n := written() - before; n >= size {
		t.Fatalf("repeat wrote %d bytes for %d source bytes", n, size)
	}
}
