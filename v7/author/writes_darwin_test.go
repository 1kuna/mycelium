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

func TestReadOnlySourceCloneFallsBack(t *testing.T) {
	stage, cache := t.TempDir(), t.TempDir()
	old := filepath.Join(cache, "000000")
	if err := os.WriteFile(old, []byte("old"), 0400); err != nil {
		t.Fatal(err)
	}
	probe := filepath.Join(stage, "probe")
	if err := localfs.Clone(old, probe); err != nil {
		t.Fatal(err)
	}
	if f, err := os.OpenFile(probe, os.O_RDWR, 0); err == nil {
		f.Close()
		t.Fatal("fixture clone unexpectedly writable")
	}
	p, err := newParts(stage, cache)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Write([]byte("fresh")); err != nil {
		t.Fatal(err)
	}
	if _, err := p.close(); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{old: "old", filepath.Join(stage, stagedSource): "fresh"} {
		if got, err := os.ReadFile(name); err != nil || string(got) != want {
			t.Fatalf("%s: %q %v", name, got, err)
		}
	}
}

func TestBusySourceCacheRepairsCorruptionPrivately(t *testing.T) {
	t.Chdir(project(t, "synth", true))
	if err := localfs.Clone("uv.lock", "probe"); err != nil {
		t.Skipf("no copy-on-write clones: %v", err)
	}
	if err := os.Remove("probe"); err != nil {
		t.Fatal(err)
	}

	warm, release := freezeEntry(t, "", "", contract.Overrides{Key: "warm"})
	release()
	cache := filepath.Join(".git", "myce-source")
	slot := filepath.Join(cache, "000000")
	original, err := os.Stat(slot)
	if err != nil {
		t.Fatal(err)
	}
	if _, release := freezeEntry(t, "", "", contract.Overrides{Key: "match"}); release != nil {
		release()
	}
	if current, err := os.Stat(slot); err != nil || !os.SameFile(original, current) {
		t.Fatalf("unchanged freeze replaced a cache part: %v", err)
	}

	unlock, err := lockCheckout(t.Context(), filepath.Join(".git", "myce-source.lock"), nil, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if err := os.WriteFile(slot, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	stage := t.TempDir()
	pl := plan{root: "."}
	dir, release := pl.lockSource(t.Context(), stage)
	if release != nil {
		release()
		t.Fatal("acquired the busy source lock")
	}
	if filepath.Base(dir) != filepath.Base(cache) {
		t.Fatalf("busy reader lost its cache")
	}
	sub, release := freezeEntry(t, "", "", contract.Overrides{Key: "repair"})
	release()
	want := warm.Spec.Files[contract.SourceBundle]
	if got, err := identifyFile(t.Context(), sub.Source); err != nil || got != want {
		t.Fatalf("corruption reached the frozen tar: %v, %v", got, err)
	}
	if b, err := os.ReadFile(slot); err != nil || string(b) != "corrupt" {
		t.Fatalf("busy reader changed the shared cache: %q, %v", b, err)
	}
}
