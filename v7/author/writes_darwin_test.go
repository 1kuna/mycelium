package author

import (
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

func TestSubmitInputsWithDarwinMetadata(t *testing.T) {
	t.Chdir(project(t, "synth", true))
	dir := t.TempDir()
	locked := filepath.Join(dir, "locked")
	readOnly := filepath.Join(dir, "readonly")
	acl := filepath.Join(dir, "acl")
	for name, mode := range map[string]os.FileMode{locked: 0644, readOnly: 0400, acl: 0644} {
		if err := os.WriteFile(name, []byte(filepath.Base(name)), mode); err != nil {
			t.Fatal(err)
		}
	}
	if err := localfs.Clone(locked, filepath.Join(dir, "probe")); err != nil {
		t.Skipf("no copy-on-write clones: %v", err)
	}
	const attribute = "org.mycelium.test"
	if err := unix.Setxattr(locked, attribute, []byte("metadata"), 0); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chflags(locked, unix.UF_IMMUTABLE); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Chflags(locked, 0) })
	if out, err := exec.Command("/bin/chmod", "+a", "everyone deny delete", acl).CombinedOutput(); err != nil {
		t.Fatalf("set ACL: %s: %v", out, err)
	}
	t.Cleanup(func() { _ = exec.Command("/bin/chmod", "-N", acl).Run() })
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	inputs := map[string]string{"locked": locked, "readonly": readOnly, "acl": acl, "via-link": filepath.Join(link, "readonly")}
	sub, release := freezeEntry(t, "", "", contract.Overrides{Inputs: inputs})
	for name, original := range inputs {
		staged := sub.LocalInputs[name]
		st, err := os.Stat(staged)
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != 0600 || st.Sys().(*syscall.Stat_t).Flags&unix.UF_IMMUTABLE != 0 {
			t.Fatalf("%s: private clone has mode %v or is locked", name, st.Mode())
		}
		if data, err := os.ReadFile(staged); err != nil || string(data) != filepath.Base(original) {
			t.Fatalf("%s: staged input bytes: %q, %v", name, data, err)
		}
	}
	if _, err := unix.Getxattr(sub.LocalInputs["locked"], attribute, nil); err != nil {
		t.Fatalf("the locked input did not take the clone path: %v", err)
	}
	var st unix.Stat_t
	if err := unix.Lstat(locked, &st); err != nil || st.Flags&unix.UF_IMMUTABLE == 0 {
		t.Fatalf("original file lost its lock: %v", err)
	}
	storeDir := t.TempDir()
	store, err := files.OpenStore(storeDir, 1)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(store.Handler())
	defer server.Close()
	c, err := client.New(client.Config{Queue: server.URL, HTTP: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := c.PutPath(t.Context(), sub.LocalInputs["locked"])
	if err != nil || ref != sub.Spec.Files["locked"] {
		t.Fatalf("upload: %v, %v", ref, err)
	}
	blob := filepath.Join(storeDir, "blobs", ref.SHA256[:2], ref.SHA256)
	if _, err := unix.Getxattr(blob, attribute, nil); !errors.Is(err, unix.ENOATTR) {
		t.Fatalf("uploaded blob xattr: %v", err)
	}
	release()
	if err := RecordJob(sub.Receipt, contract.Job{ID: "accepted", State: contract.StateSucceeded}); err != nil {
		t.Fatal(err)
	}
	for _, path := range sub.LocalInputs {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("acknowledged receipt kept staged bytes: %v", err)
		}
	}
	if stages, err := filepath.Glob(filepath.Join(filepath.Dir(filepath.Dir(sub.Receipt)), ".freeze-*")); err != nil || len(stages) != 0 {
		t.Fatalf("private stage survived: %v, %v", stages, err)
	}
}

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
