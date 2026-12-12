package runtime

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func TestDarwinRotationCountsReadableSiblingsOfOpaqueResidue(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("the unreadable directory fixture requires a non-root test process")
	}
	cache := t.TempDir()
	vault := filepath.Join(cache, "vault")
	opaque := filepath.Join(vault, "a-opaque")
	if err := os.MkdirAll(opaque, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(opaque, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(opaque, 0700) })
	const siblingBytes = 2 << 20
	if err := os.WriteFile(filepath.Join(vault, "z-sibling"), make([]byte, siblingBytes), 0600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(cache)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if bytes, unmeasured := darwinResidueBytes(root.FS(), "vault"); bytes < siblingBytes || unmeasured != 1 {
		t.Fatalf("partially measurable vault counted %d bytes and %d inaccessible entries", bytes, unmeasured)
	}
}

func TestDarwinRebootCleanupKeepsRosterAndPendingUIDs(t *testing.T) {
	const active, pending, clean, busy, replacement = uint32(1 << 30), uint32(1<<30 + 1), uint32(1<<30 + 2), uint32(1<<30 + 3), uint32(1<<30 + 4)
	ledger := darwinRotationLedger{Pending: &darwinRetiredAccount{UID: pending, Replacement: replacement}, Retired: []darwinRetiredAccount{
		{UID: active, Residue: []darwinResidue{{}}}, {UID: pending, Residue: []darwinResidue{{}}},
		{UID: clean, Residue: []darwinResidue{{}}}, {UID: busy, Residue: []darwinResidue{{}}}, {UID: replacement, Residue: []darwinResidue{{}}},
	}}
	var pruned []uint32
	ledger.sweepRetired([]uint32{active}, func(uid uint32) error {
		if uid == busy {
			return errors.New("account still has processes")
		}
		return nil
	}, func(uid uint32, _ darwinResidue) bool {
		pruned = append(pruned, uid)
		return true
	})
	if !slices.Equal(pruned, []uint32{clean}) {
		t.Fatalf("cleanup touched an active or pending UID: %v", pruned)
	}
	if err := verifyDarwinRetiredUID(uint32(os.Getuid())); err == nil {
		t.Fatal("cleanup accepted a UID that still has an account")
	}
}

func TestDarwinRotationDoesNotAuthorizeBeforeValidationAndPublication(t *testing.T) {
	for _, stopped := range []string{"stage", "retire", "publish", ""} {
		t.Run(stopped+" boundary", func(t *testing.T) {
			validated, published, authorized := false, false, false
			fault := errors.New("injected interruption")
			err := runDarwinReplacement(func() error {
				if stopped == "stage" {
					return fault
				}
				validated = true
				return nil
			}, func() error {
				if stopped == "retire" {
					return fault
				}
				return nil
			}, func() error {
				if stopped == "publish" {
					return fault
				}
				published = true
				return nil
			}, func() error {
				authorized = true
				if !validated || !published {
					t.Error("the replacement gained the job group before validation and roster publication")
				}
				return nil
			})
			if stopped != "" && (!errors.Is(err, fault) || authorized) || stopped == "" && (err != nil || !authorized) {
				t.Fatalf("unexpected authorization after %q: authorized=%t err=%v", stopped, authorized, err)
			}
		})
	}
}

func TestDarwinRotationResumesItsRosterUpdate(t *testing.T) {
	old, fresh, peer := uint32(1<<30), uint32(1<<30+1), uint32(1<<30+2)
	pending := darwinRetiredAccount{UID: old, Replacement: fresh}
	for _, tc := range []struct {
		name   string
		roster []uint32
		index  int
		fail   bool
	}{
		{"reserved before roster swap", []uint32{peer, old}, 1, false},
		{"roster committed before ledger", []uint32{peer, fresh}, -1, false},
		{"replacement UID already in use", []uint32{old, fresh}, -1, true},
		{"slot independently removed", []uint32{peer}, -1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			index, err := darwinRotationIndex(tc.roster, pending)
			if (err != nil) != tc.fail || index != tc.index {
				t.Fatalf("rotation index=%d err=%v", index, err)
			}
		})
	}
}

func TestDarwinRotationPersistsUnusableUIDs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "retirements")
	old, fresh := uint32(1<<30), uint32(1<<30+1)
	ledger := darwinRotationLedger{Pending: &darwinRetiredAccount{UID: old, Replacement: fresh}, Next: fresh + 1}
	for _, state := range []string{"pending", "published"} {
		if state == "published" {
			ledger.Retired = append(ledger.Retired, *ledger.Pending)
			ledger.Pending = nil
		}
		data, err := json.Marshal(ledger)
		if err != nil {
			t.Fatal(err)
		}
		if err := commitDarwinPoolFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		reloaded, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(reloaded, &ledger); err != nil {
			t.Fatal(err)
		}
	}
	// Even without the high-water mark, no later allocation can use the
	// retired identity or the fresh identity already in the roster.
	ledger.Next = 0
	uid, err := ledger.allocate([]uint32{fresh})
	if err != nil || uid <= fresh {
		t.Fatalf("reserved UID came back into allocation: %d %v", uid, err)
	}
}

func TestDarwinRetirementBudget(t *testing.T) {
	ledger := darwinRotationLedger{Retired: []darwinRetiredAccount{{
		UID: 1 << 30, Residue: []darwinResidue{
			{Bytes: darwinRetirementBytes - 1024},
			{Parent: "0", Unmeasured: 2}, {Parent: "T", Unmeasured: 3}, {Parent: "C", Unmeasured: 4},
		},
	}}}
	status := ledger.status()
	classes := status.UnmeasuredByClass
	if status.Retired != 1 || status.KnownBytes != darwinRetirementBytes-1024 || status.Unmeasured != 9 ||
		classes.LaunchServices != 2 || classes.MetalTemp != 3 || classes.MetalCache != 4 {
		t.Fatalf("status lost measured or opaque data: %+v", status)
	}
	if why := ledger.reserve([]darwinResidue{{Bytes: 1024, Unmeasured: darwinRetirementOpaque - status.Unmeasured}}); why != "" {
		t.Fatalf("refused at the exact remaining allowance: %s", why)
	}
	if why := ledger.reserve([]darwinResidue{{Bytes: 1025}}); !strings.Contains(why, "1 GiB") {
		t.Fatalf("storage cap did not block rotation: %q", why)
	}
	if why := ledger.reserve([]darwinResidue{{Unmeasured: darwinRetirementOpaque - status.Unmeasured + 1}}); !strings.Contains(why, "unmeasurable entries") {
		t.Fatalf("opaque residue cap did not block rotation: %q", why)
	}
	ledger.Retired = make([]darwinRetiredAccount, darwinRetirementCount)
	if why := ledger.reserve([]darwinResidue{{Unmeasured: 1}}); !strings.Contains(why, "retired UID limit") {
		t.Fatalf("retired-UID cap did not block unmeasurable storage: %q", why)
	}
}

func TestDarwinLeaseRepairRotatesWithSystemProtectedVault(t *testing.T) {
	const uid = uint32(1<<31 - 1)
	const vault = darwinLaunchServicesVault
	root := darwinTestRoot(t)
	cache := filepath.Join(root, "0")
	temp := filepath.Join(root, "attempt", "tmp")
	for _, dir := range []string{filepath.Join(cache, vault), temp} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(cache, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cache, "ordinary-file"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	pool := darwinJobPool{dir: root, uids: []uint32{uid}}
	path := pool.leasePath(uid)
	lease := darwinJobLease{Key: "old lease", Root: filepath.Dir(temp), Temp: "tmp", Worker: os.Getpid(), WorkerBorn: "old birth"}
	if err := writeDarwinJobLease(path, lease); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { darwinSlotsUnavailable.Delete(path) })
	fsRoot, err := os.OpenRoot(cache)
	if err != nil {
		t.Fatal(err)
	}
	defer fsRoot.Close()
	protected := epermDarwinTree{Root: fsRoot, name: vault, parentUID: uid, parentFlags: unix.SF_NOUNLINK}
	seal := func(os.FileInfo) error { return &os.PathError{Op: "chmod", Path: cache, Err: syscall.EPERM} }
	if err := pool.repair(func(uint32) error { return seal(nil) }); !errors.Is(err, syscall.EPERM) || !darwinJobUnavailable(path) {
		t.Fatalf("old reset did not quarantine the stale lease: %v", err)
	}
	rotated := false
	if err := pool.repair(func(old uint32) error {
		return resetDarwinJobDirectories(old, []string{cache}, func(dir string, uid uint32) ([]darwinResidue, error) {
			return resetDarwinAccountTree(dir, uid, protected, seal)
		}, func(retiring uint32, residue []darwinResidue) error {
			if retiring != uid || len(residue) != 1 || residue[0].Name != vault || residue[0].Inode == 0 || residue[0].Unmeasured != 1 || !residue[0].OSProtected {
				t.Fatalf("retiring the wrong UID or residue: %d %+v", retiring, residue)
			}
			rotated = true
			return nil
		})
	}); err != nil || !rotated || darwinJobUnavailable(path) {
		t.Fatalf("lease repair did not retire the quarantined UID: rotated=%t err=%v", rotated, err)
	}
	for _, removed := range []string{path, temp, filepath.Join(cache, "ordinary-file")} {
		if _, err := os.Stat(removed); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("lease repair left %q: %v", filepath.Base(removed), err)
		}
	}
}

func TestDarwinRetirementRequiresSealOutsideOpaqueSystemVault(t *testing.T) {
	const uid = uint32(1 << 30)
	parent := t.TempDir()
	if err := os.Chmod(parent, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(parent, darwinLaunchServicesVault), 0755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for _, test := range []struct {
		name  string
		entry string
		flags uint32
		leaf  string
	}{
		{"mutable parent", darwinLaunchServicesVault, 0, "0"},
		{"readable vault", "", unix.SF_NOUNLINK, "0"},
		{"unexpected parent", darwinLaunchServicesVault, unix.SF_NOUNLINK, "T"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tree := epermDarwinTree{Root: root, name: test.entry, parentUID: uid, parentFlags: test.flags}
			left := []darwinResidue{{Parent: test.leaf, Name: darwinLaunchServicesVault}}
			err := fenceDarwinRetiredDirectory(tree, uid, left, func(os.FileInfo) error { return syscall.EPERM })
			if !errors.Is(err, syscall.EPERM) || left[0].OSProtected || left[0].Inode != 0 {
				t.Fatalf("left unfenced residue eligible for rotation: %+v %v", left, err)
			}
		})
	}
}

type epermDarwinTree struct {
	*os.Root
	name        string
	parentUID   uint32
	parentFlags uint32
}

func (r epermDarwinTree) FS() fs.FS { return epermDarwinFS{FS: r.Root.FS(), name: r.name} }

func (r epermDarwinTree) RemoveAll(name string) error {
	if name == r.name {
		return syscall.EPERM
	}
	return r.Root.RemoveAll(name)
}

func (r epermDarwinTree) Lstat(name string) (os.FileInfo, error) {
	if name == r.name {
		return nil, syscall.EPERM
	}
	info, err := r.Root.Lstat(name)
	if err != nil || name != "." {
		return info, err
	}
	stat := *info.Sys().(*syscall.Stat_t)
	stat.Uid, stat.Flags = r.parentUID, r.parentFlags
	return darwinFixtureInfo{FileInfo: info, stat: stat}, nil
}

type darwinFixtureInfo struct {
	os.FileInfo
	stat syscall.Stat_t
}

func (info darwinFixtureInfo) Sys() any { return &info.stat }

type epermDarwinFS struct {
	fs.FS
	name string
}

func (r epermDarwinFS) Open(name string) (fs.File, error) {
	if name == r.name {
		return nil, syscall.EPERM
	}
	return r.FS.Open(name)
}

func TestDarwinResetDoesNotLeaveUserFilesOrFollowLinks(t *testing.T) {
	root := t.TempDir()
	cache := filepath.Join(root, "T")
	fakeSystem := filepath.Join(cache, "com.apple.MTLCompilerService")
	if err := os.MkdirAll(fakeSystem, 0700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(root, "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(fakeSystem, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fakeSystem, "prior-job"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	left, err := resetDarwinAccountDir(cache, uint32(os.Getuid()))
	if err != nil || len(left) != 0 {
		t.Fatalf("an ordinary job-created directory was kept: %v, %v", left, err)
	}
	if _, err := os.Stat(fakeSystem); !os.IsNotExist(err) {
		t.Fatalf("ordinary job data survived reset: %v", err)
	}
	if got, err := os.ReadFile(outside); err != nil || string(got) != "outside" {
		t.Fatalf("reset followed a link beyond the per-user directory: %q %v", got, err)
	}
}
