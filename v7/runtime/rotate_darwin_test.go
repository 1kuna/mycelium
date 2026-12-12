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

func TestDarwinRebootAccountingKeepsRosterAndPendingUIDs(t *testing.T) {
	const active, pending, clean, busy, replacement = uint32(1 << 30), uint32(1<<30 + 1), uint32(1<<30 + 2), uint32(1<<30 + 3), uint32(1<<30 + 4)
	ledger := darwinRotationLedger{Pending: &darwinRetiredAccount{UID: pending, Replacement: replacement}, Retired: []darwinRetiredAccount{
		{UID: active, Residue: []darwinResidue{{}}}, {UID: pending, Residue: []darwinResidue{{}}},
		{UID: clean, Residue: []darwinResidue{{}}}, {UID: busy, Residue: []darwinResidue{{}}}, {UID: replacement, Residue: []darwinResidue{{}}},
	}}
	var pruned []uint32
	ledger.refreshRetiredResidue([]uint32{active}, func(uid uint32) error {
		if uid == busy {
			return errors.New("account still has processes")
		}
		return nil
	}, func(uid uint32, dir darwinResidue) (darwinResidue, bool) {
		pruned = append(pruned, uid)
		return dir, false
	})
	if !slices.Equal(pruned, []uint32{clean}) {
		t.Fatalf("accounting inspected an active or pending UID: %v", pruned)
	}
	if err := verifyDarwinRetiredUID(uint32(os.Getuid())); err == nil {
		t.Fatal("accounting accepted a UID that still has an account")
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
		classes.UserDir != 2 || classes.Temp != 3 || classes.Cache != 4 {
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
	ledger.Retired = make([]darwinRetiredAccount, 1001)
	if why := ledger.reserve([]darwinResidue{{Unmeasured: 1}}); why != "" {
		t.Fatalf("permanent UID reservations consumed the retained-data budget: %q", why)
	}
}

func TestDarwinRetirementAuditsPublicPerUserData(t *testing.T) {
	const vault = "com.apple.LaunchServices.dv"
	for _, tc := range []struct {
		name, file             string
		mode                   os.FileMode
		rootOpaque, peerOpaque bool
		fail                   bool
	}{
		{name: "opaque vault", file: vault, mode: 0755, rootOpaque: true, peerOpaque: true},
		{name: "opaque OS entry without a recognised name", file: "opaque-entry", mode: 0755, rootOpaque: true, peerOpaque: true},
		{name: "peer-readable file", file: "prior-job.txt", mode: 0644, fail: true},
		{name: "ordinary owner-only file", file: "owner-only.txt", mode: 0600},
		{name: "readable look-alike vault", file: vault, mode: 0755, fail: true},
		{name: "only the helper was denied", file: vault, mode: 0755, rootOpaque: true, fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := darwinTestRoot(t)
			path := filepath.Join(parent, tc.file)
			if err := os.WriteFile(path, []byte("prior data"), tc.mode); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			root, err := os.OpenRoot(parent)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			info, err := root.Lstat(".")
			if err != nil {
				t.Fatal(err)
			}
			st := info.Sys().(*syscall.Stat_t)
			entries, err := fs.ReadDir(root.FS(), ".")
			if err != nil {
				t.Fatal(err)
			}
			probes := 0
			err = auditDarwinPublicResidue(darwinOpaqueTree{root, tc.file, tc.rootOpaque}, st.Uid, parent, st, entries, false, func(request darwinResidueProbe) error {
				probes++
				if request.Parent != parent || request.Inode != st.Ino || request.Device != st.Dev || !slices.Equal(request.Names, []string{tc.file}) {
					t.Fatalf("peer audit lost the pinned directory or audited the wrong entry: %+v", request)
				}
				return verifyDarwinOpaqueResidue(darwinOpaqueTree{root, tc.file, tc.peerOpaque}, request.Names)
			})
			if (err != nil) != tc.fail || (probes != 0) != tc.rootOpaque {
				t.Fatalf("unexpected retirement audit: probes=%d err=%v", probes, err)
			}
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != tc.mode {
				t.Fatalf("audit changed old data: %v %v", info, err)
			}
		})
	}
}

func TestDarwinRetirementAuditsPrivateCacheWithoutClearingIt(t *testing.T) {
	parent := darwinTestRoot(t)
	cache := filepath.Join(parent, "T")
	if err := os.Mkdir(cache, 0700); err != nil {
		t.Fatal(err)
	}
	fixture := filepath.Join(cache, "old-data")
	if err := os.WriteFile(fixture, []byte("old data"), 0644); err != nil {
		t.Fatal(err)
	}
	probe := func(darwinResidueProbe) error {
		t.Fatal("the peer audit was invoked beneath an owner-only cache")
		return nil
	}
	left, err := auditDarwinAccountContainer(parent, uint32(os.Getuid()), probe)
	if err != nil || len(left) != 1 || left[0].Bytes == 0 || left[0].Name != "T" {
		t.Fatalf("private cache was not accounted for: %+v %v", left, err)
	}
	if got, err := os.ReadFile(fixture); err != nil || string(got) != "old data" {
		t.Fatalf("read-only accounting changed the old cache: %q %v", got, err)
	}
	if err := darwinChmodACL(cache, false, "+a", "everyone allow search"); err != nil {
		t.Fatal(err)
	}
	if _, err := auditDarwinAccountContainer(parent, uint32(os.Getuid()), probe); err == nil {
		t.Fatal("accepted an owner-only temp directory whose ACL grants search")
	}
	if err := darwinChmodACL(cache, false, "-N"); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(cache, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := auditDarwinAccountContainer(parent, uint32(os.Getuid()), probe); err == nil {
		t.Fatal("accepted a peer-searchable temp directory")
	}
}

func TestDarwinRetirementAuditsAndAccountsForContainerSiblings(t *testing.T) {
	parent := darwinTestRoot(t)
	if err := os.Chmod(parent, 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"0", "T", "C", "X"} {
		mode := os.FileMode(0755)
		if name == "T" || name == "C" {
			mode = 0700
		}
		if err := os.Mkdir(filepath.Join(parent, name), mode); err != nil {
			t.Fatal(err)
		}
	}
	probe := func(darwinResidueProbe) error {
		t.Fatal("ordinary filesystem data called for an opaque-entry probe")
		return nil
	}
	private := filepath.Join(parent, "X", "private.txt")
	if err := os.WriteFile(private, []byte("kept"), 0600); err != nil {
		t.Fatal(err)
	}
	left, err := auditDarwinAccountContainer(parent, uint32(os.Getuid()), probe)
	if err != nil || !slices.ContainsFunc(left, func(dir darwinResidue) bool { return dir.Name == "X" && dir.Bytes > 0 }) {
		t.Fatalf("verified sibling data was omitted from accounting: %+v %v", left, err)
	}
	for _, dir := range []string{parent, filepath.Join(parent, "X")} {
		path := filepath.Join(dir, "visible.txt")
		if err := os.WriteFile(path, []byte("prior job data"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := auditDarwinAccountContainer(parent, uint32(os.Getuid()), probe); err == nil {
			t.Fatal("accepted peer-readable residue in the per-user container")
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != "prior job data" {
			t.Fatalf("failed audit changed old data: %q %v", data, err)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
}

type darwinOpaqueTree struct {
	*os.Root
	name   string
	opaque bool
}

func (r darwinOpaqueTree) Lstat(name string) (os.FileInfo, error) {
	if name == r.name && r.opaque {
		return nil, syscall.EPERM
	}
	return r.Root.Lstat(name)
}

func (r darwinOpaqueTree) Open(name string) (*os.File, error) {
	if name == r.name && r.opaque {
		return nil, syscall.EPERM
	}
	return r.Root.Open(name)
}
