package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestDarwinRotationConfirmsRetirementInLocalDirectoryService(t *testing.T) {
	const old = "_myce_job_slot_1"
	for _, fixture := range []struct {
		name          string
		before, after string
		wantDeletes   int
		wantError     bool
	}{
		{"local deletion confirmed despite stale name service", old, "", 1, false},
		{"retry after record already deleted", "", "", 0, false},
		{"record survives delete", old, old, 1, true},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			name, deletes := fixture.before, 0
			err := retireDarwinLocalUID(func() (string, error) { return name, nil }, func(removed string) error {
				if removed != old {
					t.Fatalf("unexpected record targeted for removal: %q", removed)
				}
				deletes++
				name = fixture.after
				return nil
			})
			if (err != nil) != fixture.wantError || deletes != fixture.wantDeletes {
				t.Fatalf("retirement returned %v after %d deletions", err, deletes)
			}
		})
	}
	refused := errors.New("directory service unavailable")
	err := retireDarwinLocalUID(func() (string, error) { return "", refused }, func(string) error {
		t.Fatal("directory-service failure was taken as permission to delete")
		return nil
	})
	if !errors.Is(err, refused) {
		t.Fatalf("directory-service failure was taken as absence: %v", err)
	}
}

func TestDarwinRotationReadsNativeLocalUIDSearch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if name, err := lookupDarwinLocalUID(ctx, 0); err != nil || name != "root" {
		t.Fatalf("local directory service returned %q, %v for root", name, err)
	}
	if name, err := lookupDarwinLocalUID(ctx, 1<<31-1); err != nil || name != "" {
		t.Fatalf("local directory service returned %q, %v for the unused fixture UID", name, err)
	}
	if _, err := parseDarwinLocalUID([]byte("root UniqueID = ( 0 )\nother UniqueID = ( 0 )"), "0"); err == nil {
		t.Fatal("ambiguous UID search was accepted")
	}
}

func TestDarwinRotationUsesProvisionedNamesWithoutReusingUIDs(t *testing.T) {
	old := darwinRetiredAccount{Replacement: 1073741824}
	if old.replacementName() != "_myce_job_slot_1073741824" {
		t.Fatal("pending legacy rotation lost its staged name")
	}
	a := darwinReplacementName(1, old.replacementName())
	b := darwinReplacementName(1, a)
	if a != "_myce_job_rotate_2_a" || b != "_myce_job_rotate_2_b" || darwinReplacementName(1, b) != a {
		t.Fatalf("unexpected alternating slot names: %q, %q", a, b)
	}
}

func TestDarwinRotationDeadlineReleasesLockAfterBlockingOpen(t *testing.T) {
	const fixtureEnv = "MYCE_ROTATION_DEADLINE_FIXTURE"
	if dir := os.Getenv(fixtureEnv); dir != "" {
		_ = runDarwinRotationAction(250*time.Millisecond, func(context.Context) error {
			lock, err := os.OpenFile(filepath.Join(dir, "ledger.lock"), os.O_CREATE|os.O_RDWR, 0600)
			if err != nil {
				return err
			}
			defer lock.Close()
			if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(dir, "held"), nil, 0600); err != nil {
				return err
			}
			file, err := os.Open(filepath.Join(dir, "blocked-open"))
			if err != nil {
				return err
			}
			return file.Close()
		})
		os.Exit(1)
	}
	dir := t.TempDir()
	if err := unix.Mkfifo(filepath.Join(dir, "blocked-open"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), fixtureEnv+"="+dir)
	var exit *exec.ExitError
	if out, err := cmd.CombinedOutput(); !errors.As(err, &exit) || exit.ExitCode() != 124 {
		t.Fatalf("blocked helper did not exit at its deadline: %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(dir, "held")); err != nil {
		t.Fatal("blocked child did not acquire the lock:", err)
	}
	lock, err := os.OpenFile(filepath.Join(dir, "ledger.lock"), os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal("helper exit did not release the lock:", err)
	}
}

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
	if bytes, unmeasured := darwinResidueBytes(root, "vault"); bytes < siblingBytes || unmeasured != 1 {
		t.Fatalf("partially measurable vault counted %d bytes and %d inaccessible entries", bytes, unmeasured)
	}
	// Entries that can be named but not looked at, as a vault is even to root.
	if err := os.Chmod(vault, 0400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(vault, 0700) })
	names, err := darwinNames(root, "vault")
	if err != nil || !slices.Equal(names, []string{"a-opaque", "z-sibling"}) {
		t.Fatalf("one protected entry hid the folder's names: %q %v", names, err)
	}
	if _, unmeasured := darwinResidueBytes(root, "vault"); unmeasured != 2 {
		t.Fatalf("%d entries counted as inaccessible, want 2", unmeasured)
	}
}

func TestDarwinReclaimsOnlyRetiredAccounts(t *testing.T) {
	const active, pending, clean, busy, replacement, empty = uint32(1 << 30), uint32(1<<30 + 1), uint32(1<<30 + 2), uint32(1<<30 + 3), uint32(1<<30 + 4), uint32(1<<30 + 5)
	held := []darwinResidue{{Name: "C", Bytes: 4096}}
	ledger := darwinRotationLedger{Pending: &darwinRetiredAccount{UID: pending, Replacement: replacement}, Retired: []darwinRetiredAccount{
		{UID: active, Residue: held}, {UID: pending, Residue: held}, {UID: clean, Residue: held},
		{UID: busy, Residue: held}, {UID: replacement, Residue: held}, {UID: empty, Residue: []darwinResidue{{Name: "C"}}},
	}}
	var reclaimed []uint32
	full, tried := true, map[uint32]bool{}
	run := func() (bool, bool) {
		return ledger.reclaimRetired([]uint32{active}, tried, func() bool { return full }, func(uid uint32) error {
			if uid == busy {
				return errors.New("account still has processes")
			}
			return nil
		}, func(uid uint32, _ []darwinResidue) []darwinResidue {
			reclaimed = append(reclaimed, uid)
			return nil
		})
	}
	if changed, more := run(); changed || !more || len(reclaimed) != 0 {
		t.Fatalf("a finished batch went on: changed=%v more=%v %v", changed, more, reclaimed)
	}
	full = false
	if changed, more := run(); !changed || more || !slices.Equal(reclaimed, []uint32{clean}) {
		t.Fatalf("deleted for the wrong accounts: changed=%v more=%v %v", changed, more, reclaimed)
	}
	if len(ledger.Retired) != 6 || len(ledger.Retired[2].Residue) != 0 || len(ledger.Retired[3].Residue) != 1 {
		t.Fatalf("lost a reserved UID or a busy account's record: %+v", ledger.Retired)
	}
	if err := verifyDarwinRetiredUID(uint32(os.Getuid())); err == nil {
		t.Fatal("accepted a UID that still has an account")
	}
}

func TestDarwinReclaimGoesOnPastWhatItCannotDelete(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("the undeletable fixture requires a non-root test process")
	}
	base := darwinTestRoot(t)
	outside := filepath.Join(base, "outside")
	container := filepath.Join(base, "container")
	kept := filepath.Join(container, "C", "kept")
	for _, dir := range []string{outside, kept, filepath.Join(container, "C", "clang")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{filepath.Join(outside, "file"), filepath.Join(kept, "file"), filepath.Join(container, "C", "clang", "a.pcm")} {
		if err := os.WriteFile(path, make([]byte, 64<<10), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(outside, filepath.Join(container, "C", "link")); err != nil {
		t.Fatal(err)
	}
	locked := filepath.Join(container, "C", "clang", "a.pcm")
	if err := unix.Chflags(locked, unix.UF_IMMUTABLE); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Chflags(locked, 0) })
	if err := os.Chmod(kept, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(kept, 0700) })
	root, err := os.OpenRoot(container)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	parent, err := root.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	left, present := clearDarwinResidue(t.Context(), root, parent, darwinResidue{Name: "C"})
	if names, err := darwinNames(root, "C"); err != nil || !slices.Equal(names, []string{"kept"}) {
		t.Fatalf("left %q %v, want only what could not be deleted", names, err)
	}
	if !present || left.Bytes < 64<<10 {
		t.Fatalf("what is left was not measured: %+v %v", left, present)
	}
	if _, err := os.Stat(filepath.Join(outside, "file")); err != nil {
		t.Fatal("deletion followed a link out of the folder:", err)
	}
	if err := os.Chmod(kept, 0700); err != nil {
		t.Fatal(err)
	}
	if _, present := clearDarwinResidue(t.Context(), root, parent, left); present {
		t.Fatal("a folder that is gone was still recorded")
	}
}

// Something can keep swapping folders for links while the helper deletes them.
func TestDarwinReclaimNeverFollowsASwappedFolder(t *testing.T) {
	base := darwinTestRoot(t)
	outside, tree := filepath.Join(base, "outside"), filepath.Join(base, "tree")
	const files, folders, rounds = 200, 40, 8
	fill := func(dir string, n int) {
		t.Helper()
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		for i := range n {
			if err := os.WriteFile(filepath.Join(dir, strconv.Itoa(i)), nil, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	fill(outside, files)
	parent, err := os.Open(base)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	for round := range rounds {
		for i := range folders {
			fill(filepath.Join(tree, strconv.Itoa(i)), 40)
		}
		link := filepath.Join(base, "link"+strconv.Itoa(round))
		if err := os.Symlink(outside, link); err != nil {
			t.Fatal(err)
		}
		stop, swaps := make(chan struct{}), make(chan int)
		go func() {
			n := 0
			for i := 0; ; i++ {
				select {
				case <-stop:
					swaps <- n
					return
				default:
				}
				folder := filepath.Join(tree, strconv.Itoa(i%folders))
				if unix.RenamexNp(folder, link, unix.RENAME_SWAP) == nil {
					n++
					_ = unix.RenamexNp(folder, link, unix.RENAME_SWAP)
				}
			}
		}()
		_ = removeDarwinTree(t.Context(), parent, "tree")
		close(stop)
		if n := <-swaps; n == 0 {
			t.Fatal("nothing was swapped during the deletion")
		}
		left, err := os.ReadDir(outside)
		if err != nil || len(left) != files {
			t.Fatalf("round %d deleted files outside the folder: %d of %d left, %v", round, len(left), files, err)
		}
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

func TestDarwinRetirementStatusRejectsPartialReport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "status")
	if got := readDarwinRetirementStatus(path); got.Retired != 0 || got.Fault != "" {
		t.Fatalf("missing optional status: %+v", got)
	}
	if err := os.WriteFile(path, []byte(`{"retired":4,"known_bytes":"unreadable","fault":"old fault"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if got := readDarwinRetirementStatus(path); got.Retired != 0 || got.Fault != "macOS job retirement status could not be decoded" {
		t.Fatalf("damaged report looked like a current reading: %+v", got)
	}
	if got := readDarwinRetirementStatus(filepath.Dir(path)); got.Fault != "macOS job retirement status could not be read" {
		t.Fatalf("read error was hidden: %+v", got)
	}
	if err := os.WriteFile(path, []byte(`{"retired":4,"known_bytes":42,"fault":"disk floor"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if got := readDarwinRetirementStatus(path); got.Retired != 4 || got.KnownBytes != 42 || got.Fault != "disk floor" {
		t.Fatalf("replaced report did not recover: %+v", got)
	}
}

func TestDarwinRetirementStatus(t *testing.T) {
	ledger := darwinRotationLedger{Retired: []darwinRetiredAccount{{
		UID: 1 << 30, Residue: []darwinResidue{
			{Bytes: 2 << 30},
			{Parent: "0", Unmeasured: 2}, {Parent: "T", Unmeasured: 3}, {Parent: "C", Unmeasured: 4},
		},
	}}}
	status := ledger.status()
	classes := status.UnmeasuredByClass
	if status.Retired != 1 || status.KnownBytes != 2<<30 || status.Unmeasured != 9 ||
		classes.UserDir != 2 || classes.Temp != 3 || classes.Cache != 4 {
		t.Fatalf("status lost measured or opaque data: %+v", status)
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
			names, err := darwinNames(root, ".")
			if err != nil {
				t.Fatal(err)
			}
			probes := 0
			err = auditDarwinPublicResidue(darwinOpaqueTree{root, tc.file, tc.rootOpaque}, st.Uid, parent, st, names, false, func(request darwinResidueProbe) error {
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
	if err != nil || len(left) != 1 || left[0].Name != "T" {
		t.Fatalf("private cache was not listed: %+v %v", left, err)
	}
	if got, err := os.ReadFile(fixture); err != nil || string(got) != "old data" {
		t.Fatalf("the audit changed the old cache: %q %v", got, err)
	}
	if err := darwinChmodACLContext(t.Context(), cache, false, "+a", "everyone allow search"); err != nil {
		t.Fatal(err)
	}
	if _, err := auditDarwinAccountContainer(parent, uint32(os.Getuid()), probe); err == nil {
		t.Fatal("accepted an owner-only temp directory whose ACL grants search")
	}
	if err := darwinChmodACLContext(t.Context(), cache, false, "-N"); err != nil {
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
	if err != nil || !slices.ContainsFunc(left, func(dir darwinResidue) bool { return dir.Name == "X" }) {
		t.Fatalf("verified sibling data was omitted: %+v %v", left, err)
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
