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

func TestDarwinLaunchDomainsListsOnlyManagedSubdomains(t *testing.T) {
	out := "system = {\n\tservices = {\n\t\tuser/1073741825\n\t}\n\tsubdomains = {\n" +
		"\t\tuser/501\n\t\tuser/1073741826\n\t\tgui/1073741827\n\t}\n}\n"
	got, err := parseDarwinLaunchDomains(out)
	if err != nil || len(got) != 2 || !got[1073741826] || !got[1073741827] {
		t.Fatalf("managed launchd domains = %v, %v", got, err)
	}
	if _, err := parseDarwinLaunchDomains("system = {\n}"); err == nil {
		t.Fatal("treated an unfamiliar launchctl response as an empty domain list")
	}
}

// Run as root against a fixture retired by TestDarwinRetirementKeepsUIDResolvable.
// The "late" phase runs after a request recreates the deleted account's domain.
func TestDarwinRetireRecordExpiry(t *testing.T) {
	raw := os.Getenv("MYCE_TEST_EXPIRY_UID")
	if raw == "" || os.Geteuid() != 0 {
		t.Skip("requires a disposable macOS job account")
	}
	uid, err := parseDarwinJobUID(raw)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	name, err := lookupDarwinLocalUID(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	ledger := darwinRotationLedger{Retired: []darwinRetiredAccount{{UID: uid}}}
	if os.Getenv("MYCE_TEST_EXPIRY_PHASE") == "late" {
		if name != "" {
			t.Fatal("late phase requires a deleted fixture")
		}
		if got, err := ledger.orphanedDomains(ctx); err != nil || !slices.Equal(got, []uint32{uid}) {
			t.Fatalf("orphaned fixture domains = %v, %v", got, err)
		}
		if err := ledger.repairRetiredAudio(ctx); err != nil {
			t.Fatal(err)
		}
		if got, err := darwinLaunchDomains(ctx); err != nil || got[uid] {
			t.Fatalf("late fixture domain survived maintenance: %v, %v", got[uid], err)
		}
		return
	}
	if name != darwinRetiredName(raw) {
		t.Fatalf("unexpected locked retirement fixture %q", name)
	}
	// Simulate the previous helper writing a ledger without expiry fields.
	if err := ledger.indexKeptAccounts(ctx); err != nil || ledger.keptAccounts() != 1 || !ledger.KeptRecordsIndexed {
		t.Fatalf("could not recover the locked record after downgrade: %v", err)
	}
	if changed, err := ledger.pruneRetiredAccounts(ctx, nil, false); changed || err != nil {
		t.Fatalf("unexpired retirement was touched: %v, %v", changed, err)
	}
	ledger.Retired[0].ResolveUntil = time.Now().Add(-time.Minute).Unix()
	if changed, err := ledger.pruneRetiredAccounts(ctx, []uint32{uid}, false); changed || err != nil {
		t.Fatalf("an expired UID on the active roster was touched: %v, %v", changed, err)
	}
	if changed, err := ledger.pruneRetiredAccounts(ctx, nil, false); !changed || err != nil || ledger.keptAccounts() != 0 {
		t.Fatalf("expired retirement was kept: %v, %v", changed, err)
	}
	if got, err := darwinLaunchDomains(ctx); err != nil || got[uid] {
		t.Fatalf("domain survived fixture expiration: %v, %v", got[uid], err)
	}
}

// Run as root with a disposable locked record named _myce_job_test_<uid>.
// The fixture can start in the job group or be demoted before the first call
// to exercise recovery after an interrupted retirement. Run the test again
// in a fresh process after retirement to check the maintenance lookup.
func TestDarwinRetirementKeepsUIDResolvable(t *testing.T) {
	raw := os.Getenv("MYCE_TEST_RETIRE_UID")
	if raw == "" || os.Geteuid() != 0 {
		t.Skip("requires a disposable macOS job account")
	}
	uid, err := parseDarwinJobUID(raw)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	name, err := lookupDarwinLocalUID(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	if name == darwinRetiredName(raw) {
		if err := verifyDarwinRetiredUID(uid); err != nil {
			t.Fatal(err)
		}
		if _, err := darwinJobAccount(uid); err == nil {
			t.Fatal("retired UID still qualifies as a job account")
		}
		return
	}
	if name != "_myce_job_test_"+raw {
		t.Fatalf("refusing to retire an account outside the test fixture: %q", name)
	}
	for range 2 {
		if err := retireDarwinAccount(ctx, uid); err != nil {
			t.Fatal(err)
		}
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

func TestDarwinRetiredCleanupKeepsRosterAndPendingUIDs(t *testing.T) {
	const active, pending, clean, busy, replacement = uint32(1 << 30), uint32(1<<30 + 1), uint32(1<<30 + 2), uint32(1<<30 + 3), uint32(1<<30 + 4)
	ledger := darwinRotationLedger{Pending: &darwinRetiredAccount{UID: pending, Replacement: replacement}, Retired: []darwinRetiredAccount{
		{UID: active, Residue: []darwinResidue{{Name: "T"}}}, {UID: pending, Residue: []darwinResidue{{Name: "T"}}},
		{UID: clean, Residue: []darwinResidue{{Name: "T"}}}, {UID: busy, Residue: []darwinResidue{{Name: "T"}}}, {UID: replacement, Residue: []darwinResidue{{Name: "T"}}},
		{UID: replacement + 1, Residue: []darwinResidue{{Name: "0"}}},
	}}
	var pruned []uint32
	ledger.refreshRetiredResidue(t.Context(), []uint32{active}, func(uid uint32) error {
		if uid == busy {
			return errors.New("account still has processes")
		}
		return nil
	}, func(_ context.Context, uid uint32, dir darwinResidue) (darwinResidue, bool) {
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

func TestDarwinRetiredCleanupRetriesSoonWhenBusyMidPass(t *testing.T) {
	ledger := darwinRotationLedger{Retired: []darwinRetiredAccount{{UID: 1 << 30, Residue: []darwinResidue{{Name: "T"}}}}}
	busy := false
	ledger.refreshRetiredResidue(t.Context(), nil, func(uint32) error {
		if busy {
			return errors.New("account has a process")
		}
		return nil
	}, func(_ context.Context, _ uint32, dir darwinResidue) (darwinResidue, bool) {
		busy = true
		return dir, true
	})
	if wait := time.Until(time.Unix(ledger.Retired[0].RetryCleanup, 0)); wait > 2*time.Minute {
		t.Fatalf("an account that became busy waits %v", wait)
	}
}

func TestDarwinRetiredCleanupPrioritizesLargeTemp(t *testing.T) {
	const first = uint32(1 << 30)
	retired := make([]darwinRetiredAccount, 8192)
	for i := range retired {
		retired[i] = darwinRetiredAccount{UID: first + uint32(i), Residue: []darwinResidue{{Name: "C"}, {Name: "T"}}}
	}
	last := &retired[len(retired)-1]
	last.Residue[1].Bytes = 300_000_000
	ledger := darwinRotationLedger{Retired: retired}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var visited uint32
	ledger.refreshRetiredResidue(ctx, nil, func(uint32) error { return nil }, func(_ context.Context, uid uint32, dir darwinResidue) (darwinResidue, bool) {
		visited = uid
		cancel()
		return dir, true
	})
	if visited != last.UID {
		t.Fatalf("visited older UID %d before the large temp folder at UID %d", visited, last.UID)
	}
}

func TestDarwinRetiredCleanupLargeTempFixture(t *testing.T) {
	base := t.TempDir()
	temp := filepath.Join(base, "T")
	if err := os.Mkdir(temp, 0700); err != nil {
		t.Fatal(err)
	}
	for i := range 5836 {
		if err := os.WriteFile(filepath.Join(temp, strconv.Itoa(i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	info, err := root.Lstat("T")
	if err != nil {
		t.Fatal(err)
	}
	st := info.Sys().(*syscall.Stat_t)
	// Exercise the native census on an unused UID and the deletion walk on
	// test-owned files, without needing administrator access or a job pool.
	const uid = 1<<31 - 1
	ledger := darwinRotationLedger{Retired: []darwinRetiredAccount{{UID: uid, Residue: []darwinResidue{
		{Name: "T", Device: st.Dev, Bytes: 300_000_000},
	}}}}
	start := time.Now()
	passes := 0
	for ; passes < 3 && ledger.status().PendingCleanup != 0; passes++ {
		ledger.Retired[0].RetryCleanup = 0 // the retry interval has elapsed
		ledger.refreshRetiredResidue(t.Context(), nil, verifyDarwinRetiredUID, func(ctx context.Context, uid uint32, dir darwinResidue) (darwinResidue, bool) {
			return emptyDarwinCache(ctx, root, dir, st.Ino, func() error { return verifyDarwinRetiredUID(uid) })
		})
	}
	if files, err := os.ReadDir(temp); err != nil || len(files) != 0 || ledger.status().PendingCleanup != 0 {
		t.Fatalf("%d maintenance passes left %d files: %v", passes, len(files), err)
	}
	t.Logf("cleaned 5836 entries in %d passes over %v", passes, time.Since(start))
}

func TestDarwinRetiredContainerAfterDeviceRenumber(t *testing.T) {
	const uid = 1 << 30
	const volume = 20
	dir := darwinResidue{Device: 19, Inode: 41}
	st := syscall.Stat_t{Uid: uid, Dev: volume, Ino: dir.Inode, Flags: unix.SF_NOUNLINK}
	if !sameDarwinRetiredContainer(&st, uid, dir, volume) {
		t.Fatal("rejected a pinned container after its device number changed")
	}
	for _, other := range []syscall.Stat_t{
		{Uid: uid, Dev: 19, Ino: dir.Inode, Flags: unix.SF_NOUNLINK},
		{Uid: uid, Dev: volume, Ino: dir.Inode + 1, Flags: unix.SF_NOUNLINK},
		{Uid: uid + 1, Dev: volume, Ino: dir.Inode, Flags: unix.SF_NOUNLINK},
		{Uid: uid, Dev: volume, Ino: dir.Inode},
	} {
		if sameDarwinRetiredContainer(&other, uid, dir, volume) {
			t.Fatalf("accepted a different or unpinned container: %+v", other)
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
	if err != nil || len(left) != 1 || left[0].Bytes == 0 || left[0].Name != "T" {
		t.Fatalf("private cache was not accounted for: %+v %v", left, err)
	}
	if got, err := os.ReadFile(fixture); err != nil || string(got) != "old data" {
		t.Fatalf("read-only accounting changed the old cache: %q %v", got, err)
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

func TestDarwinRetiredCacheRetry(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(base, "0")
	cache := filepath.Join(base, "C")
	for _, d := range []string{outside, cache, filepath.Join(cache, "nested"), filepath.Join(base, "T")} {
		if err := os.Mkdir(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	locked := filepath.Join(cache, "locked")
	for _, p := range []string{locked, filepath.Join(outside, "keep"), filepath.Join(cache, "nested", "remove")} {
		if err := os.WriteFile(p, make([]byte, 65536), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(outside, filepath.Join(cache, "link")); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chflags(locked, unix.UF_IMMUTABLE); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Chflags(locked, 0) })
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var ledger darwinRotationLedger
	if err := json.Unmarshal([]byte(`{"Boot":123,"Retired":[{"UID":77,"Replacement":78,"Residue":[{"Name":"C","Bytes":0},{"Name":"T","Bytes":999999}]}]}`), &ledger); err != nil {
		t.Fatal(err)
	}
	run := func() {
		ledger.refreshRetiredResidue(t.Context(), nil, func(uint32) error { return nil }, func(ctx context.Context, _ uint32, d darwinResidue) (darwinResidue, bool) {
			info, err := root.Lstat(d.Name)
			if err != nil {
				t.Fatal(err)
			}
			st := info.Sys().(*syscall.Stat_t)
			d.Device = st.Dev
			return emptyDarwinCache(ctx, root, d, st.Ino, func() error { return nil })
		})
	}
	run()
	if got := ledger.status(); got.PendingCleanup != 1 || got.KnownBytes != 65536 {
		t.Fatalf("stale accounting: %+v", got)
	}
	if retry := time.Unix(ledger.Retired[0].RetryCleanup, 0); time.Until(retry) < 59*time.Minute {
		t.Fatalf("protected residue will be retried too soon: %v", time.Until(retry))
	}
	if names, err := darwinNames(root, "C"); err != nil || !slices.Equal(names, []string{"locked"}) {
		t.Fatalf("unexpected survivors %v %v", names, err)
	}
	if err := unix.Chflags(locked, 0); err != nil {
		t.Fatal(err)
	}
	run()
	if _, err := os.Stat(locked); err != nil {
		t.Fatalf("cleanup retried a protected file without waiting: %v", err)
	}
	ledger.Retired[0].RetryCleanup = 0 // the retry interval has elapsed
	run()
	if got := ledger.status(); got.PendingCleanup != 0 || got.KnownBytes != 0 || got.Retired != 1 {
		t.Fatalf("retry: %+v", got)
	}
	for _, d := range []string{"C", "T"} {
		if names, err := darwinNames(root, d); err != nil || len(names) != 0 {
			t.Fatalf("expected empty %s: %v %v", d, names, err)
		}
	}
	if _, err := root.Stat("0/keep"); err != nil {
		t.Fatal(err)
	}
}

func auditDarwinAccountContainer(dir string, uid uint32, probe func(darwinResidueProbe) error) ([]darwinResidue, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return auditDarwinRoot(root, dir, uid, probe)
}

func TestDarwinRetiredCacheRefusesSwappedDirectory(t *testing.T) {
	base := t.TempDir()
	parent, err := os.Open(base)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	cache := filepath.Join(base, "C")
	if err := os.Mkdir(cache, 0700); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(cache)
	if err != nil {
		t.Fatal(err)
	}
	st := info.Sys().(*syscall.Stat_t)
	if err := os.Rename(cache, cache+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(cache, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(cache, "keep")
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := (darwinDeletion{}).emptyFolder(t.Context(), int(parent.Fd()), "C", unix.Stat_t{Dev: st.Dev, Ino: st.Ino}); !errors.Is(err, unix.ESTALE) {
		t.Fatalf("swapped directory: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal(err)
	}
}

func TestDarwinRetiredUIDMustBeManaged(t *testing.T) {
	for _, uid := range []uint32{1<<30 - 1, 1 << 31} {
		if err := verifyDarwinRetiredUID(uid); err == nil {
			t.Errorf("accepted unmanaged UID %d", uid)
		}
	}
}

// Run as root with a freshly retired disposable job account. Its otherwise
// empty C and T must each contain just the marker left by the fixture job.
func TestDarwinRetiredAccountCleanup(t *testing.T) {
	base := os.Getenv("MYCE_TEST_RETIRED_CONTAINER")
	if base == "" || os.Geteuid() != 0 {
		t.Skip("requires a disposable retired macOS account")
	}
	info, err := os.Lstat(base)
	if err != nil {
		t.Fatal(err)
	}
	st := info.Sys().(*syscall.Stat_t)
	uid := st.Uid
	if err := checkDarwinAccountDir(base, uid); err != nil {
		t.Fatal(err)
	}
	if err := verifyDarwinRetiredUID(uid); err != nil {
		t.Fatal(err)
	}
	const marker = "retirement-test"
	for _, name := range []string{"C", "T"} {
		files, err := os.ReadDir(filepath.Join(base, name))
		if err != nil || len(files) != 1 || files[0].Name() != marker || !files[0].Type().IsRegular() {
			t.Fatalf("unexpected disposable %s fixture: %v", name, err)
		}
	}
	cache := darwinResidue{Parent: base, Name: "C", Device: st.Dev, Inode: st.Ino}
	temp := cache
	temp.Name, temp.Bytes = "T", 999999
	ledger := darwinRotationLedger{Retired: []darwinRetiredAccount{{UID: uid, Residue: []darwinResidue{cache, temp}}}}
	run := func() {
		ledger.refreshRetiredResidue(t.Context(), nil, verifyDarwinRetiredUID, measureDarwinRetiredResidue)
	}
	// A ledger entry naming a different container must not authorize deletion.
	ledger.Retired[0].Residue[0].Inode++
	ledger.Retired[0].Residue[1].Inode++
	run()
	if len(ledger.Retired[0].Residue) != 2 {
		t.Fatal("lost records for a different container")
	}
	cache.Device--
	temp.Device--
	ledger.Retired[0].RetryCleanup = 0
	ledger.Retired[0].Residue = []darwinResidue{cache, temp}
	assertIntact := func() {
		t.Helper()
		for _, name := range []string{"C", "T"} {
			if _, err := os.Lstat(filepath.Join(base, name, marker)); err != nil {
				t.Fatalf("premature deletion from %s: %v", name, err)
			}
		}
	}
	assertIntact()
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	// Even a valid retired UID cannot authorize another owner's cache.
	const other = 1<<31 - 1
	if err := verifyDarwinRetiredUID(other); err != nil {
		t.Fatal(err)
	}
	current := cache
	current.Device = st.Dev
	if _, pending := clearDarwinCache(t.Context(), root, other, current); !pending {
		t.Fatal("accepted a different owner")
	}
	assertIntact()
	// A private directory owned by the right UID still needs the system pin.
	scratch := t.TempDir()
	if err := os.Mkdir(filepath.Join(scratch, "C"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(filepath.Join(scratch, "C"), int(uid), -1); err != nil {
		t.Fatal(err)
	}
	unpinned, err := os.OpenRoot(scratch)
	if err != nil {
		t.Fatal(err)
	}
	defer unpinned.Close()
	info, err = unpinned.Lstat("C")
	if err != nil {
		t.Fatal(err)
	}
	if _, pending := clearDarwinCache(t.Context(), unpinned, uid, darwinResidue{Name: "C", Device: info.Sys().(*syscall.Stat_t).Dev}); !pending {
		t.Fatal("accepted an unpinned directory")
	}
	// Simulate the gap between the initial census and the next cache.
	func() {
		cmd := exec.CommandContext(t.Context(), "/bin/sleep", "60")
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: 20}}
		ledger.refreshRetiredResidue(t.Context(), nil, func(id uint32) error {
			if err := verifyDarwinRetiredUID(id); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			return nil
		}, measureDarwinRetiredResidue)
		if cmd.Process == nil {
			t.Fatal("missing first census")
		}
		defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
		assertIntact()
	}()
	ledger.Retired[0].RetryCleanup = 0
	run()
	if got := ledger.status(); got.PendingCleanup != 0 || got.KnownBytes != 0 || got.Retired != 1 {
		t.Fatalf("cleanup: %+v", got)
	}
	for _, name := range []string{"C", "T"} {
		if files, err := os.ReadDir(filepath.Join(base, name)); err != nil || len(files) != 0 {
			t.Fatalf("expected empty %s: %v %v", name, files, err)
		}
	}
}

func TestDarwinRetiredCleanupKeepsEmptyPinnedFolders(t *testing.T) {
	if os.Geteuid() != 0 || os.Getenv("MYCE_TEST_RETIRED_CONTAINER") == "" {
		t.Skip("requires root on a disposable macOS runner")
	}
	base := t.TempDir()
	temp := filepath.Join(base, "T")
	pinned := filepath.Join(temp, "pinned")
	child := filepath.Join(pinned, "pinned-child")
	if err := os.MkdirAll(child, 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{pinned, child} {
		if err := unix.Chflags(path, unix.SF_NOUNLINK); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Chflags(path, 0) })
	}
	if err := os.WriteFile(filepath.Join(child, "remove"), []byte("residue"), 0600); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	info, err := root.Lstat("T")
	if err != nil {
		t.Fatal(err)
	}
	st := info.Sys().(*syscall.Stat_t)
	dir := darwinResidue{Name: "T", Device: st.Dev}
	if left, pending := emptyDarwinCache(t.Context(), root, dir, st.Ino, func() error { return nil }); pending {
		t.Fatalf("empty pinned folders remained pending: %+v", left)
	}
	if files, err := os.ReadDir(child); err != nil || len(files) != 0 {
		t.Fatalf("expected the pinned directory to remain empty: %v, %v", files, err)
	}
}

func TestDarwinRetiredCleanupSkipsSiblingsAndStartsWithLargestFolder(t *testing.T) {
	account := darwinRetiredAccount{Residue: []darwinResidue{{Name: "0", Bytes: 400}, {Name: "C", Bytes: 10}, {Name: "T", Bytes: 300}}}
	var cleaned []string
	account.refresh(t.Context(), func(_ context.Context, _ uint32, dir darwinResidue) (darwinResidue, bool) {
		cleaned = append(cleaned, dir.Name)
		return dir, false
	})
	if !slices.Equal(cleaned, []string{"T", "C"}) || len(account.Residue) != 1 || account.Residue[0].Name != "0" {
		t.Fatalf("cleaned %v, retained %+v", cleaned, account.Residue)
	}
}

func TestDarwinRetiredDirectoryDeadline(t *testing.T) {
	base := t.TempDir()
	if err := os.Mkdir(filepath.Join(base, "C"), 0700); err != nil {
		t.Fatal(err)
	}
	for i := range 128 {
		if err := os.WriteFile(filepath.Join(base, "C", strconv.Itoa(i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	info, err := root.Lstat("C")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	left, present := emptyDarwinCache(ctx, root, darwinResidue{Name: "C", Device: info.Sys().(*syscall.Stat_t).Dev}, info.Sys().(*syscall.Stat_t).Ino, func() error {
		calls++
		cancel()
		return nil
	})
	if !present || calls != 1 || left.Name != "C" {
		t.Fatalf("cleanup deadline: present=%v calls=%d residue=%+v", present, calls, left)
	}
	if names, err := darwinNames(root, "C"); err != nil || len(names) != 128 {
		t.Fatalf("deleted after cancellation: %d files, %v", len(names), err)
	}

	// The UID becomes busy between the first and second unlinks in one folder.
	calls = 0
	_, present = emptyDarwinCache(t.Context(), root, left, info.Sys().(*syscall.Stat_t).Ino, func() error {
		calls++
		if calls > 1 {
			return errors.New("process appeared")
		}
		return nil
	})
	if names, err := darwinNames(root, "C"); err != nil || !present || calls != 2 || len(names) != 127 {
		t.Fatalf("expected one unlink before process appeared: %d checks, %d files, pending %v, %v", calls, len(names), present, err)
	}
	_, present = emptyDarwinCache(t.Context(), root, left, info.Sys().(*syscall.Stat_t).Ino, func() error { return nil })
	if names, err := darwinNames(root, "C"); err != nil || present || len(names) != 0 {
		t.Fatalf("cleanup did not finish: %d files, pending %v, %v", len(names), present, err)
	}
}
