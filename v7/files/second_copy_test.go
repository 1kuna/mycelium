package files

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// copyIndex is an inventory that follows the store and tracks live checkpoints.
type copyIndex struct {
	coldInventory
	live []contract.FileRef
}

func (i *copyIndex) LiveCheckpoints() ([]contract.FileRef, error) { return i.live, nil }

func secondCopies(t *testing.T) (*Store, *ColdTier, *copyIndex, *contract.FakeClock) {
	t.Helper()
	s, c, _, clock := coldFixture(t)
	index := &copyIndex{}
	c.index = index
	s.stored = index.store
	return s, c, index, clock
}

func store(t *testing.T, s *Store, data string) contract.FileRef {
	t.Helper()
	ref := refOf([]byte(data))
	if err := s.Put(t.Context(), strings.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	return ref
}

// copyAll runs passes until no work is ready.
func copyAll(t *testing.T, c *ColdTier) {
	t.Helper()
	for again := true; again; {
		var err error
		if again, err = c.pass(t.Context(), noPause); err != nil {
			t.Fatal(err)
		}
		readings(c.hot)
	}
}

func scanNow(t *testing.T, c *ColdTier) error {
	t.Helper()
	root, err := c.open()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	return c.scan(t.Context(), root, noPause)
}

func counts(t *testing.T, c *ColdTier) contract.FileCopyCounts {
	t.Helper()
	h := c.Health()
	if h.Counts == nil {
		t.Fatalf("no counts in %+v", h)
	}
	return *h.Counts
}

func TestScanFlushesLegacyShareProofWithoutRereading(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	const contents = "copy without recorded flush"
	ref := store(t, s, contents)
	path := blobPath(c.path, ref.SHA256)
	writeFile(t, path, []byte(contents))
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	legacy := fmt.Sprintf("%s %d %d %o\n", ref.SHA256, info.Size(), info.ModTime().UnixNano(), info.Mode())
	writeFile(t, c.copies.proven.path, []byte(legacy))
	if err := scanNow(t, c); err != nil {
		t.Fatal(err)
	}
	if cold, ok := c.copies.cold(ref.SHA256); !ok || cold.checked {
		t.Fatalf("scan should find an unchecked copy: found %v, checked %v", ok, cold.checked)
	}
	root, err := c.openShare()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	flush, verify := c.flush, c.verify
	flushes, reads := 0, 0
	c.flush = func(root *os.Root, path string) error {
		flushes++
		return flush(root, path)
	}
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
		reads++
		return verify(root, path, ref, ctx, t)
	}
	file := blobFile(ref)
	if err := c.checkCopy(t.Context(), root, file, noPause); err != nil {
		t.Fatal(err)
	}
	if flushes != 1 || reads != 0 || !c.copies.get(file.key()).coldGood() {
		t.Fatalf("legacy proof should require only a flush: flushes %d, reads %d", flushes, reads)
	}
	since := clock.Now().Add(-time.Minute)
	if fresh, _ := c.copies.readBack(file.key(), since); fresh {
		t.Fatal("flushing a legacy proof should not count as a fresh read")
	}
	if err := c.checkCopy(t.Context(), root, file, noPause); err != nil {
		t.Fatal(err)
	}
	if fresh, _ := c.copies.readBack(file.key(), since); !fresh || flushes != 2 || reads != 1 {
		t.Fatalf("fresh readback should flush and verify: fresh %v, flushes %d, reads %d", fresh, flushes, reads)
	}
}

func TestRequestedCopyFlushesLegacyProofWithoutRereading(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	const contents = "a copy requested before the background upgrade"
	ref := store(t, s, contents)
	file := blobFile(ref)
	path := blobPath(c.path, ref.SHA256)
	writeFile(t, path, []byte(contents))
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, c.copies.proven.path, []byte(file.key()+" "+stamp(info)+"\n"))
	if err := scanNow(t, c); err != nil {
		t.Fatal(err)
	}
	flush := c.flush
	flushes := 0
	c.flush = func(root *os.Root, path string) error {
		flushes++
		return flush(root, path)
	}
	c.verify = func(*os.Root, string, contract.FileRef, context.Context, *turn) error {
		return errors.New("unexpected readback during a request")
	}
	if tried, away, err := c.saveNow(t.Context(), &errand{file: file}, noPause); err != nil || !tried || away {
		t.Fatalf("request should upgrade the legacy proof: tried %v, away %v, err %v", tried, away, err)
	}
	fresh, _ := c.copies.readBack(file.key(), clock.Now().Add(-time.Minute))
	if flushes != 1 || !c.copies.get(file.key()).coldGood() || fresh {
		t.Fatalf("request should leave a flushed proof without a fresh read: flushes %d, fresh read %v", flushes, fresh)
	}
}

func TestCopyHealthReportsOverdueComparisons(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	clock.Advance(2 * scanEvery)
	if got := c.Health(); got.State != "waiting" || !strings.Contains(got.Reason, "comparison is overdue") || got.Counts != nil {
		t.Errorf("health without a first comparison = %+v", got)
	}
	store(t, s, "result")
	copyAll(t, c)
	clock.Advance(2*scanEvery - time.Nanosecond)
	if got := c.Health(); got.State != "ready" {
		t.Fatalf("health before the deadline = %+v", got)
	}
	clock.Advance(time.Nanosecond)
	if got := c.Health(); got.State != "waiting" || !strings.Contains(got.Reason, "comparison is overdue") ||
		got.Counts == nil || got.Counts.Files != 1 {
		t.Errorf("health after two missed comparisons = %+v", got)
	}

	// Fail a share listing without losing the previously copied file.
	broken := filepath.Join(c.path, "blobs", "zz")
	if err := os.WriteFile(broken, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	copyAll(t, c)
	if got := c.Health(); got.State != "waiting" || !strings.Contains(got.Reason, "comparison is overdue") ||
		!strings.Contains(got.Reason, "some files could not be read") {
		t.Errorf("partial comparison health = %+v", got)
	}
	if err := os.Remove(broken); err != nil {
		t.Fatal(err)
	}
	clock.Advance(scanEvery)
	copyAll(t, c)
	if got := c.Health(); got.State != "ready" || got.Reason != "" {
		t.Fatalf("health after comparison resumed = %+v", got)
	}
}

func TestEveryFileGetsASecondCopyWithoutDiskPressure(t *testing.T) {
	s, c, index, _ := secondCopies(t)
	if h := c.Health(); h.State != "starting" || h.Counts != nil {
		t.Fatalf("health claimed counts before any comparison: %+v", h)
	}
	backlog := []contract.FileRef{store(t, s, "old result"), store(t, s, "older input")}
	checkpoint := store(t, s, "what a live job resumes from")
	index.live = []contract.FileRef{checkpoint}
	var order []string
	flush := c.flush
	c.flush = func(root *os.Root, path string) error {
		order = append(order, filepath.Base(path))
		return flush(root, path)
	}
	copyAll(t, c)
	if len(order) != 3 || order[0] != checkpoint.SHA256 {
		t.Fatalf("copied in order %v, want %s first", order, checkpoint.SHA256)
	}
	for _, ref := range append(backlog, checkpoint) {
		assertHot(t, s, ref, true)
	}
	if n := counts(t, c); n != (contract.FileCopyCounts{Files: 3}) || c.Health().State != "ready" {
		t.Fatalf("after the backlog: %+v", c.Health())
	}
	// A new file counts as single until its own copy lands.
	fresh := store(t, s, "new result")
	if n := counts(t, c); n.OneCopy != 1 || n.QueueDiskOnlyBytes != fresh.SizeBytes {
		t.Fatalf("new file: %+v", n)
	}
	copyAll(t, c)
	if n := counts(t, c); n.OneCopy != 0 || n.Files != 4 {
		t.Fatalf("after its copy: %+v", n)
	}
	if err := s.Remove(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	if n := counts(t, c); n.Files != 3 || n.OneCopy != 0 {
		t.Fatalf("after expiry: %+v", n)
	}
}

func TestUnreadableLocalFileDoesNotStopTheRest(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spoil func(t *testing.T, path string)
	}{
		{"wrong bytes", func(t *testing.T, path string) { writeFile(t, path, []byte("ROTS on disk")) }},
		{"open fails", func(t *testing.T, path string) {
			if err := errors.Join(os.Remove(path), os.Symlink(path, path)); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		for _, pressure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, pressure %v", tc.name, pressure), func(t *testing.T) {
				s, c, _, clock := secondCopies(t)
				copyAll(t, c)
				bad, good := store(t, s, "rots on disk"), store(t, s, "still fine")
				tc.spoil(t, s.blobPath(bad.SHA256))
				if pressure {
					forceCold(s)
				}
				var tries int
				disk := c.disk
				c.disk = func(root *os.Root) (uint64, uint64, error) { tries++; return disk(root) }
				once := 0 // the queue has read its own copy, so nobody copies it again
				for i := range 10 {
					clock.Advance(time.Minute)
					copyAll(t, c)
					if i == 0 {
						once = tries
					}
				}
				if n := counts(t, c); n.Unreadable != 1 || n.NoCopy != 1 || n.OneCopy != 0 {
					t.Fatalf("health hid the damaged file: %+v", n)
				}
				if _, err := os.Stat(blobPath(c.path, good.SHA256)); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(blobPath(c.path, bad.SHA256)); !missing(err) {
					t.Fatalf("damaged bytes reached the share: %v", err)
				}
				if tries != once {
					t.Fatalf("started %d copies after the damage was known", tries-once)
				}
			})
		}
	}
}

// A folder nobody can read or write, on either disk, or a queue disk gone
// read-only costs only what it holds.
func TestBrokenFoldersDoNotStopTheRest(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("folder modes don't bind this user")
	}
	shard := func(root string, ref contract.FileRef) string { return filepath.Dir(blobPath(root, ref.SHA256)) }
	for _, tc := range []struct {
		name   string
		broken func(hot, share string, victim contract.FileRef) string
		mode   os.FileMode
		lost   bool // the victim can't be copied
	}{
		{"read-only store", func(hot, _ string, _ contract.FileRef) string { return hot }, 0o500, false},
		{"local shard", func(hot, _ string, v contract.FileRef) string { return shard(hot, v) }, 0, true},
		{"local shard not listed", func(hot, _ string, v contract.FileRef) string { return shard(hot, v) }, 0o300, false},
		{"local blobs not listed", func(hot, _ string, _ contract.FileRef) string { return filepath.Join(hot, "blobs") }, 0o300, false},
		{"local wheels", func(hot, _ string, _ contract.FileRef) string { return filepath.Join(hot, wheelsFolder) }, 0, false},
		{"share's shard", func(_, share string, v contract.FileRef) string { return shard(share, v) }, 0, true},
		{"share's shard read-only", func(_, share string, v contract.FileRef) string { return shard(share, v) }, 0o500, true},
		{"share's wheels", func(_, share string, _ contract.FileRef) string { return filepath.Join(share, wheelsFolder) }, 0, false},
		{"share's tmp", func(_, share string, _ contract.FileRef) string { return filepath.Join(share, "tmp") }, 0, false},
	} {
		for _, pressure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, pressure %v", tc.name, pressure), func(t *testing.T) {
				s, c, _, clock := secondCopies(t)
				var refs []contract.FileRef
				for i := range 6 {
					refs = append(refs, store(t, s, fmt.Sprintf("accepted file %d", i)))
				}
				victim, rest := refs[0], refs[1:]
				broken := tc.broken(s.root, c.path, victim)
				if err := os.MkdirAll(broken, 0o700); err != nil {
					t.Fatal(err)
				}
				var folders []string
				if tc.name == "read-only store" { // every folder of it
					if err := filepath.WalkDir(broken, func(path string, d fs.DirEntry, err error) error {
						if err == nil && d.IsDir() {
							folders = append(folders, path)
						}
						return err
					}); err != nil {
						t.Fatal(err)
					}
				} else {
					folders = []string{broken}
				}
				for _, folder := range folders {
					if err := os.Chmod(folder, tc.mode); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = os.Chmod(folder, 0o700) })
				}
				if pressure {
					forceCold(s)
				}
				var starts, reads int
				disk, verify := c.disk, c.verify
				c.disk = func(root *os.Root) (uint64, uint64, error) { starts++; return disk(root) }
				c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
					reads++
					return verify(root, path, ref, ctx, t)
				}
				for range 20 {
					copyAll(t, c)
					clock.Advance(time.Minute)
				}
				for _, ref := range rest {
					if got, err := os.ReadFile(blobPath(c.path, ref.SHA256)); err != nil || refOf(got) != ref {
						t.Errorf("no second copy of an unharmed file: %q, %v", got, err)
					}
				}
				if starts > len(refs)+2 || reads != 0 { // one before the first scan, and one more a minute later
					t.Errorf("%d copies started and %d read back in twenty minutes", starts, reads)
				}
				h := c.Health()
				if tc.lost && (h.State != "waiting" || h.Counts.OneCopy+h.Counts.NoCopy != 1) || !tc.lost && h.Counts.OneCopy != 0 {
					t.Errorf("health: %+v %+v", h, h.Counts)
				}
				if tc.name == "read-only store" {
					for range 40 { // copies age, and none can replace the local file
						clock.Advance(time.Minute)
						copyAll(t, c)
					}
					if reads != 0 {
						t.Errorf("read %d copies back for local files that can't be removed", reads)
					}
				}
			})
		}
	}
}

// Making room reads a copy back and finds it damaged, with its size and time
// unchanged. Whatever stops the repair, the damaged copy never counts again,
// and the file is repaired once it can be.
func TestDamagedCopyStaysUncountedUntilRepaired(t *testing.T) {
	const good, damaged = "accepted bytes", "acCepted bytes"
	for _, stop := range []string{"restart", "pause", "share error", "share at its floor", "local file bad too"} {
		t.Run(stop, func(t *testing.T) {
			s, c, index, clock := secondCopies(t)
			ref := store(t, s, good)
			index.coldInventory.live = []contract.FileRef{ref}
			copyAll(t, c)
			path := blobPath(c.path, ref.SHA256)
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			writeFile(t, path, []byte(damaged))
			if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
				t.Fatal(err)
			}
			var paused bool // which Run reports, not pass
			honest := func(when string) {
				t.Helper()
				got, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if h := c.Health(); string(got) != good && h.Counts != nil && (h.Counts.OneCopy+h.Counts.NoCopy != 1 || !paused && h.State == "ready") {
					t.Fatalf("%s, the damaged copy counts: %+v %+v", when, h, h.Counts)
				}
			}

			clock.Advance(scanEvery)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var stopped bool
			disk := c.disk
			c.disk = func(root *os.Root) (uint64, uint64, error) {
				if stopped {
					return disk(root)
				}
				stopped = true
				switch stop { // the repair has begun
				case "restart":
					cancel()
				case "pause":
					paused = true
				case "share error":
					return 0, 0, errors.New("input/output error")
				case "share at its floor":
					return 1, 10000, nil
				}
				return disk(root)
			}
			if stop == "local file bad too" {
				writeFile(t, s.blobPath(ref.SHA256), []byte(damaged))
			}
			forceCold(s)
			_, _ = c.pass(ctx, func() bool { return paused })
			if !stopped {
				t.Fatal("no repair began")
			}
			if stop != "restart" {
				honest("as the repair stopped")
			}
			s.disk = roomy
			if stop == "restart" {
				if s, err = OpenStore(s.root, 100); err != nil {
					t.Fatal(err)
				}
				s.disk = roomy
				c = s.WithColdTier(c.path, "", 100, index, clock, nil)
				c.disk = disk
				root, err := c.open()
				if err != nil {
					t.Fatal(err)
				}
				defer root.Close()
				if err := c.scan(t.Context(), root, noPause); err != nil {
					t.Fatal(err)
				}
				honest("after the restart")
			}
			paused = false
			for range 3 { // a pass now, the next minute and after the next comparison
				copyAll(t, c)
				honest("later")
				clock.Advance(time.Minute)
				copyAll(t, c)
				honest("a minute later")
				clock.Advance(scanEvery)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			n := counts(t, c)
			switch stop {
			case "local file bad too":
				if n.NoCopy != 1 || n.Unreadable != 1 {
					t.Fatalf("no good copy is left: %+v", n)
				}
			default:
				if string(got) != good || n != (contract.FileCopyCounts{Files: 1}) || c.Health().State != "ready" {
					t.Fatalf("not repaired: %q %+v %+v", got, c.Health(), n)
				}
			}
		})
	}
}

// A share that gives back other bytes than it was given is not asked forever.
func TestReplacementCopyIsReadBack(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	ref := store(t, s, "accepted bytes")
	writeFile(t, blobPath(c.path, ref.SHA256), []byte("acCepted bytes"))
	reads := 0
	c.verify = func(*os.Root, string, contract.FileRef, context.Context, *turn) error { reads++; return ErrIntegrity }
	for range 30 {
		copyAll(t, c)
		if h := c.Health(); h.Counts.OneCopy != 1 || h.State == "ready" {
			t.Fatalf("a copy that never read back counts: %+v %+v", h, h.Counts)
		}
		clock.Advance(time.Minute)
	}
	if reads != 2 {
		t.Fatalf("read back %d times in half an hour", reads)
	}
}

func TestFoundCopiesCountOnceReadBack(t *testing.T) {
	s, c, index, _ := secondCopies(t)
	fine, rotten := store(t, s, "fine"), store(t, s, "good bytes")
	lost := refOf([]byte("only here"))
	index.store(lost)
	writeFile(t, blobPath(c.path, fine.SHA256), []byte("fine"))
	writeFile(t, blobPath(c.path, rotten.SHA256), []byte("GOOD bytes"))
	writeFile(t, blobPath(c.path, lost.SHA256), []byte("ONLY here"))
	if err := scanNow(t, c); err != nil {
		t.Fatal(err)
	}
	if n := counts(t, c); n.Unchecked != 3 || n.OneCopy != 3 {
		t.Fatalf("copies counted by name alone: %+v", n)
	}
	copyAll(t, c)
	if n := counts(t, c); n != (contract.FileCopyCounts{Files: 3, NoCopy: 1}) {
		t.Fatalf("after reading back: %+v", n)
	}
	if got, err := os.ReadFile(blobPath(c.path, rotten.SHA256)); err != nil || string(got) != "good bytes" {
		t.Fatalf("damaged copy was not replaced: %q, %v", got, err)
	}

	// A restarted queue remembers. One that lost its disk does not.
	reads := func(s *Store) (n int) {
		c := s.WithColdTier(c.path, "", 1, index, c.clock, nil)
		c.disk = func(*os.Root) (uint64, uint64, error) { return 9000, 10000, nil }
		verify := c.verify
		c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
			n++
			return verify(root, path, ref, ctx, t)
		}
		copyAll(t, c)
		return n
	}
	if n := reads(s); n != 1 { // the bad one, which has no local bytes to replace it
		t.Errorf("a restart read %d copies back", n)
	}
	empty, err := OpenStore(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	empty.disk = roomy
	if n := reads(empty); n != 3 {
		t.Errorf("a new disk read %d copies back", n)
	}
}

// Reading old copies back can take days, so a new file must not wait for
// even one of them.
func TestNewFilesGoBeforeReadingOldOnesBack(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	s.disk = roomy
	c.disk = func(*os.Root) (uint64, uint64, error) { return 1 << 40, 1 << 41, nil }
	old := store(t, s, strings.Repeat("o", 4*mib))
	index.coldInventory.live = []contract.FileRef{old}
	writeFile(t, blobPath(c.path, old.SHA256), []byte(strings.Repeat("o", 4*mib)))
	var fresh contract.FileRef
	var armed bool
	c.clock = landingClock{clock, &armed, func() {
		clock.Advance(scanEvery) // the next scan is due as well
		fresh = store(t, s, "new result")
		index.coldInventory.live = append(index.coldInventory.live, fresh)
	}}
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, turn *turn) error {
		armed = ref == old
		err := verify(root, path, ref, ctx, turn)
		if ref != old {
			return err
		}
		if _, missing := os.Stat(blobPath(c.path, fresh.SHA256)); missing != nil {
			t.Errorf("the new file waited for the whole check: %v", missing)
		}
		return err
	}
	copyAll(t, c)
	if n := counts(t, c); fresh == (contract.FileRef{}) || n != (contract.FileCopyCounts{Files: 2}) {
		t.Fatalf("%+v", n)
	}
}

// landingClock calls land once, the first time it is read after arming.
type landingClock struct {
	contract.Clock
	armed *bool
	land  func()
}

func (c landingClock) Now() time.Time {
	if *c.armed {
		*c.armed = false
		c.land()
	}
	return c.Clock.Now()
}

func TestReuploadDuringExpiryKeepsItsCopy(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	ref := store(t, s, "stored again")
	copyAll(t, c)
	open := c.open
	c.open = func() (*os.Root, error) {
		c.open = open
		store(t, s, "stored again") // after the local unlink, before the share's
		return open()
	}
	if err := s.Remove(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	if n := counts(t, c); n.Files != 1 || n.QueueDiskOnly != 1 {
		t.Fatalf("lost sight of the new upload: %+v", n)
	}
	clock.Advance(time.Minute)
	copyAll(t, c)
	if _, err := os.Stat(blobPath(c.path, ref.SHA256)); err != nil || counts(t, c).OneCopy != 0 {
		t.Fatalf("new upload has no second copy: %v, %+v", err, counts(t, c))
	}
}

func TestProjectWheelsSurviveTheQueueDisk(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	ref := refOf([]byte("wheel"))
	put := func(s *Store) {
		t.Helper()
		if err := s.putProjectWheel(t.Context(), strings.NewReader("wheel"), s.projectWheelPath(WheelScope("p"), ref.SHA256), ref); err != nil {
			t.Fatal(err)
		}
	}
	put(s)
	copyAll(t, c)
	if n := counts(t, c); n != (contract.FileCopyCounts{Files: 1}) {
		t.Fatalf("after copying: %+v", n)
	}
	fresh, err := OpenStore(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	fresh.disk = roomy
	c = fresh.WithColdTier(c.path, "", 1, index, clock, nil)
	check := func() {
		t.Helper()
		if ok, err := fresh.ProjectWheelPresent("p", ref); !ok || err != nil {
			t.Fatalf("wheel present = %v, %v", ok, err)
		}
		if ok, err := fresh.ProjectWheelPresent("other", ref); ok || err != nil {
			t.Fatalf("another project sees the wheel: %v, %v", ok, err)
		}
	}
	check() // from the share, at once
	copyAll(t, c)
	if n := counts(t, c); n != (contract.FileCopyCounts{Files: 1}) {
		t.Fatalf("wheel did not return to the queue's disk: %+v", n)
	}
	c.open = func() (*os.Root, error) { return nil, unavailable() }
	if got, err := os.ReadFile(fresh.projectWheelPath(WheelScope("p"), ref.SHA256)); err != nil || string(got) != "wheel" {
		t.Fatalf("%q, %v", got, err)
	}
}

func TestDetachedShareNeverUnlinksLocalFiles(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	ref := store(t, s, "must stay local")
	index.coldInventory.live = []contract.FileRef{ref}
	copyAll(t, c)
	forceCold(s)
	clock.Advance(coldMinAge)
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
		if err := verify(root, path, ref, ctx, t); err != nil {
			return err
		}
		// The share goes away after its copy passed every check.
		return os.Rename(c.path, c.path+".detached")
	}
	if again, err := c.pass(t.Context(), noPause); err == nil || again {
		t.Fatalf("pass over a detached share = %v, %v", again, err)
	}
	for range 3 {
		clock.Advance(scanEvery)
		if _, err := c.pass(t.Context(), noPause); err == nil {
			t.Fatal("a missing share passed")
		}
	}
	assertHot(t, s, ref, true)
	s.disk = roomy
	late := store(t, s, "stored while detached")
	if n := counts(t, c); n.QueueDiskOnly != 1 {
		t.Fatalf("a file stored during the outage: %+v", n)
	}
	if err := os.Rename(c.path+".detached", c.path); err != nil {
		t.Fatal(err)
	}
	c.verify = verify
	clock.Advance(time.Minute)
	copyAll(t, c)
	if n := counts(t, c); n.OneCopy != 0 {
		t.Fatalf("after the share returned: %+v", n)
	}
	readBlob(t, s, late, "stored while detached")
}

func TestUnindexedSharedFilesAreAdopted(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	kept := refOf([]byte("stored after the backup"))
	writeFile(t, blobPath(c.path, kept.SHA256), []byte("stored after the backup"))
	writeFile(t, s.gonePath(kept.SHA256), nil) // it had expired once before
	damaged := refOf([]byte("whole"))
	writeFile(t, blobPath(c.path, damaged.SHA256), []byte("hole"))
	// A file too big for the share waits, and a queue without a leader
	// refuses the row at first. Neither hides what still needs a row.
	big := store(t, s, strings.Repeat("too big for the share", 10))
	c.disk = func(*os.Root) (uint64, uint64, error) { return 200, 10000, nil }
	accept, reads, verify := s.stored, 0, c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
		if ref == kept {
			reads++
		}
		return verify(root, path, ref, ctx, t)
	}
	s.stored = func(contract.FileRef) error { return errors.New("no leader") }
	for range 3 {
		copyAll(t, c)
		if h := c.Health(); h.State != "waiting" || h.Counts.Unindexed == 0 {
			t.Fatalf("health hid a file without a row: %+v %+v", h, h.Counts)
		}
		clock.Advance(time.Minute)
	}
	s.stored = accept
	for range 3 {
		copyAll(t, c)
		clock.Advance(time.Minute)
	}
	if h := c.Health(); h.State != "waiting" || h.Counts.Unindexed != 0 || h.Counts.QueueDiskOnly != 1 || reads != 1 {
		t.Fatalf("read back %d times: %+v %+v", reads, h, h.Counts)
	}
	if err := s.Remove(t.Context(), big); err != nil {
		t.Fatal(err)
	}
	index.mu.Lock()
	index.refs = slices.DeleteFunc(index.refs, func(ref contract.FileRef) bool { return ref == big })
	index.mu.Unlock()
	readBlob(t, s, kept, "stored after the backup")
	if refs, _ := index.OldestFiles(); len(refs) != 1 || refs[0] != kept {
		t.Fatalf("indexed %+v, want only %+v", refs, kept)
	}
	if _, err := os.Stat(blobPath(c.path, damaged.SHA256)); !missing(err) {
		t.Fatalf("a damaged file no row names stayed forever: %v", err)
	}
	if err := s.Remove(t.Context(), kept); err != nil { // what retention does
		t.Fatal(err)
	}
	if _, err := os.Stat(blobPath(c.path, kept.SHA256)); !missing(err) {
		t.Fatalf("retention left the adopted file: %v", err)
	}
}

func TestFileLandingDuringAScanIsCounted(t *testing.T) {
	s, c, index, _ := secondCopies(t)
	store(t, s, "before")
	var during contract.FileRef
	c.index = landingIndex{index, func() { during = store(t, s, "during") }}
	if err := scanNow(t, c); err != nil {
		t.Fatal(err)
	}
	c.index = index
	if n := counts(t, c); n.Files != 2 || n.QueueDiskOnly != 2 {
		t.Fatalf("scan lost a landing: %+v", n)
	}
	copyAll(t, c)
	if _, err := os.Stat(blobPath(c.path, during.SHA256)); err != nil {
		t.Fatal(err)
	}
}

type landingIndex struct {
	ColdIndex
	land func()
}

func (i landingIndex) OldestFiles() ([]contract.FileRef, error) {
	refs, err := i.ColdIndex.OldestFiles()
	i.land()
	return refs, err
}

// workClock counts what a copy spends resting.
type workClock struct {
	*contract.FakeClock
	rested time.Duration
}

func (c *workClock) After(d time.Duration) <-chan time.Time {
	c.rested += d
	c.Advance(d)
	ready := make(chan time.Time, 1)
	ready <- c.Now()
	return ready
}

type slowReader struct {
	r     io.Reader
	clock *workClock
	takes time.Duration
}

func (r slowReader) Read(p []byte) (int, error) {
	r.clock.Advance(r.takes)
	return r.r.Read(p)
}

// A copy rests as long as it works, so a disk ten times slower under
// production load gets rests ten times longer. Waiting for the configured
// rate is rest already, and urgent room for uploads takes none.
func TestBackgroundCopyYields(t *testing.T) {
	run := func(takes time.Duration, rate int64, urgent bool) (worked, rested time.Duration) {
		clock := &workClock{FakeClock: contract.NewFakeClock(time.Unix(0, 0))}
		src, err := os.Open(os.DevNull)
		if err != nil {
			t.Fatal(err)
		}
		defer src.Close()
		turn := newTurn(t.Context(), clock, src, speed{rests: func() bool { return !urgent }})
		defer turn.end()
		r := slowReader{strings.NewReader(strings.Repeat("x", 4*mib)), clock, takes}
		if _, err := io.CopyBuffer(turn.writer(struct{ io.Writer }{io.Discard}), NewNASCopyBudget(rate, clock).reader(t.Context(), turn.reader(r)), make([]byte, 32<<10)); err != nil {
			t.Fatal(err)
		}
		return clock.Now().Sub(time.Unix(0, 0)) - clock.rested, clock.rested
	}
	quick, rest := run(time.Millisecond, 0, false)
	if rest < quick*9/10 || rest > quick {
		t.Errorf("worked %v, rested %v", quick, rest)
	}
	slow, rest := run(10*time.Millisecond, 0, false)
	if slow < 9*quick || rest < slow*9/10 {
		t.Errorf("under load worked %v, rested %v", slow, rest)
	}
	// 1 MiB/s: 4 s in all, not 4 s plus a rest on top.
	if worked, rest := run(time.Millisecond, mib, false); worked+rest > 4100*time.Millisecond {
		t.Errorf("a configured rate was slowed again: %v", worked+rest)
	}
	if _, rest := run(time.Millisecond, 0, true); rest != 0 {
		t.Errorf("rested %v while uploads needed room", rest)
	}
}

// The queue process is killed once in the middle of a copy, then at arbitrary
// moments while it copies and unlinks. Every indexed file must still read back whole.
func TestKilledQueueLosesNoFile(t *testing.T) {
	const files, size = 12, 3 * mib
	if root := os.Getenv("MYCE_TEST_COPY_ROOT"); root != "" {
		index := &copyIndex{}
		for i := range files {
			index.store(refOf(killFile(i, size)))
		}
		s, err := OpenStore(filepath.Join(root, "hot"), 1)
		if err != nil {
			t.Fatal(err)
		}
		s.disk = func(string) (uint64, uint64, error) { return 50, 1000, nil }
		clock := &workClock{FakeClock: contract.NewFakeClock(time.Unix(0, 0))}
		c := s.WithColdTier(filepath.Join(root, "nas"), "", 1, index, clock, nil)
		c.disk = func(*os.Root) (uint64, uint64, error) { return 1 << 40, 1 << 41, nil }
		os.Stdout.WriteString("ready\n")
		c.Run(context.Background(), func() bool {
			if os.Getenv("MYCE_TEST_COPY_HOLD") == "" {
				return false
			}
			names, _ := filepath.Glob(filepath.Join(root, "nas", "blobs", "*", partialCopy+"*"))
			for _, name := range names {
				if info, err := os.Stat(name); err == nil && info.Size() > 0 {
					os.Stdout.WriteString("copying\n")
					select {} // until the kill
				}
			}
			return false
		})
		return
	}
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "nas"), 0o700); err != nil {
		t.Fatal(err)
	}
	s, err := OpenStore(filepath.Join(root, "hot"), 1)
	if err != nil {
		t.Fatal(err)
	}
	s.disk = roomy
	for i := range files {
		data := killFile(i, size)
		if err := s.Put(t.Context(), strings.NewReader(string(data)), refOf(data)); err != nil {
			t.Fatal(err)
		}
	}
	var partials, unlinked int
	for round := 0; round < 40 && unlinked < files || unlinked == 0 && round < 120; round++ { // a slow machine gets longer
		cmd := exec.Command(os.Args[0], "-test.run=^TestKilledQueueLosesNoFile$")
		cmd.Env = append(os.Environ(), "MYCE_TEST_COPY_ROOT="+root)
		said := "ready\n"
		if round == 0 {
			// A fast disk can outrun every random kill, so the first waits
			// for a half-written copy.
			cmd.Env = append(cmd.Env, "MYCE_TEST_COPY_HOLD=1")
			said += "copying\n"
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(out, make([]byte, len(said))); err != nil {
			t.Fatal(err)
		}
		if round > 0 {
			// Early kills land in the first copies, later ones among unlinks.
			time.Sleep(time.Duration(rand.IntN(20*(round+1))) * time.Millisecond)
		}
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		left, err := filepath.Glob(filepath.Join(root, "nas", "blobs", "*", partialCopy+"*"))
		if err != nil {
			t.Fatal(err)
		}
		partials += len(left)
		unlinked = 0
		for i := range files {
			data := killFile(i, size)
			ref := refOf(data)
			hot, err := os.ReadFile(blobPath(filepath.Join(root, "hot"), ref.SHA256))
			if errors.Is(err, fs.ErrNotExist) {
				unlinked++
				hot, err = os.ReadFile(blobPath(filepath.Join(root, "nas"), ref.SHA256))
			}
			if err != nil || !slices.Equal(hot, data) {
				t.Fatalf("round %d: file %d has no whole copy: %d bytes, %v", round, i, len(hot), err)
			}
		}
	}
	t.Logf("killed during a copy %d times, %d of %d local files unlinked", partials, unlinked, files)
	if partials == 0 || unlinked == 0 {
		t.Fatal("no kill landed during a copy, or none after an unlink")
	}
}

func killFile(i, size int) []byte { return []byte(strings.Repeat(strconv.Itoa(100+i), size/3)) }

// Health counts from records it took earlier, while copies are checked.
func TestCheckingACopyLeavesRecordsAlreadyReadAlone(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	ref := store(t, s, "contents")
	copyAll(t, c)
	c.copies.proven.drop(blobFile(ref))
	c.copies.change(ref.SHA256, func(f *fileCopies) { f.cold = &coldCopy{info: f.cold.info, ready: f.cold.ready} })
	before := c.copies.get(ref.SHA256)
	root, err := c.open()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := c.readBack(t.Context(), root, blobFile(ref), noPause, false); err != nil {
		t.Fatal(err)
	}
	if before.coldGood() || !c.copies.get(ref.SHA256).coldGood() {
		t.Fatal("the check changed a record read before it")
	}
}

// scanIndex calls scanned just after a scan read the rows.
type scanIndex struct {
	*copyIndex
	scanned func()
}

func (i scanIndex) OldestFiles() ([]contract.FileRef, error) {
	refs, err := i.copyIndex.OldestFiles()
	i.scanned()
	return refs, err
}

// A sweep removes files one by one and their rows together at its end. A
// queue that just started runs its first scan beside one.
func TestFirstScanBesideASweepForgetsWhatTheSweepRemoves(t *testing.T) {
	s, c, index, _ := secondCopies(t)
	before, during := store(t, s, "before"), store(t, s, "during")
	store(t, s, "kept")
	lost := store(t, s, "lost")
	copyAll(t, c)
	remove := func(ref contract.FileRef) {
		if err := s.Remove(t.Context(), ref); err != nil {
			t.Fatal(err)
		}
	}
	// A file that goes missing by itself must still count as lost.
	if err := errors.Join(s.removeStored(lost.SHA256), os.Remove(blobPath(c.path, lost.SHA256))); err != nil {
		t.Fatal(err)
	}
	clear(c.copies.files) // the queue restarts
	remove(before)
	c.index = scanIndex{index, func() { remove(during) }}
	if err := scanNow(t, c); err != nil {
		t.Fatal(err)
	}
	if n := counts(t, c); n.Files != 2 || n.NoCopy != 1 || n.OneCopy != 0 {
		t.Fatalf("want one kept file and one lost: %+v", n)
	}
}

func TestSlowScansLeaveTimeToCopy(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	scans := 0
	c.index = scanIndex{index, func() {
		clock.Advance(2 * scanEvery)
		if scans++; scans > 1 {
			t.Fatal("scanned again before copying anything")
		}
	}}
	store(t, s, "new")
	copyAll(t, c)
	if n := counts(t, c); n.Files != 1 || n.OneCopy != 0 {
		t.Fatalf("nothing was copied after a scan of two hours: %+v", n)
	}
}

func TestNewFilesDoNotHoldBackTheScan(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	copyAll(t, c)
	scans := 0
	c.index = scanIndex{index, func() { scans++ }}
	flush, more := c.flush, 3
	c.flush = func(root *os.Root, path string) error {
		if more > 0 { // another file lands while each is copied
			more--
			clock.Advance(scanEvery / 2)
			ref := store(t, s, fmt.Sprint("new ", more))
			index.coldInventory.live = append(index.coldInventory.live, ref)
		}
		return flush(root, path)
	}
	index.coldInventory.live = []contract.FileRef{store(t, s, "first")}
	copyAll(t, c)
	if n := counts(t, c); scans != 1 || n.Files != 4 || n.OneCopy != 0 {
		t.Fatalf("want one scan in an hour and a half of copying, and every file copied: %d scans, %+v", scans, n)
	}
}

// A machine that helps the queue out gives up what it may not keep, with room
// to spare, once the share has it.
func TestVisitingFilesLeaveOnceTheShareHasThem(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	may, mayNot := store(t, s, "may stay"), store(t, s, "someone's private work")
	index.coldInventory.live = []contract.FileRef{may, mayNot}
	c.Visited(func() (map[string]bool, error) { return map[string]bool{mayNot.SHA256: true}, nil })
	copyAll(t, c)
	assertHot(t, s, mayNot, true)
	clock.Advance(coldMinAge + time.Minute)
	copyAll(t, c)
	assertHot(t, s, mayNot, false)
	assertHot(t, s, may, true)
	readBlob(t, s, mayNot, "someone's private work")
}

func TestMakeRoomDuringLongCopy(t *testing.T) {
	for _, startShort := range []bool{false, true} {
		t.Run(fmt.Sprintf("startShort=%t", startShort), func(t *testing.T) {
			s, c, _, clock := secondCopies(t)
			s.disk = roomy
			old := store(t, s, "aged result")
			copyAll(t, c)
			clock.Advance(coldMinAge - time.Minute)
			large := store(t, s, strings.Repeat("x", 4*mib))
			if startShort {
				forceCold(s) // making room itself starts the transfer
			}
			c.disk = func(*os.Root) (uint64, uint64, error) {
				forceCold(s) // otherwise the shortage starts during the background copy
				return 1 << 40, 1 << 41, nil
			}
			// Each MiB takes just over a minute on the simulated slow share.
			start := clock.Now()
			c.budget = NewNASCopyBudget(mib/64, advancingCopyClock{clock})
			verify := c.verify
			c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, turn *turn) error {
				if ref == old {
					if elapsed := clock.Now().Sub(start); elapsed < time.Minute || elapsed > 2*time.Minute {
						t.Errorf("old result checked after %v, want the first minute boundary after aging", elapsed)
					}
				}
				return verify(root, path, ref, ctx, turn)
			}
			flush := c.flush
			c.flush = func(root *os.Root, path string) error {
				if path == blobFile(large).path() {
					assertHot(t, s, old, false)
				}
				return flush(root, path)
			}
			copyAll(t, c)
			assertHot(t, s, old, false)
			assertHot(t, s, large, true)
			readBlob(t, s, old, "aged result")
			if !c.copies.get(large.SHA256).coldGood() {
				t.Fatal("long copy did not finish")
			}
		})
	}
	t.Run("slow write followed by a pacing rest", func(t *testing.T) {
		s, c, _, clock := secondCopies(t)
		s.disk = roomy
		old := store(t, s, "aged result")
		copyAll(t, c)
		clock.Advance(coldMinAge)
		root, err := c.openShare()
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()

		start := clock.Now()
		ctx := t.Context()
		copyTurn := newTurn(ctx, advancingCopyClock{clock}, nil, c.background(ctx, root, noPause, always))
		defer copyTurn.end()
		const slowWrite = 75 * time.Second
		copyTurn.work(func() {
			clock.Advance(slowWrite)
			forceCold(s)
		})
		verify := c.verify
		c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
			if ref == old && clock.Now().Sub(start) != slowWrite {
				t.Errorf("reclamation waited for the copy's rest: %v", clock.Now().Sub(start))
			}
			return verify(root, path, ref, ctx, step)
		}
		if err := copyTurn.rest(); err != nil {
			t.Fatal(err)
		}
		assertHot(t, s, old, false)
		readBlob(t, s, old, "aged result")
	})
	t.Run("slow and busy candidates", func(t *testing.T) {
		s, c, _, clock := secondCopies(t)
		s.disk = roomy
		busy := store(t, s, "in use")
		slow := store(t, s, strings.Repeat("s", 1024))
		small := store(t, s, "x")
		copyAll(t, c)
		clock.Advance(coldMinAge - time.Minute)
		large := store(t, s, strings.Repeat("x", 4*mib))
		c.mutations.Store(busy.SHA256, struct{}{})
		c.budget = NewNASCopyBudget(mib/64, advancingCopyClock{clock})
		c.disk = func(*os.Root) (uint64, uint64, error) {
			forceCold(s)
			return roomy("")
		}
		const cost = 2 * time.Minute
		var finished time.Time
		verify := c.verify
		c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, turn *turn) error {
			if _, done := c.copies.cold(large.SHA256); !done {
				switch ref {
				case busy:
					t.Error("read a visibly busy copy")
				case slow:
					assertHot(t, s, small, true)
					clock.Advance(cost)
					finished = clock.Now()
					// Became busy during read-back. The final check must still win.
					c.mutations.Store(slow.SHA256, struct{}{})
				case small:
					if finished.IsZero() || clock.Now().Sub(finished) < time.Minute {
						t.Fatal("copy did not get its next minute after the slow read")
					}
				}
			}
			return verify(root, path, ref, ctx, turn)
		}
		copyAll(t, c)
		assertHot(t, s, busy, true)
		assertHot(t, s, slow, true)
		assertHot(t, s, small, false)
	})
	t.Run("share time and resume uploads immediately", func(t *testing.T) {
		s, c, _, clock := secondCopies(t)
		s.disk = roomy
		old := store(t, s, strings.Repeat("o", 1024))
		var last contract.FileRef
		for i := range 30 {
			last = store(t, s, fmt.Sprint(i))
		}
		copyAll(t, c)
		clock.Advance(coldMinAge - time.Minute)
		large := store(t, s, strings.Repeat("x", 4*mib))
		c.budget = NewNASCopyBudget(mib/64, advancingCopyClock{clock})
		c.disk = func(*os.Root) (uint64, uint64, error) {
			forceCold(s)
			return roomy("")
		}
		start := clock.Now()
		reads := 0
		verify := c.verify
		c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, turn *turn) error {
			if _, done := c.copies.cold(large.SHA256); !done {
				if (reads == 0) != (ref == old) {
					t.Fatal("the oldest file should be verified first and only once")
				}
				reads++
				if ref == old {
					clock.Advance(65 * time.Second)
				} else {
					clock.Advance(13 * time.Second)
				}
			}
			return verify(root, path, ref, ctx, turn)
		}
		flush := c.flush
		c.flush = func(root *os.Root, path string) error {
			if path == blobFile(large).path() {
				// Four 64s turns buy one 65s read, then five 13s reads per turn.
				if elapsed := clock.Now().Sub(start); reads != 16 || elapsed < 512*time.Second || elapsed > 520*time.Second {
					t.Fatalf("copy took %v with %d reads", elapsed, reads)
				}
				assertHot(t, s, old, false)
				assertHot(t, s, last, true)
				s.need.Store(1024) // upload waiting just as the transfer finishes
			}
			return flush(root, path)
		}
		copyAll(t, c)
		assertHot(t, s, last, false)
	})
	replacement := func(t *testing.T, repeat bool) {
		s, c, _, clock := secondCopies(t)
		s.disk = roomy
		old := store(t, s, "good")
		copyAll(t, c)
		clock.Advance(coldMinAge - time.Minute)
		large := store(t, s, strings.Repeat("x", 2*mib))
		c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
		c.budget = NewNASCopyBudget(mib/64, advancingCopyClock{clock})
		forceCold(s)
		replacements := 0
		verify := c.verify
		c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, turn *turn) error {
			err := verify(root, path, ref, ctx, turn)
			if ref == old && (repeat || replacements == 0) {
				replacements++
				if replacements > 2 {
					t.Fatal("kept retrying a changing file before the next scan")
				}
				writeFile(t, filepath.Join(c.path, "replacement"), []byte("bad!"))
				if err := root.Rename("replacement", path); err != nil {
					t.Fatal(err)
				}
				s.disk = roomy // no later shortage to rediscover the damage
			}
			return err
		}
		flush := c.flush
		c.flush = func(root *os.Root, path string) error {
			if path == blobFile(large).path() && c.copies.get(old.SHA256).coldGood() {
				t.Fatal("the replaced copy still counts")
			}
			return flush(root, path)
		}
		copyAll(t, c)
		assertHot(t, s, old, true)
		if repeat {
			clock.Advance(time.Minute)
			copyAll(t, c)
			if replacements != 2 || c.copies.get(old.SHA256).coldGood() {
				t.Fatalf("got %d replacements, want two before the next scan and no proof", replacements)
			}
			repeat = false
			clock.Advance(scanEvery)
			copyAll(t, c)
		}
		if got, err := os.ReadFile(blobPath(c.path, old.SHA256)); replacements == 0 || err != nil || string(got) != "good" || !c.copies.get(old.SHA256).coldGood() {
			t.Fatalf("replacement not repaired: %q %v", got, err)
		}
	}
	t.Run("replacement during read-back", func(t *testing.T) { replacement(t, false) })
	t.Run("replacement on every read-back", func(t *testing.T) { replacement(t, true) })
}

func TestMakeRoomDuringReadBackRest(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.disk = roomy
	c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
	old := store(t, s, "aged result")
	checking := store(t, s, strings.Repeat("x", 2*mib))
	copyAll(t, c)
	clock.Advance(coldMinAge)
	c.clock = advancingCopyClock{clock}
	root, err := c.openShare()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	start := clock.Now()
	const slowRead = 75 * time.Second
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
		if ref == checking && step != nil {
			step.work(func() {
				clock.Advance(slowRead)
				forceCold(s)
			})
		}
		if ref == old && clock.Now().Sub(start) != slowRead {
			t.Errorf("room check waited until %v, want %v", clock.Now().Sub(start), slowRead)
		}
		return verify(root, path, ref, ctx, step)
	}
	if err := c.readBack(t.Context(), root, blobFile(checking), noPause, false); err != nil {
		t.Fatal(err)
	}
	assertHot(t, s, old, false)
	readBlob(t, s, old, "aged result")
}

func TestLongDemotionLetsNewCheckpointReplicate(t *testing.T) {
	for _, large := range []bool{true, false} {
		t.Run(fmt.Sprintf("one_large_file=%t", large), func(t *testing.T) {
			checkLongDemotion(t, large)
		})
	}
}

func TestTimedDemotionUnderPressureFinishesOldestRead(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.disk = roomy
	c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
	old := store(t, s, strings.Repeat("x", 2*mib))
	larger := store(t, s, strings.Repeat("y", 3*mib))
	copyAll(t, c)
	clock.Advance(coldMinAge)
	c.clock = advancingCopyClock{clock}
	s.disk = func(string) (uint64, uint64, error) { return 99e9, 1800e9, nil }
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
		if ref != old || step != nil {
			t.Fatalf("timed pressure should finish the oldest read without comfort pacing: %v", ref)
		}
		clock.Advance(75 * time.Second)
		return verify(root, path, ref, ctx, step)
	}
	n, _, err := c.demote(t.Context(), noPause, clock.Now().Add(time.Minute), false)
	if n != 1 || err != nil {
		t.Fatalf("demotion after copy deadline = %d, %v", n, err)
	}
	assertHot(t, s, old, false)
	assertHot(t, s, larger, true)
}

func checkLongDemotion(t *testing.T, large bool) {
	s, c, index, clock := secondCopies(t)
	s.disk = roomy
	c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
	size := 10
	if large {
		size = 2 * mib
	}
	old := store(t, s, strings.Repeat("x", size))
	var next contract.FileRef
	if !large {
		next = store(t, s, "next")
		store(t, s, "last")
	}
	copyAll(t, c)
	clock.Advance(coldMinAge)
	c.clock = advancingCopyClock{clock}
	comfortDisk := func(string) (uint64, uint64, error) { return 200e9, 1800e9, nil }
	s.disk = comfortDisk

	var save contract.FileRef
	copiedBetweenReads := false
	flush := c.flush
	c.flush = func(root *os.Root, path string) error {
		if save.SHA256 != "" && path == blobFile(save).path() {
			assertHot(t, s, old, false)
			if !large {
				assertHot(t, s, next, true)
			}
			copiedBetweenReads = true
		}
		return flush(root, path)
	}
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
		if ref == old {
			step.work(func() {
				s.disk = roomy
				store(t, s, "new ordinary result")
				save = store(t, s, "new live checkpoint")
				index.live = []contract.FileRef{save}
				s.disk = comfortDisk
				clock.Advance(75 * time.Second)
			})
		}
		return verify(root, path, ref, ctx, step)
	}
	copyAll(t, c)
	if !copiedBetweenReads || !c.copies.get(save.SHA256).coldGood() {
		t.Fatal("long demotion held up copying the new checkpoint")
	}
	assertHot(t, s, old, false)
}

func TestComfortDemotionLeavesNASPreparationToReplication(t *testing.T) {
	s, c, index, _ := secondCopies(t)
	s.disk = func(string) (uint64, uint64, error) { return 200e9, 1800e9, nil }
	c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
	old := store(t, s, strings.Repeat("x", 2*mib))
	runCold(t, c, 0)
	if c.copies.get(old.SHA256).cold != nil {
		t.Fatal("comfort cleanup started a transfer for a file with no NAS copy")
	}
	save := store(t, s, "new live checkpoint")
	index.live = []contract.FileRef{save}
	flush := c.flush
	c.flush = func(root *os.Root, path string) error {
		if path == blobFile(old).path() && !c.copies.get(save.SHA256).coldGood() {
			t.Fatal("old copy blocked fresh checkpoint replication")
		}
		return flush(root, path)
	}
	copyAll(t, c)
	assertHot(t, s, old, true)
}

func TestComfortCopyMakesRoomForRefusedUpload(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	s.disk = roomy
	c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
	old := store(t, s, "old duplicate")
	large := store(t, s, strings.Repeat("x", 2*mib))
	copyAll(t, c)
	clock.Advance(coldMinAge)
	c.clock = advancingCopyClock{clock}
	const free = 200e9
	s.disk = func(string) (uint64, uint64, error) {
		if _, err := os.Stat(s.blobPath(old.SHA256)); missing(err) {
			return free + uint64(old.SizeBytes), 1800e9, nil
		}
		return free, 1800e9, nil
	}
	var save contract.FileRef
	c.disk = func(*os.Root) (uint64, uint64, error) {
		var refusal *contract.APIError
		if err := s.admitRequest(free-s.floor+1, "upload"); !errors.As(err, &refusal) ||
			refusal.Code != contract.CodeFileStoreCapacity || s.Demand() == 0 {
			t.Fatalf("could not create upload pressure: %v", err)
		}
		return roomy("")
	}
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
		if ref == large && save.SHA256 == "" {
			step.work(func() {
				save = store(t, s, strings.Repeat("s", 2*mib))
				index.live = []contract.FileRef{save}
				clock.Advance(75 * time.Second)
			})
			c.budget = NewNASCopyBudget(mib/64, advancingCopyClock{clock})
		}
		return verify(root, path, ref, ctx, step)
	}
	sawSave := false
	flush := c.flush
	c.flush = func(root *os.Root, path string) error {
		if save.SHA256 != "" && path == blobFile(save).path() {
			assertHot(t, s, old, false)
			assertHot(t, s, large, false)
			sawSave = true
		}
		return flush(root, path)
	}
	copyAll(t, c)
	if !sawSave {
		t.Fatal("comfort verification did not start checkpoint replication")
	}
}

func TestComfortYieldsToNASRetryAndScan(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	s.disk = roomy
	c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
	first := store(t, s, strings.Repeat("x", 2*mib))
	next := store(t, s, "second duplicate")
	copyAll(t, c)
	clock.Advance(coldMinAge)
	c.copies.nextScan = clock.Now().Add(30 * time.Second)
	scanDue := c.copies.nextScan
	s.disk = func(string) (uint64, uint64, error) { return 200e9, 1800e9, nil }
	save := store(t, s, "new live checkpoint")
	index.live = []contract.FileRef{save}
	c.disk = func(*os.Root) (uint64, uint64, error) { return 0, 1800e9, nil }
	verify := c.verify
	sawNext := false
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
		switch ref {
		case first:
			if c.copies.floor == nil || c.copies.get(save.SHA256).coldGood() {
				t.Fatal("first replication attempt did not hit the NAS floor")
			}
			c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
			clock.Advance(75 * time.Second)
		case next:
			if !c.copies.nextScan.After(scanDue) || !c.copies.get(save.SHA256).coldGood() {
				t.Fatal("routine cleanup started another read before the scan and checkpoint retry")
			}
			sawNext = true
		}
		return verify(root, path, ref, ctx, step)
	}
	copyAll(t, c)
	if !sawNext {
		t.Fatal("comfort cleanup did not resume after the retry and scan")
	}
}

func TestRoutineDemotionYieldsToProductionButPressureContinues(t *testing.T) {
	s, c, index, clock := secondCopies(t)
	s.disk = roomy
	c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
	large := store(t, s, strings.Repeat("x", 4*mib))
	small := store(t, s, "second checked duplicate")
	copyAll(t, c)
	clock.Advance(coldMinAge)
	c.clock = advancingCopyClock{clock}
	verify := c.verify
	var interrupted bool
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
		if step == nil || ref != large || index.production {
			t.Fatal("expected the largest routine read to start before production")
		}
		between := step.between
		step.between = func() error {
			index.production = true
			return between()
		}
		err := verify(root, path, ref, ctx, step)
		interrupted = errors.Is(err, errColdPaused)
		return err
	}
	runCold(t, c, 0)
	if !interrupted {
		t.Fatal("routine read did not yield when production began")
	}
	assertHot(t, s, large, true)
	assertHot(t, s, small, true)
	runCold(t, c, 0) // guard stays on while production is active

	// Real disk pressure needs only the oldest file. The next routine
	// candidate must wait until the production attempt ends.
	s.disk = func(string) (uint64, uint64, error) {
		if _, err := os.Stat(s.blobPath(large.SHA256)); missing(err) {
			return 900, 1000, nil
		}
		return 50, 1000, nil
	}
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
		if !index.production || step != nil {
			t.Fatal("expected pressure cleanup during production")
		}
		return verify(root, path, ref, ctx, step)
	}
	runCold(t, c, 1)
	assertHot(t, s, large, false)
	assertHot(t, s, small, true)

	index.production = false
	c.verify = verify
	runCold(t, c, 1)
	assertHot(t, s, small, false)
}

func TestPressureInterruptsComfortRead(t *testing.T) {
	for _, largeOldest := range []bool{false, true} {
		t.Run(fmt.Sprintf("active_blob_is_oldest=%t", largeOldest), func(t *testing.T) {
			s, c, _, clock := secondCopies(t)
			s.disk = roomy
			c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
			var large, small contract.FileRef
			if largeOldest {
				large = store(t, s, strings.Repeat("x", 2*mib))
				small = store(t, s, "small duplicate")
			} else {
				small = store(t, s, "small duplicate")
				large = store(t, s, strings.Repeat("x", 2*mib))
			}
			old := small
			if largeOldest {
				old = large
			}
			copyAll(t, c)
			clock.Advance(coldMinAge)
			c.clock = advancingCopyClock{clock}
			const free = 200e9
			s.disk = func(string) (uint64, uint64, error) {
				if _, err := os.Stat(s.blobPath(old.SHA256)); missing(err) {
					return free + uint64(old.SizeBytes), 1800e9, nil
				}
				return free, 1800e9, nil
			}
			verify := c.verify
			var readingComfort, interrupted, readForPressure bool
			c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
				if readingComfort {
					t.Fatal("pressure entered while the routine file was open for verification")
				}
				if step == nil {
					if !interrupted || ref != old {
						t.Fatalf("pressure read %v before the routine read stopped", ref)
					}
					readForPressure = true
					return verify(root, path, ref, ctx, step)
				}
				if ref != large {
					t.Fatalf("routine cleanup did not start with the largest file: %v", ref)
				}
				readingComfort = true
				defer func() { readingComfort = false }()
				var refusal *contract.APIError
				if err := s.admitRequest(free-s.floor+1, "upload"); !errors.As(err, &refusal) ||
					refusal.Code != contract.CodeFileStoreCapacity {
					t.Fatalf("could not create upload pressure: %v", err)
				}
				err := verify(root, path, ref, ctx, step)
				interrupted = errors.Is(err, errColdPressure)
				return err
			}
			root, err := c.openShare()
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			if _, err := c.makeRoom(t.Context(), root, noPause, time.Time{}, true); err != nil {
				t.Fatal(err)
			}
			if !readForPressure {
				t.Fatal("pressure did not take over before returning")
			}
			assertHot(t, s, small, largeOldest)
			assertHot(t, s, large, !largeOldest)
		})
	}
}
