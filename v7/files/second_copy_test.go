package files

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// copyIndex is an inventory that follows the store, with live checkpoints
// and removals still owed.
type copyIndex struct {
	coldInventory
	live []contract.FileRef
	owed map[string]bool
}

func (i *copyIndex) LiveCheckpoints() ([]contract.FileRef, error) { return i.live, nil }
func (i *copyIndex) ReclaimPending(sha string) (bool, error)      { return i.owed[sha], nil }

func secondCopies(t *testing.T) (*Store, *ColdTier, *copyIndex, *contract.FakeClock) {
	t.Helper()
	s, c, _, clock := coldFixture(t)
	index := &copyIndex{owed: map[string]bool{}}
	c.index = index
	s.stored = func(ref contract.FileRef) error {
		if _, ok, _ := index.IndexedFile(ref.SHA256); !ok {
			index.coldInventory = append(index.coldInventory, ref)
		}
		return nil
	}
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
	}
}

func counts(t *testing.T, c *ColdTier) contract.FileCopyCounts {
	t.Helper()
	h := c.Health()
	if h.Counts == nil {
		t.Fatalf("no counts in %+v", h)
	}
	return *h.Counts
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

func TestUnreadableLocalFileDoesNotStopTheBacklog(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	bad, good := store(t, s, "rots on disk"), store(t, s, "still fine")
	writeFile(t, s.blobPath(bad.SHA256), []byte("ROTS on disk"))
	copyAll(t, c)
	if n := counts(t, c); n.Unreadable != 1 || n.OneCopy != 1 {
		t.Fatalf("health hid the damaged file: %+v", n)
	}
	if _, err := os.Stat(blobPath(c.path, good.SHA256)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(blobPath(c.path, bad.SHA256)); !missing(err) {
		t.Fatalf("damaged bytes reached the share: %v", err)
	}
}

func TestDetachedShareNeverUnlinksLocalFiles(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	ref := store(t, s, "must stay local")
	copyAll(t, c)
	forceCold(s)
	clock.Advance(coldMinAge)
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context) error {
		if err := verify(root, path, ref, ctx); err != nil {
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
	s, c, index, _ := secondCopies(t)
	kept := refOf([]byte("stored after the backup"))
	writeFile(t, blobPath(c.path, kept.SHA256), []byte("stored after the backup"))
	writeFile(t, s.gonePath(kept.SHA256), nil) // it had expired once before
	owed := refOf([]byte("expired, removal owed"))
	writeFile(t, blobPath(c.path, owed.SHA256), []byte("expired, removal owed"))
	index.owed[owed.SHA256] = true
	damaged := refOf([]byte("whole"))
	writeFile(t, blobPath(c.path, damaged.SHA256), []byte("hole"))
	copyAll(t, c)
	readBlob(t, s, kept, "stored after the backup")
	if len(index.coldInventory) != 1 || index.coldInventory[0] != kept {
		t.Fatalf("indexed %+v, want only %+v", index.coldInventory, kept)
	}
	if _, err := os.Stat(blobPath(c.path, owed.SHA256)); err != nil {
		t.Fatalf("adoption touched a file whose removal is owed: %v", err)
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
	if err := c.scan(t.Context(), noPause); err != nil {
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
		turn := newTurn(t.Context(), clock, src, func() bool { return !urgent })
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

// The queue process is killed at arbitrary moments while it copies and
// unlinks. Every indexed file must still read back whole.
func TestKilledQueueLosesNoFile(t *testing.T) {
	const files, size = 12, 3 * mib
	if root := os.Getenv("MYCE_TEST_COPY_ROOT"); root != "" {
		index := &copyIndex{}
		for i := range files {
			index.coldInventory = append(index.coldInventory, refOf(killFile(i, size)))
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
		c.Run(context.Background(), noPause)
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
	for round := 0; round < 40 && unlinked < files; round++ {
		cmd := exec.Command(os.Args[0], "-test.run=^TestKilledQueueLosesNoFile$")
		cmd.Env = append(os.Environ(), "MYCE_TEST_COPY_ROOT="+root)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(out, make([]byte, len("ready\n"))); err != nil {
			t.Fatal(err)
		}
		// Early kills land in the first copies, later ones among unlinks.
		time.Sleep(time.Duration(rand.IntN(20*(round+1))) * time.Millisecond)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if _, err := os.Stat(filepath.Join(root, "nas", "tmp", "cold-tier.partial")); err == nil {
			partials++
		}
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
