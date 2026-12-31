package files

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type coldInventory struct {
	mu         sync.Mutex
	refs       []contract.FileRef
	live       []contract.FileRef
	seen       map[string]time.Time
	production bool
}

func (i *coldInventory) store(ref contract.FileRef) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if !slices.ContainsFunc(i.refs, func(r contract.FileRef) bool { return r.SHA256 == ref.SHA256 }) {
		i.refs = append(i.refs, ref)
	}
	return nil
}

func (i *coldInventory) IndexedFile(sha string) (contract.FileRef, bool, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, ref := range i.refs {
		if ref.SHA256 == sha {
			return ref, true, nil
		}
	}
	return contract.FileRef{}, false, nil
}

func (i *coldInventory) OldestFiles() ([]contract.FileRef, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	return slices.Clone(i.refs), nil
}

func (i *coldInventory) FileLastUse(sha string) (time.Time, bool, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	found := slices.ContainsFunc(i.refs, func(ref contract.FileRef) bool { return ref.SHA256 == sha })
	return i.seen[sha], found, nil
}

func (i *coldInventory) FileIdle(sha string, before time.Time) (bool, error) {
	seen, found, err := i.FileLastUse(sha)
	return found && !seen.After(before) && !i.HeldFiles()[sha], err
}

func (i *coldInventory) LiveCheckpoints() ([]contract.FileRef, error) { return i.live, nil }

func (i *coldInventory) HeldFiles() map[string]bool {
	held := make(map[string]bool, len(i.live))
	for _, ref := range i.live {
		held[ref.SHA256] = true
	}
	return held
}

func (i *coldInventory) StoreProductionActive() bool { return i.production }

func coldFixture(t testing.TB) (*Store, *ColdTier, *coldInventory, *contract.FakeClock) {
	t.Helper()
	clock := contract.NewFakeClock(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC))
	index := &coldInventory{seen: map[string]time.Time{}}
	s, err := OpenStore(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	s.disk = func(string) (uint64, uint64, error) { return 9000, 10000, nil }
	c := s.WithColdTier(t.TempDir(), "", 100, index, clock, nil)
	c.disk = func(*os.Root) (uint64, uint64, error) { return 9000, 10000, nil }
	return s, c, index, clock
}

func putHot(t testing.TB, s *Store, index *coldInventory, data string) contract.FileRef {
	t.Helper()
	ref := refOf([]byte(data))
	if err := s.Put(t.Context(), strings.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	index.store(ref)
	return ref
}

func assertHot(t *testing.T, s *Store, ref contract.FileRef, want bool) {
	t.Helper()
	if ok, err := s.presentLocal(ref.SHA256, ref.SizeBytes); ok != want || err != nil {
		t.Fatalf("hot presence = %v, %v; want %v", ok, err, want)
	}
}

func readBlob(t *testing.T, s *Store, ref contract.FileRef, want string) {
	t.Helper()
	r, err := s.Open(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got, err := io.ReadAll(r); string(got) != want || err != nil {
		t.Fatalf("read = %q, %v; want %q", got, err, want)
	}
}

func noPause() bool { return false }

func forceCold(s *Store) {
	s.disk = func(string) (uint64, uint64, error) { return 50, 1000, nil }
}

func runCold(t *testing.T, c *ColdTier, want int) {
	t.Helper()
	n, _, err := c.demote(t.Context(), noPause, time.Time{}, true)
	if n != want || err != nil {
		t.Fatalf("demoted %d, %v; want %d", n, err, want)
	}
}

func TestColdTierFailedFlushKeepsLocalCopy(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	ref := putHot(t, s, index, "local original")
	forceCold(s)
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	flushed := false
	c.flush = func(*os.Root, string) error {
		flushed = true
		return errors.New("share refused the flush")
	}
	runCold(t, c, 0)
	if !flushed {
		t.Fatal("demotion did not try to flush the share copy")
	}
	assertHot(t, s, ref, true)
}

func TestColdTierRestartAtEveryDemotionStep(t *testing.T) {
	for _, step := range []string{"partial write", "final name", "aged", "flushed", "verified", "unlinked"} {
		t.Run(step, func(t *testing.T) {
			s, c, index, clock := coldFixture(t)
			const contents = "accepted immutable bytes"
			ref := putHot(t, s, index, contents)
			forceCold(s)
			switch step {
			case "partial write":
				writeFile(t, filepath.Join(filepath.Dir(blobPath(c.path, ref.SHA256)), partialCopy+".former"), []byte("incomplete"))
			default:
				runCold(t, c, 0)
				if step != "final name" {
					clock.Advance(coldMinAge)
				}
			}
			switch step {
			case "flushed", "verified":
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				verify := c.verify
				c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
					if step == "verified" {
						if err := verify(root, path, ref, ctx, t); err != nil {
							return err
						}
					}
					cancel()
					return nil
				}
				n, _, err := c.demote(ctx, noPause, time.Time{}, true)
				if n != 0 || !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled demotion = %d, %v", n, err)
				}
			case "unlinked":
				runCold(t, c, 1)
			}

			// Reopen both the hot store and tier, losing all in-memory
			// bookkeeping. The index and bytes are the durable state.
			restarted, err := OpenStore(s.root, s.floor)
			if err != nil {
				t.Fatal(err)
			}
			next := restarted.WithColdTier(c.path, "", c.floor, index, clock, nil)
			next.disk = c.disk
			forceCold(restarted)
			readBlob(t, restarted, ref, contents)
			if step == "unlinked" {
				assertHot(t, restarted, ref, false)
				return
			}
			runCold(t, next, 0)
			clock.Advance(coldMinAge - time.Second)
			runCold(t, next, 0)
			assertHot(t, restarted, ref, true)
			clock.Advance(time.Second)
			runCold(t, next, 1)
			assertHot(t, restarted, ref, false)
			readBlob(t, restarted, ref, contents)
		})
	}
}

func TestColdTierLocalReaderCanOutliveDemotion(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	const contents = "open before, read after"
	ref := putHot(t, s, index, contents)
	disk := s.disk
	forceCold(s)
	runCold(t, c, 0)
	s.disk = disk
	clock.Advance(coldMinAge)

	entered, release := make(chan struct{}), make(chan struct{})
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
		close(entered)
		<-release
		return verify(root, path, ref, ctx, t)
	}
	finished := make(chan error, 1)
	go func() {
		_, _, err := c.demote(t.Context(), noPause, time.Time{}, true)
		finished <- err
	}()
	<-entered
	f, err := s.Open(t.Context(), ref)
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	assertHot(t, s, ref, false)
	if got, err := io.ReadAll(f); string(got) != contents || err != nil {
		t.Fatalf("opened local descriptor read %q, %v", got, err)
	}
	readBlob(t, s, ref, contents)
}

func TestColdTierReuseAcrossRoutineUnlink(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	const contents = "same bytes reused as local cleanup finishes"
	ref := putHot(t, s, index, contents)
	if _, err := c.pass(t.Context(), noPause); err != nil {
		t.Fatal(err)
	}
	clock.Advance(coldMinAge)
	// HEAD already opened the local descriptor. Its reuse confirmation
	// needs another lookup after routine cleanup removes the local name.
	OnReused(func(ctx context.Context, ref contract.FileRef) (bool, error) {
		runCold(t, c, 1)
		return s.Stat(ctx, ref)
	})(s)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodHead, blobsPath+ref.SHA256, nil))
	if w.Code != http.StatusOK || w.Header().Get("ETag") != `"`+ref.SHA256+`"` {
		t.Fatalf("reuse across local unlink: %d %v", w.Code, w.Header())
	}
	assertHot(t, s, ref, false)
	readBlob(t, s, ref, contents)
}

func TestColdTierUnavailableAndReadOnly(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	ref := putHot(t, s, index, "hot")
	cold := refOf([]byte("already in cold storage"))
	index.store(cold)
	writeFile(t, blobPath(c.path, cold.SHA256), []byte("already in cold storage"))
	forceCold(s)
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	c.flush = func(*os.Root, string) error { return fs.ErrPermission }
	runCold(t, c, 0)
	if _, counted := c.copies.cold(ref.SHA256); counted {
		t.Fatal("a copy the share would not flush was counted")
	}
	readBlob(t, s, cold, "already in cold storage")
	assertHot(t, s, ref, true)

	var access atomic.Int64
	c.open = func() (*os.Root, error) {
		access.Add(1)
		return nil, fs.ErrNotExist
	}
	if n, _, err := c.demote(t.Context(), noPause, time.Time{}, true); n != 0 || err == nil {
		t.Fatalf("offline demoted %d, %v", n, err)
	}
	count := access.Load()
	readBlob(t, s, ref, "hot")
	if access.Load() != count {
		t.Fatal("opening a hot blob consulted the share")
	}
	handler := s.Handler()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodHead, blobsPath+strings.Repeat("a", 64), nil))
	if w.Code != http.StatusNotFound || access.Load() != count {
		t.Fatalf("unknown digest during outage: status=%d NAS accesses=%d", w.Code, access.Load()-count)
	}
	if _, err := s.Open(t.Context(), cold); err == nil {
		t.Fatal("cold-only read accepted during outage")
	}
}

// cutRead can return bytes and a NAS error from the same read.
type cutRead struct {
	data string
	end  int64
	err  error
}

func (r cutRead) ReadAt(p []byte, offset int64) (int, error) {
	if offset >= r.end {
		return 0, r.err
	}
	n := copy(p, r.data[offset:r.end])
	if n < len(p) {
		return n, r.err
	}
	return n, nil
}

func TestColdTierMountErrorsRetryAfterOpenAndMidRead(t *testing.T) {
	for _, fault := range []error{syscall.EIO, syscall.EHOSTDOWN, syscall.ETIMEDOUT, syscall.ENOTCONN, syscall.ESTALE, syscall.EAGAIN} {
		t.Run(fault.Error(), func(t *testing.T) {
			t.Parallel()
			s, c, index, clock := coldFixture(t)
			c.disk = func(*os.Root) (uint64, uint64, error) { return 9 * gib, 10 * gib, nil }
			s.disk = func(string) (uint64, uint64, error) { return 9 * gib, 10 * gib, nil }
			data := make([]byte, 1<<20)
			rand.NewChaCha8([32]byte{1}).Read(data)
			contents := string(data)
			ref := putHot(t, s, index, contents)
			if _, err := c.pass(t.Context(), noPause); err != nil {
				t.Fatal(err)
			}
			clock.Advance(coldMinAge)
			runCold(t, c, 1)
			assertHot(t, s, ref, false)
			route := blobsPath + ref.SHA256
			var opens, opensFailed atomic.Int32
			var resumed atomic.Bool
			open := c.open
			c.open = func() (*os.Root, error) {
				if opensFailed.Load() > 0 {
					opensFailed.Add(-1)
					return nil, &os.PathError{Op: "open", Path: "share", Err: fault}
				}
				return open()
			}
			opensFailed.Store(2)
			if present, err := s.Stat(t.Context(), ref); present || !isFileStoreUnavailable(err) {
				t.Fatalf("cold stat: present=%v, err=%v", present, err)
			}
			handler := s.Handler()
			reply := httptest.NewRecorder()
			handler.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, route, nil))
			if reply.Code != http.StatusServiceUnavailable || !strings.Contains(reply.Body.String(), contract.CodeFileStoreUnavailable) {
				t.Fatalf("cold GET: %d %s", reply.Code, reply.Body)
			}

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Path == route && opens.Add(1) == 1 {
					// Use the same encoder and range handling as a real cold GET.
					blob := io.NewSectionReader(cutRead{contents, ref.SizeBytes / 2, fault}, 0, ref.SizeBytes)
					opensFailed.Store(2)
					serveFile(w, r, blob, ref.SizeBytes, &s.index.served)
					return
				}
				if r.Header.Get("Range") != "" {
					resumed.Store(true)
				}
				handler.ServeHTTP(w, r)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			var waits int
			ctx = WithFileStoreWait(ctx, func() { waits++ })
			path := filepath.Join(t.TempDir(), "result")
			if err := NewTransfer(server.URL, "", server.Client()).Get(ctx, ref, path); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(path)
			if err != nil || string(got) != contents || waits != 2 || opens.Load() != 4 || !resumed.Load() {
				t.Fatalf("recovery got %d bytes, err=%v, outage waits=%d, GETs=%d, resumed=%v", len(got), err, waits, opens.Load(), resumed.Load())
			}
		})
	}
}

func isFileStoreUnavailable(err error) bool {
	var api *contract.APIError
	return errors.As(err, &api) && api.Status == http.StatusServiceUnavailable && api.Code == contract.CodeFileStoreUnavailable
}

func TestColdTierRequiresNewAgeAfterNASLosesCopy(t *testing.T) {
	for _, loses := range []bool{true, false} {
		name := "same-sized corruption"
		if loses {
			name = "lost unsynced name"
		}
		t.Run(name, func(t *testing.T) {
			s, c, index, clock := coldFixture(t)
			ref := putHot(t, s, index, "good")
			forceCold(s)
			runCold(t, c, 0)
			path := blobPath(c.path, ref.SHA256)
			if loses {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			} else {
				original := c.copies.files[ref.SHA256].cold.info
				writeFile(t, path, []byte("evil"))
				if err := os.Chtimes(path, original.ModTime(), original.ModTime()); err != nil {
					t.Fatal(err)
				}
				if after, err := os.Stat(path); err != nil || !sameCopy(original, after) {
					t.Fatalf("corruption changed the metadata checked before demotion: %v", err)
				}
			}
			clock.Advance(coldMinAge)
			runCold(t, c, 0)
			assertHot(t, s, ref, true)
			clock.Advance(coldMinAge)
			runCold(t, c, 1)
			readBlob(t, s, ref, "good")
		})
	}
}

func TestColdTierFollowsIndexAgeAndBothVolumeFloors(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	old := putHot(t, s, index, "oldest")
	newer := putHot(t, s, index, "newer")
	coldPath := func(ref contract.FileRef) string { return blobPath(c.path, ref.SHA256) }
	runCold(t, c, 0)
	if _, err := os.Stat(coldPath(old)); !missing(err) {
		t.Fatalf("copied without pressure: %v", err)
	}
	s.disk = func(string) (uint64, uint64, error) {
		if _, err := os.Stat(s.blobPath(old.SHA256)); missing(err) {
			return cleanLine(1000), 1000, nil
		}
		return cleanLine(1000) - 1, 1000, nil
	}
	goodDisk := c.disk
	c.disk = func(*os.Root) (uint64, uint64, error) { return 100, 1000, nil }
	runCold(t, c, 0)
	if _, err := os.Stat(coldPath(old)); !missing(err) {
		t.Fatalf("copied below the cold floor: %v", err)
	}
	c.disk = goodDisk
	runCold(t, c, 0)
	if _, err := os.Stat(coldPath(old)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(coldPath(newer)); !missing(err) {
		t.Fatalf("also copied a newer blob: %v", err)
	}
	open := c.open
	c.open = func() (*os.Root, error) {
		t.Fatal("reopened cold storage while enough bytes were aging")
		return nil, nil
	}
	for range 29 {
		clock.Advance(time.Minute)
		runCold(t, c, 0)
	}
	c.open = open
	clock.Advance(time.Minute)
	runCold(t, c, 1)
	assertHot(t, s, old, false)
	assertHot(t, s, newer, true)
}

func TestColdTierStopsWhenSpaceReturnsDuringCopy(t *testing.T) {
	s, c, index, _ := coldFixture(t)
	old := putHot(t, s, index, "oldest")
	newer := putHot(t, s, index, "newer")
	s.disk = func(string) (uint64, uint64, error) {
		if _, err := os.Stat(blobPath(c.path, old.SHA256)); err == nil {
			return 250, 1000, nil
		}
		return 150, 1000, nil
	}
	runCold(t, c, 0)
	if _, ok := c.copies.cold(old.SHA256); !ok {
		t.Fatal("did not make the first copy")
	}
	if _, ok := c.copies.cold(newer.SHA256); ok {
		t.Fatal("did not stop after the first copy")
	}
	assertHot(t, s, newer, true)
}

type coldPassClock struct {
	contract.Clock
	pass chan struct{}
	done <-chan struct{}
}

func (c coldPassClock) After(d time.Duration) <-chan time.Time {
	next := c.Clock.After(d)
	select {
	case c.pass <- struct{}{}:
	case <-c.done:
	}
	return next
}

func TestColdTierRetentionDuringPacedCopy(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	body := strings.Repeat("large cold blob", 40)
	copying := putHot(t, s, index, body)
	var neighbor contract.FileRef
	for i := 0; i < 10000; i++ {
		data := fmt.Sprintf("unrelated blob %d", i)
		if ref := refOf([]byte(data)); shardNumber(ref.SHA256) == shardNumber(copying.SHA256) {
			neighbor = putHot(t, s, index, data)
			break
		}
	}
	if neighbor.SHA256 == "" {
		t.Fatal("could not build a same-shard fixture")
	}
	s.disk = func(string) (uint64, uint64, error) { return 500, 10000, nil }
	c.budget = NewNASCopyBudget(1000, advancingCopyClock{clock})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	started, resume := make(chan struct{}), make(chan struct{})
	passes, finished := make(chan struct{}), make(chan struct{})
	c.clock = coldPassClock{clock, passes, ctx.Done()}
	var block sync.Once
	go func() {
		defer close(finished)
		c.Run(ctx, func() bool {
			if half, _ := filepath.Glob(filepath.Join(filepath.Dir(blobPath(c.path, copying.SHA256)), partialCopy+"*")); len(half) > 0 {
				block.Do(func() {
					close(started)
					select {
					case <-resume:
					case <-ctx.Done():
					}
				})
			}
			return false
		})
	}()
	defer func() {
		cancel()
		<-finished
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("demotion did not reach its paced copy")
	}

	for _, ref := range []contract.FileRef{neighbor, copying} {
		if err := s.Remove(ctx, ref); err != nil {
			t.Fatalf("expiry while copy is paused: %v", err)
		}
		assertHot(t, s, ref, false)
	}
	close(resume)
	select {
	case <-passes:
	case <-ctx.Done():
		t.Fatal("demotion did not complete its pass")
	}
	if _, err := os.Stat(blobPath(c.path, copying.SHA256)); !missing(err) {
		t.Fatalf("in-flight copy republished expired bytes: %v", err)
	}
}

func TestColdTierExpiryDoesNotResurrectColdCopyDuringOutage(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	ref := putHot(t, s, index, "retained until expiry")
	peer := putHot(t, s, index, "concurrent expiry")
	forceCold(s)
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	runCold(t, c, 2)
	open := c.open
	c.open = func() (*os.Root, error) { return nil, fs.ErrNotExist }
	if err := s.Remove(t.Context(), ref); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expiry must defer cold cleanup, got %v", err)
	}
	c.open = open
	if expired, err := s.Expired(t.Context(), ref); !expired || err != nil {
		t.Fatalf("expired blob is visible from the cold copy: %v, %v", expired, err)
	}
	if n, bytes := c.takeExpiry(); n != 0 || bytes != 0 {
		t.Fatalf("charged stale or unavailable removal: %d blobs, %d bytes", n, bytes)
	}
	var wg sync.WaitGroup
	for _, file := range []contract.FileRef{ref, peer} {
		wg.Go(func() {
			if err := s.Remove(t.Context(), file); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if err := s.Remove(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	if n, bytes := c.takeExpiry(); n != 2 || bytes != ref.SizeBytes+peer.SizeBytes {
		t.Fatalf("unlinks including retry: %d blobs, %d bytes", n, bytes)
	}
	if n, bytes := c.takeExpiry(); n != 0 || bytes != 0 {
		t.Fatalf("reported twice: %d blobs, %d bytes", n, bytes)
	}
	if _, err := os.Stat(blobPath(c.path, ref.SHA256)); !missing(err) {
		t.Fatalf("expired cold copy remains: %v", err)
	}
}

func TestStorageQualification(t *testing.T) {
	l := StorageLayout{Reserve: 5 * gib, Workload: "mix"}
	var samples []rootSample
	for i, role := range []string{"control", "service", "store", "state", "cache"} {
		l.Roots = append(l.Roots, StorageRoot{Role: role, Pool: "shared", Backing: []string{"disk"}})
		samples = append(samples, rootSample{Volume: strconv.Itoa(i), Directory: role, Mount: role, Free: Floor(200*gib) + 10*gib, Total: 200 * gib})
	}
	inspect := func() (string, error) { return l.inspect(samples) }
	id, err := inspect()
	if err != nil {
		t.Fatal(err)
	}
	samples[4].Volume = samples[1].Volume
	if _, err := inspect(); err == nil {
		t.Fatal("cache overlaps a critical service")
	}
	samples[4].Volume = samples[0].Volume
	if _, err := inspect(); err == nil {
		t.Fatal("cache overlaps control")
	}
	samples[4].Volume = "4"
	samples[0].Free = Floor(200*gib) + 4*gib
	if _, err := inspect(); err == nil {
		t.Fatal("admitted with reserve full")
	}
	run := NativeRun{Layout: id, Seconds: 1800, Syncs: 300, MaxSyncUS: 100000, ExpectedCheckins: 1800, Checkins: 1800,
		ServiceRequests: 1800, MaxServiceUS: 9000, DeadlineUS: 10000, Builds: 2, Bursts: 2, Repairs: 2, Checkpoints: 2, Catchups: 2, UnpacedJobs: true, Uncapped: true}
	report := storageReport{Candidate: l, Control: run, Trial: run}
	report.Control.Uncapped, report.Control.UnpacedBulk = true, true
	if err := report.qualify(id); err != nil {
		t.Fatal(err)
	}
	for _, breakRun := range []func(*NativeRun){
		func(r *NativeRun) { r.Seconds-- }, func(r *NativeRun) { r.MaxSyncUS++ }, func(r *NativeRun) { r.Checkins-- },
		func(r *NativeRun) { r.MaxServiceUS = 10001 }, func(r *NativeRun) { r.UnpacedJobs = false },
		func(r *NativeRun) { r.Catchups = 0 }, func(r *NativeRun) { r.Layout = "replaced" },
	} {
		for _, control := range []bool{true, false} {
			bad := report
			if control {
				breakRun(&bad.Control)
			} else {
				breakRun(&bad.Trial)
			}
			if bad.qualify(id) == nil {
				t.Fatalf("accepted %+v", bad)
			}
		}
	}
	report.Control.Uncapped = false
	if report.qualify(id) == nil {
		t.Fatal("accepted capped baseline")
	}
}

func TestExpiryRemainsGoneDuringColdReclaim(t *testing.T) {
	s, cold, index, _ := coldFixture(t)
	first := putHot(t, s, index, "failed unlink")
	second := putHot(t, s, index, "blocked unlink")
	assertGone := func(ref contract.FileRef) {
		t.Helper()
		reply := httptest.NewRecorder()
		s.Handler().ServeHTTP(reply, httptest.NewRequest(http.MethodGet, blobsPath+ref.SHA256, nil))
		if reply.Code != http.StatusGone {
			t.Fatalf("expired blob returned %d: %s", reply.Code, reply.Body)
		}
	}
	failure := errors.New("cold volume unavailable")
	cold.open = func() (*os.Root, error) { return nil, failure }
	if err := s.Remove(t.Context(), first); !errors.Is(err, failure) {
		t.Fatalf("reclaim did not report the NAS failure: %v", err)
	}
	if expired, err := s.Expired(t.Context(), first); !expired || err != nil {
		t.Fatalf("failed NAS reclaim lost the local tombstone: %t, %v", expired, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, done := make(chan struct{}), make(chan struct{})
	cold.open = func() (*os.Root, error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	go func() {
		defer close(done)
		_ = s.Remove(ctx, second)
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("cold reclaim failed to reach the unlink barrier")
	}
	assertGone(first)
	assertGone(second)
	cancel()
	<-done
}

func TestUploadRefusalSaysWhatWouldMakeRoom(t *testing.T) {
	s, _, _, _ := coldFixture(t)
	ref := refOf([]byte("partly uploaded"))
	for _, want := range []struct {
		above, reserved, refused uint64
		remedy                   string
	}{
		{10, 0, 0, "Reduce the input or output size to fit above the file-store floor"},
		{20, 10, 0, "Wait for active uploads to release their reservations"},
		{20, 0, uint64(ref.SizeBytes), "free"},
	} {
		s.disk = func(string) (uint64, uint64, error) { return s.floor, s.floor + want.above, nil }
		s.inflight = want.reserved
		told := false
		OnCapacityRefused(func(stage, remedy string, n uint64) {
			told = true
			if stage != "upload" || remedy != want.remedy || n != want.refused {
				t.Errorf("refusal %q %q %d, want %+v", stage, remedy, n, want)
			}
		})(s)
		var api *contract.APIError
		if _, err := s.createUpload(ref); !errors.As(err, &api) || api.Code != contract.CodeFileStoreCapacity || !told {
			t.Fatalf("upload: %v, told %v", err, told)
		}
	}
}

func TestColdTierOnlyMovesEnoughForReachableWorkerDemand(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	a := putHot(t, s, index, "abc")
	b := putHot(t, s, index, "def")
	index.live = []contract.FileRef{a, b}
	target := uint64(9007)
	c.WorkerTarget = func() uint64 { return target }
	if _, err := c.pass(t.Context(), noPause); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Hour)
	runCold(t, c, 0)
	assertHot(t, s, a, true)
	target = 9003
	// The job can start elsewhere while verification is in flight.
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, turn *turn) error {
		err := verify(root, path, ref, ctx, turn)
		target = 0
		return err
	}
	runCold(t, c, 0)
	assertHot(t, s, a, true)
	c.verify = verify
	target = 9003
	s.disk = func(string) (uint64, uint64, error) {
		if _, err := os.Stat(s.blobPath(a.SHA256)); os.IsNotExist(err) {
			return 9003, 10000, nil
		}
		return 9000, 10000, nil
	}
	runCold(t, c, 1)
	readBlob(t, s, a, "abc")
	runCold(t, c, 0)
	assertHot(t, s, a, false)
	assertHot(t, s, b, true)
	if s.Demand() != 0 {
		t.Fatal("job demand bypassed normal copy pacing")
	}
}

func TestColdTierDemotesIdleCopiesWithRoom(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	live := putHot(t, s, index, "large live checkpoint")
	small := putHot(t, s, index, "small")
	large := putHot(t, s, index, "large unused result")
	index.live = []contract.FileRef{live}
	const total = 1800e9
	s.disk = func(string) (uint64, uint64, error) { return total / 2, total, nil }
	if _, err := c.pass(t.Context(), noPause); err != nil {
		t.Fatal(err)
	}
	alone := putHot(t, s, index, "largest file, without a NAS copy")
	clock.Advance(coldMinAge)
	if short, err := s.shortfall(0); short != 0 || err != nil {
		t.Fatalf("ordinary worker target already short by %d: %v", short, err)
	}
	verify := c.verify
	c.verify = func(*os.Root, string, contract.FileRef, context.Context, *turn) error {
		t.Fatal("pressure-only pass read a copy with no pressure")
		return nil
	}
	for range 3 {
		if n, _, err := c.demote(t.Context(), noPause, clock.Now().Add(time.Minute), false); n != 0 || err != nil {
			t.Fatalf("timed pressure cleanup demoted %d, %v", n, err)
		}
	}
	c.verify = verify
	runCold(t, c, 2)
	assertHot(t, s, live, true)
	assertHot(t, s, small, false)
	assertHot(t, s, alone, true)
	assertHot(t, s, large, false)
	readBlob(t, s, large, "large unused result")
}

func TestColdTierRoutineRechecksUsesAndTheShare(t *testing.T) {
	for _, change := range []string{"held", "named", "share gone", "corrupt"} {
		t.Run(change, func(t *testing.T) {
			s, c, index, clock := coldFixture(t)
			const data = "retained data"
			ref := putHot(t, s, index, data)
			if _, err := c.pass(t.Context(), noPause); err != nil {
				t.Fatal(err)
			}
			clock.Advance(coldMinAge)
			if change == "corrupt" {
				path := blobPath(c.path, ref.SHA256)
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				writeFile(t, path, []byte(strings.Repeat("x", len(data))))
				if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
					t.Fatal(err)
				}
			}
			verify := c.verify
			seen := false
			c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
				seen = true
				if err := verify(root, path, ref, ctx, step); err != nil {
					return err
				}
				switch change {
				case "held":
					index.live = []contract.FileRef{ref}
				case "named":
					index.seen[ref.SHA256] = clock.Now()
				case "share gone":
					return os.Rename(c.path, filepath.Join(t.TempDir(), "moved"))
				}
				return nil
			}
			removed, _, err := c.demote(t.Context(), noPause, clock.Now().Add(time.Minute), true)
			if !seen || removed != 0 || (err != nil) != (change == "share gone") {
				t.Fatalf("after %s: verified=%v, removed=%d, err=%v", change, seen, removed, err)
			}
			assertHot(t, s, ref, true)
			readBlob(t, s, ref, data)
			if change == "named" {
				c.verify = verify
				clock.Advance(coldMinAge - time.Second)
				runCold(t, c, 0)
				clock.Advance(time.Second)
				runCold(t, c, 1)
				readBlob(t, s, ref, data)
			}
		})
	}
}

func TestColdTierRestoresDemotedCheckpointAfterOutage(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	const data = "accepted save"
	ref := putHot(t, s, index, data)
	if _, err := c.pass(t.Context(), noPause); err != nil {
		t.Fatal(err)
	}
	clock.Advance(coldMinAge)
	runCold(t, c, 1)
	assertHot(t, s, ref, false)

	intact := filepath.Join(t.TempDir(), "intact")
	if err := os.Rename(c.path, intact); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	dir := t.TempDir()
	name := "generation-1/data"
	pub := NewPublisher(NewTransfer(server.URL, "", nil), nil, "", "", dir, contract.AttemptRef{})
	launch := contract.Launch{Resume: &contract.FileCheckpoint{
		Generation: 1, Files: contract.FileManifest{name: ref},
	}}
	waiting := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ctx = WithFileStoreWait(ctx, sync.OnceFunc(func() { close(waiting) }))
	done := make(chan error, 1)
	go func() { done <- pub.Restore(ctx, launch) }()
	select {
	case <-waiting:
	case err := <-done:
		t.Fatalf("restore ended during outage: %v", err)
	case <-ctx.Done():
		t.Fatal("restore did not report the outage")
	}
	if err := os.Rename(intact, c.path); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, name)); string(got) != data || err != nil {
		t.Fatalf("restored %q, %v", got, err)
	}
}

func TestColdTierFullShareCanStillFreeRoom(t *testing.T) {
	for _, free := range []uint64{99e9, 200e9} {
		t.Run(fmt.Sprintf("%d_GB_free", free/1e9), func(t *testing.T) {
			s, c, index, clock := coldFixture(t)
			ref := putHot(t, s, index, "already duplicated")
			forceCold(s)
			runCold(t, c, 0)
			s.disk = func(string) (uint64, uint64, error) { return free, 1800e9, nil }
			c.disk = func(*os.Root) (uint64, uint64, error) { return c.floor, 1000, nil }
			newUpload := putHot(t, s, index, "local-only upload on a full share")
			clock.Advance(coldMinAge)
			runCold(t, c, 1)
			assertHot(t, s, ref, false)
			readBlob(t, s, ref, "already duplicated")
			assertHot(t, s, newUpload, true)
			readBlob(t, s, newUpload, "local-only upload on a full share")
		})
	}
}

func TestColdTierRechecksNASNameAfterSpaceCheck(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	ref := putHot(t, s, index, "good")
	forceCold(s)
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	verify, read := c.verify, false
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, step *turn) error {
		err := verify(root, path, ref, ctx, step)
		read = true
		return err
	}
	disk := s.disk
	replaced := false
	s.disk = func(path string) (uint64, uint64, error) {
		if read && !replaced {
			path := blobPath(c.path, ref.SHA256)
			writeFile(t, path+".replacement", []byte("evil"))
			if err := os.Rename(path+".replacement", path); err != nil {
				t.Fatal(err)
			}
			replaced = true
		}
		return disk(path)
	}
	runCold(t, c, 0)
	if !replaced {
		t.Fatal("did not replace the NAS copy during the space check")
	}
	assertHot(t, s, ref, true)
	readBlob(t, s, ref, "good")
}

func TestColdTierSlowVerificationKeepsLocalAndDoesNotBlockUploads(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	ref := putHot(t, s, index, "original bytes")
	forceCold(s)
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	s.disk = func(string) (uint64, uint64, error) { return 150, 1000, nil }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := make(chan struct{})
	c.verify = func(_ *os.Root, _ string, _ contract.FileRef, ctx context.Context, _ *turn) error {
		close(waiting)
		<-ctx.Done()
		return ctx.Err()
	}
	result := make(chan error, 1)
	go func() {
		_, _, err := c.demote(ctx, noPause, time.Time{}, true)
		result <- err
	}()
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("demotion did not reach the NAS read")
	}
	putHot(t, s, index, "can still admit a write")
	tooBig := refOf([]byte(strings.Repeat("x", 51)))
	var refusal *contract.APIError
	if err := s.Put(t.Context(), strings.NewReader(""), tooBig); !errors.As(err, &refusal) || refusal.Code != contract.CodeFileStoreCapacity {
		t.Fatalf("upload would cross the local floor: %v", err)
	}
	readBlob(t, s, ref, "original bytes")
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("demotion returned %v after cancellation", err)
	}
	assertHot(t, s, ref, true)
}

func BenchmarkColdTierDemotion(b *testing.B) {
	if runtime.GOOS != "linux" {
		b.Skip("the benchmark requires Linux direct I/O")
	}
	const size = 64 << 20 // at most 128 MiB of test files at any time
	b.SetBytes(size)
	b.StopTimer()
	data := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{}).Read(data)
	body := string(data)
	for range b.N {
		s, c, index, clock := coldFixture(b)
		s.disk = roomy
		c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
		ref := putHot(b, s, index, body)
		forceCold(s)
		if _, _, err := c.demote(b.Context(), noPause, time.Time{}, true); err != nil {
			b.Fatal(err)
		}
		clock.Advance(coldMinAge)
		s.disk = func(string) (uint64, uint64, error) { return 200e9, 1800e9, nil }
		c.clock = contract.SystemClock{}
		c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
			return verifyColdFile(ctx, root, path, ref, true, nil, t)
		}
		b.StartTimer()
		n, bytes, err := c.demote(b.Context(), noPause, time.Time{}, true)
		b.StopTimer()
		if n != 1 || bytes != size || err != nil {
			b.Fatalf("demoted %d files (%d bytes): %v", n, bytes, err)
		}
		if err := os.Remove(blobPath(c.path, ref.SHA256)); err != nil {
			b.Fatal(err)
		}
	}
}

func TestColdPressureKeepsFilesBeingAcceptedAndInUse(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	active := putHot(t, s, index, "checkpoint being accepted")
	idle := putHot(t, s, index, "unused result")
	if _, err := c.pass(t.Context(), noPause); err != nil {
		t.Fatal(err)
	}
	clock.Advance(coldMinAge)

	release, _, err := s.HoldLocal(t.Context(), nil, []contract.FileRef{active})
	if err != nil {
		t.Fatal(err)
	}
	unlock := sync.OnceFunc(release)
	defer unlock()
	forceCold(s)
	runCold(t, c, 1)
	assertHot(t, s, idle, false)
	assertHot(t, s, active, true)

	s.liveFile = func(sha string) bool { return sha == active.SHA256 }
	unlock()
	runCold(t, c, 0)
	assertHot(t, s, active, true)

	s.liveFile = nil // the job released the checkpoint
	runCold(t, c, 1)
	assertHot(t, s, active, false)
}
