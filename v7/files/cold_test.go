package files

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type coldInventory []contract.FileRef

func (i *coldInventory) IndexedFile(sha string) (contract.FileRef, bool, error) {
	for _, ref := range *i {
		if ref.SHA256 == sha {
			return ref, true, nil
		}
	}
	return contract.FileRef{}, false, nil
}

func (i *coldInventory) OldestFiles() ([]contract.FileRef, error) { return *i, nil }

func coldFixture(t *testing.T) (*Store, *ColdTier, *coldInventory, *contract.FakeClock) {
	t.Helper()
	clock := contract.NewFakeClock(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC))
	index := &coldInventory{}
	s, err := OpenStore(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	s.disk = func(string) (uint64, uint64, error) { return 9000, 10000, nil }
	c := s.WithColdTier(t.TempDir(), "", 100, index, clock)
	c.disk = func(*os.Root) (uint64, uint64, error) { return 9000, 10000, nil }
	return s, c, index, clock
}

func putHot(t *testing.T, s *Store, index *coldInventory, data string) contract.FileRef {
	t.Helper()
	ref := refOf([]byte(data))
	if err := s.Put(t.Context(), strings.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	*index = append(*index, ref)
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
	n, _, err := c.demote(t.Context(), noPause)
	if n != want || err != nil {
		t.Fatalf("demoted %d, %v; want %d", n, err, want)
	}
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
				writeFile(t, filepath.Join(c.path, "tmp", "cold-tier.partial"), []byte("incomplete"))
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
				c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context) error {
					if step == "verified" {
						if err := verify(root, path, ref, ctx); err != nil {
							return err
						}
					}
					cancel()
					return nil
				}
				n, _, err := c.demote(ctx, noPause)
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
			next := restarted.WithColdTier(c.path, "", c.floor, index, clock)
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
	forceCold(s)
	runCold(t, c, 0)
	clock.Advance(coldMinAge)

	entered, release := make(chan struct{}), make(chan struct{})
	verify := c.verify
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context) error {
		close(entered)
		<-release
		return verify(root, path, ref, ctx)
	}
	finished := make(chan error, 1)
	go func() {
		_, _, err := c.demote(t.Context(), noPause)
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

func TestColdTierUnavailableAndReadOnly(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	ref := putHot(t, s, index, "hot")
	cold := refOf([]byte("already in cold storage"))
	*index = append(*index, cold)
	writeFile(t, blobPath(c.path, cold.SHA256), []byte("already in cold storage"))
	forceCold(s)
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	c.flush = func(*os.Root, string) error { return fs.ErrPermission }
	if n, _, err := c.demote(t.Context(), noPause); n != 0 || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("read-only demoted %d, %v", n, err)
	}
	readBlob(t, s, cold, "already in cold storage")
	assertHot(t, s, ref, true)

	var access atomic.Int64
	c.open = func() (*os.Root, error) {
		access.Add(1)
		return nil, fs.ErrNotExist
	}
	if n, _, err := c.demote(t.Context(), noPause); n != 0 || err == nil {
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
				original := c.pending[ref.SHA256].info.ModTime()
				writeFile(t, path, []byte("evil"))
				if err := os.Chtimes(path, original, original); err != nil {
					t.Fatal(err)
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
			return 200, 1000, nil
		}
		return 199, 1000, nil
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
	clock.Advance(coldMinAge)
	runCold(t, c, 1)
	assertHot(t, s, old, false)
	assertHot(t, s, newer, true)
}

func TestColdTierRestoresLargerAcceptedUploadPrefixBeforeResuming(t *testing.T) {
	s, c, _, _ := coldFixture(t)
	nas, err := OpenStore(c.path, 1)
	if err != nil {
		t.Fatal(err)
	}
	const body = "partly uploaded"
	ref := refOf([]byte(body))
	for _, item := range []struct {
		store  *Store
		prefix string
	}{{s, "par"}, {nas, "partly "}} {
		if err := item.store.createUpload(ref); err != nil {
			t.Fatal(err)
		}
		st, err := item.store.readUpload(ref.SHA256)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := item.store.appendUpload(st, strings.NewReader(item.prefix)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.RestoreUploads(); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodHead, uploadsPath+ref.SHA256, nil)
	r.Header.Set("Tus-Resumable", tusVersion)
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("exposed a stale offset before restoration: %d", w.Code)
	}
	if err := c.restoreUploads(t.Context()); err != nil {
		t.Fatal(err)
	}
	st, err := s.readUpload(ref.SHA256)
	if err != nil || st.Offset != 7 {
		t.Fatalf("restored %#v, %v", st, err)
	}
	next, err := s.appendUpload(st, strings.NewReader(body[st.Offset:]))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.finishUpload(next); err != nil {
		t.Fatal(err)
	}
	readBlob(t, s, ref, body)
	if _, err := nas.readUpload(ref.SHA256); !missing(err) {
		t.Fatalf("NAS still has an active session: %v", err)
	}
}

func TestColdTierExpiryDoesNotResurrectColdCopyDuringOutage(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	ref := putHot(t, s, index, "retained until expiry")
	forceCold(s)
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	runCold(t, c, 1)
	open := c.open
	c.open = func() (*os.Root, error) { return nil, fs.ErrNotExist }
	if err := s.Remove(t.Context(), ref); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expiry must defer cold cleanup, got %v", err)
	}
	c.open = open
	if expired, err := s.Expired(t.Context(), ref); !expired || err != nil {
		t.Fatalf("expired blob is visible from the cold copy: %v, %v", expired, err)
	}
	if err := s.Remove(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(blobPath(c.path, ref.SHA256)); !missing(err) {
		t.Fatalf("expired cold copy remains: %v", err)
	}
}
