package files

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
	c := s.WithColdTier(t.TempDir(), "", 100, index, clock, nil)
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
	if len(c.pending) != 1 || c.pending[old.SHA256].info == nil {
		t.Fatal("did not stop after the first copy")
	}
	assertHot(t, s, newer, true)
}

func seedUpload(t *testing.T, s *Store, ref contract.FileRef, prefix string) {
	t.Helper()
	if err := s.createUpload(ref); err != nil {
		t.Fatal(err)
	}
	st, err := s.readUpload(ref.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.appendUpload(st, strings.NewReader(prefix)); err != nil {
		t.Fatal(err)
	}
}

func tusRequest(s *Store, method, sha string, ref contract.FileRef) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, uploadsPath+sha, nil)
	r.Header.Set("Tus-Resumable", tusVersion)
	if method == http.MethodPost {
		r.Header.Set("Upload-Length", strconv.FormatInt(ref.SizeBytes, 10))
		r.Header.Set("Upload-Metadata", "sha256 "+base64.StdEncoding.EncodeToString([]byte(ref.SHA256)))
	}
	s.Handler().ServeHTTP(w, r)
	return w
}

func TestColdTierRestoresLargerAcceptedUploadPrefixBeforeResuming(t *testing.T) {
	for _, localAhead := range []bool{false, true} {
		prefix, shorter := "partly ", "par"
		winner := "NAS"
		if localAhead {
			winner = "hot"
		}
		t.Run(winner, func(t *testing.T) {
			s, c, _, _ := coldFixture(t)
			nas, err := OpenStore(c.path, 1)
			if err != nil {
				t.Fatal(err)
			}
			const body = "partly uploaded"
			ref := refOf([]byte(body))
			ahead, behind := nas, s
			if localAhead {
				ahead, behind = s, nas
			}
			seedUpload(t, ahead, ref, prefix)
			seedUpload(t, behind, ref, shorter)
			writeFile(t, ahead.uploadPath(ref.SHA256), []byte(prefix+" unacknowledged tail"))
			if err := c.RestoreUploads(); err != nil {
				t.Fatal(err)
			}
			if err := c.restoreUploads(t.Context()); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(s.uploadPath(ref.SHA256))
			if string(got) != prefix || err != nil {
				t.Errorf("restored bytes = %q, %v; want only the acknowledged prefix", got, err)
			}
			w := tusRequest(s, http.MethodHead, ref.SHA256, ref)
			if w.Code != http.StatusOK || w.Header().Get("Upload-Offset") != strconv.Itoa(len(prefix)) {
				t.Fatalf("restored offset: %d %s", w.Code, w.Header().Get("Upload-Offset"))
			}
			st, err := s.readUpload(ref.SHA256)
			if err != nil {
				t.Fatal(err)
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
		})
	}
}

func TestColdTierDiscardsLegacySessionCompletedDuringOutage(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	nas, err := OpenStore(c.path, 1)
	if err != nil {
		t.Fatal(err)
	}
	const body = "prefix with 24 bytes remaining"
	ref := refOf([]byte(body))
	seedUpload(t, nas, ref, "prefix")
	if err := os.Chtimes(nas.statePath(ref.SHA256), clock.Now(), clock.Now()); err != nil {
		t.Fatal(err)
	}
	open := c.open
	c.open = func() (*os.Root, error) { return nil, fs.ErrNotExist }
	if err := c.RestoreUploads(); err != nil {
		t.Fatal(err)
	}
	if err := c.restoreUploads(t.Context()); !missing(err) {
		t.Fatalf("first handback during outage = %v", err)
	}
	s.stored = func(ref contract.FileRef) error {
		*index = append(*index, ref)
		return nil
	}
	if w := tusRequest(s, http.MethodPost, "", ref); w.Code != http.StatusCreated {
		t.Fatalf("start hot upload during outage: %d %s", w.Code, w.Body)
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPatch, uploadsPath+ref.SHA256, strings.NewReader(body))
	r.Header.Set("Tus-Resumable", tusVersion)
	r.Header.Set("Upload-Offset", "0")
	r.Header.Set("Content-Type", tusContent)
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusNoContent || w.Header().Get(verifiedHead) != ref.SHA256 {
		t.Fatalf("complete hot upload during outage: %d %s", w.Code, w.Body)
	}
	readBlob(t, s, ref, body)

	c.open = open
	if err := c.restoreUploads(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n, err := s.reserved(); n != 0 || err != nil {
		t.Errorf("completed blob left %d bytes reserved for uploads: %v", n, err)
	}
	for _, path := range []string{nas.statePath(ref.SHA256), nas.uploadPath(ref.SHA256), s.statePath(ref.SHA256), s.uploadPath(ref.SHA256)} {
		if _, err := os.Stat(path); !missing(err) {
			t.Errorf("obsolete session file %s remains: %v", filepath.Base(path), err)
		}
	}
	if _, err := os.Stat(filepath.Join(s.root, uploadsRestored)); err != nil {
		t.Errorf("handback did not finish: %v", err)
	}
	readBlob(t, s, ref, body)
}

func TestColdTierDiscardsLegacySessionOnlyWithCompletedColdCopy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		complete bool
	}{
		{"cold copy", true},
		{"index only", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, c, index, _ := coldFixture(t)
			nas, err := OpenStore(c.path, 1)
			if err != nil {
				t.Fatal(err)
			}
			const body, prefix = "partly uploaded", "partly "
			ref := refOf([]byte(body))
			seedUpload(t, nas, ref, prefix)
			*index = append(*index, ref)
			if tc.complete {
				if err := nas.Put(t.Context(), strings.NewReader(body), ref); err != nil {
					t.Fatal(err)
				}
				// There is no room above the hot floor to reserve a prefix.
				s.disk = func(string) (uint64, uint64, error) { return s.floor, 10000, nil }
			}
			if err := c.RestoreUploads(); err != nil {
				t.Fatal(err)
			}
			if err := c.restoreUploads(t.Context()); err != nil {
				t.Fatal(err)
			}
			st, err := s.readUpload(ref.SHA256)
			if tc.complete {
				if !missing(err) {
					t.Fatalf("completed cold blob left a hot session: %v", err)
				}
				readBlob(t, s, ref, body)
			} else if err != nil || st.Offset != int64(len(prefix)) {
				t.Fatalf("index without blob lost legacy prefix: offset %d, %v", st.Offset, err)
			}
		})
	}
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

func TestColdTierRestorationMakesRoomForUpload(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	nas, err := OpenStore(c.path, 1)
	if err != nil {
		t.Fatal(err)
	}
	// The older blob cannot fit above the share floor. The smaller one
	// can, and its demotion creates enough space to restore the session.
	big := putHot(t, s, index, strings.Repeat("big", 24))
	small := putHot(t, s, index, strings.Repeat("small", 6))
	c.disk = func(*os.Root) (uint64, uint64, error) { return 100 + uint64(small.SizeBytes), 1000, nil }
	legacy := refOf([]byte("resume this legacy upload"))
	seedUpload(t, nas, legacy, "resume")
	idle := refOf([]byte("expired"))
	seedUpload(t, s, idle, "")
	if err := os.Chtimes(s.statePath(idle.SHA256), clock.Now(), clock.Now()); err != nil {
		t.Fatal(err)
	}
	s.disk = func(string) (uint64, uint64, error) {
		free := uint64(105) + uint64(small.SizeBytes)
		if _, err := os.Stat(s.blobPath(small.SHA256)); err == nil {
			free -= uint64(small.SizeBytes)
		}
		return free, 200, nil
	}

	if err := c.RestoreUploads(); err != nil {
		t.Fatal(err)
	}
	if err := c.restoreUploads(t.Context()); err == nil {
		t.Fatal("legacy upload unexpectedly fit before cold demotion")
	}
	runCold(t, c, 0)
	if w := tusRequest(s, http.MethodHead, legacy.SHA256, legacy); w.Code != http.StatusServiceUnavailable {
		t.Errorf("legacy offset was exposed during restoration: %d", w.Code)
	}
	s.expireUploads(clock.Now().Add(time.Second))
	if _, err := s.readUpload(idle.SHA256); !missing(err) {
		t.Errorf("unrelated idle upload survived expiry: %v", err)
	}
	fresh := refOf([]byte("x"))
	if w := tusRequest(s, http.MethodPost, "", fresh); w.Code != http.StatusCreated {
		t.Errorf("unrelated upload could not start during restoration: %d", w.Code)
	}
	if w := tusRequest(s, http.MethodPost, "", legacy); w.Code != http.StatusServiceUnavailable {
		t.Errorf("legacy POST bypassed its fence: %d", w.Code)
	}
	if _, err := os.Stat(blobPath(c.path, small.SHA256)); err != nil {
		t.Errorf("smaller blob that fit was skipped: %v", err)
	}
	if _, err := os.Stat(blobPath(c.path, big.SHA256)); !missing(err) {
		t.Errorf("larger blob crossed the NAS floor: %v", err)
	}
	clock.Advance(coldMinAge)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	passes, finished := make(chan struct{}), make(chan struct{})
	c.clock = coldPassClock{clock, passes, ctx.Done()}
	go func() {
		defer close(finished)
		c.runUploadRestoration(ctx)
	}()
	defer func() { cancel(); <-finished }()
	select {
	case <-passes:
	case <-ctx.Done():
		t.Fatal("upload recovery did not reach its retry wait")
	}
	runCold(t, c, 1)
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("reclaiming a hot blob did not wake upload recovery")
	}
	assertHot(t, s, big, true)
	assertHot(t, s, small, false)
	if w := tusRequest(s, http.MethodHead, legacy.SHA256, legacy); w.Code != http.StatusOK || w.Header().Get("Upload-Offset") != "6" {
		t.Fatalf("legacy upload did not resume after demotion: %d %s", w.Code, w.Header().Get("Upload-Offset"))
	}
}

func TestColdTierRetentionAndRecoveryDuringPacedCopy(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	nas, err := OpenStore(c.path, 1)
	if err != nil {
		t.Fatal(err)
	}
	legacy := refOf([]byte("resume a legacy upload"))
	seedUpload(t, nas, legacy, "resume")
	if err := c.RestoreUploads(); err != nil {
		t.Fatal(err)
	}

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
	_, release, busy := s.tryWriter(ctx, legacy.SHA256, false)
	if busy != nil {
		cancel()
		t.Fatal("could not hold the legacy upload writer")
	}
	release = sync.OnceFunc(release)
	defer release()
	started, resume := make(chan struct{}), make(chan struct{})
	passes, finished := make(chan struct{}), make(chan struct{})
	c.clock = coldPassClock{clock, passes, ctx.Done()}
	var block sync.Once
	go func() {
		defer close(finished)
		c.Run(ctx, func() bool {
			if _, err := os.Stat(filepath.Join(c.path, "tmp", "cold-tier.partial")); err == nil {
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
	select {
	case <-passes: // only recovery can get to its timer while the copy is paused
	case <-ctx.Done():
		t.Fatal("upload recovery waited for the paced copy")
	}
	release()
	clock.Advance(time.Minute)
	retry := time.NewTicker(10 * time.Millisecond)
	defer retry.Stop()
	for {
		w := tusRequest(s, http.MethodHead, legacy.SHA256, legacy)
		if w.Code == http.StatusOK && w.Header().Get("Upload-Offset") == "6" {
			break
		}
		select {
		case <-retry.C:
		case <-ctx.Done():
			t.Fatalf("legacy upload did not resume while the copy was paused: %d %s", w.Code, w.Body)
		}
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

func TestColdTierDamagedLegacySessionOnlyFencesItsDigest(t *testing.T) {
	s, c, _, _ := coldFixture(t)
	nas, err := OpenStore(c.path, 1)
	if err != nil {
		t.Fatal(err)
	}
	damaged := refOf([]byte("damaged upload"))
	resumable := refOf([]byte("another legacy upload"))
	seedUpload(t, nas, resumable, "another")
	writeFile(t, nas.statePath(damaged.SHA256), []byte("{"))
	if err := c.RestoreUploads(); err != nil {
		t.Fatal(err)
	}
	if err := c.restoreUploads(t.Context()); err == nil {
		t.Fatal("damaged state was reported as restored")
	}
	if w := tusRequest(s, http.MethodHead, resumable.SHA256, resumable); w.Code != http.StatusOK || w.Header().Get("Upload-Offset") != "7" {
		t.Errorf("healthy legacy session could not resume: %d %s", w.Code, w.Header().Get("Upload-Offset"))
	}
	if w := tusRequest(s, http.MethodPost, "", damaged); w.Code != http.StatusServiceUnavailable {
		t.Errorf("damaged legacy session bypassed its fence: %d", w.Code)
	}
	if w := tusRequest(s, http.MethodPost, "", refOf([]byte("new upload"))); w.Code != http.StatusCreated {
		t.Errorf("damaged legacy session fenced a new upload: %d", w.Code)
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
	if err := s.RemoveGuarded(t.Context(), ref, func() (bool, error) { return false, nil }); err != nil {
		t.Fatal(err)
	}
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
			if err := s.RemoveGuarded(t.Context(), file, func() (bool, error) { return true, nil }); err != nil {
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

func TestStorageDiscovery(t *testing.T) {
	parent := t.TempDir()
	if _, _, err := openBase(parent, parent, ""); err == nil {
		t.Fatal("unmounted share became a local directory")
	}
	base, id, err := openBase(parent, "", "")
	if err != nil {
		t.Fatal(err)
	}
	base.root.Close()
	if _, _, err := openBase(parent, "", "other"); err == nil {
		t.Fatal("accepted a replaced identity")
	}
	base, _, err = openBase(parent, "", id)
	if err != nil {
		t.Fatal(err)
	}
	defer base.root.Close()
	name := base.root.Name()
	if err := os.Rename(name, name+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(name, 0700); err != nil {
		t.Fatal(err)
	}
	if err := base.copy(t.Context(), strings.NewReader("data"), refOf([]byte("data")), nil); err == nil {
		t.Fatal("published through a replaced root")
	}
	a := baseRoute{"gateway", "share-a", []string{"appliance"}}
	for _, b := range []baseRoute{
		{"other", "share-b", []string{"appliance"}},
		{"gateway", "other", []string{"disk"}},
		{"guest", "other", []string{"gateway"}},
		{"other", "share-a", []string{"disk"}},
		{"unknown", "other", nil},
	} {
		if a.independent(b) || b.independent(a) {
			t.Fatalf("counted aliases twice: %+v", b)
		}
	}
}

func TestStorageBackfill(t *testing.T) {
	root := t.TempDir()
	trial, err := NewStorageTrial(root, "single", []string{"first"})
	if err != nil {
		t.Fatal(err)
	}
	defer trial.Close()
	store, err := trial.OpenStore(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	ref := refOf([]byte("name"))
	if err := store.Put(t.Context(), bytesReader("name"), ref); err != nil {
		t.Fatal(err)
	}
	upload := refOf([]byte("prefix and rest"))
	if err := store.createUpload(upload); err != nil {
		t.Fatal(err)
	}
	st, err := store.readUpload(upload.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.appendUpload(st, bytesReader("prefix")); err != nil {
		t.Fatal(err)
	}
	if trial.Warning() != "One copy · no failover" {
		t.Fatal("missing warning")
	}
	if err := trial.add(root, "excluded", contract.Inventory{Role: "node", StorageRole: contract.NoRetainedData}); err == nil {
		t.Fatal("no-retention machine enrolled")
	}
	if _, err := os.Stat(filepath.Join(root, "excluded")); !missing(err) {
		t.Fatal("discovery touched an excluded root")
	}
	if err := trial.add(root, "second", contract.Inventory{Role: "node"}); err != nil {
		t.Fatal(err)
	}
	if trial.Warning() != "" {
		t.Fatal(trial.Warning())
	}
	if err := trial.SetOnline("first", false); err != nil {
		t.Fatal(err)
	}
	readBlob(t, store, ref, "name")
	prefix, err := trial.open("prefix/" + upload.SHA256)
	if err != nil || prefix == nil {
		t.Fatalf("missing prefix: %v", err)
	}
	got, err := io.ReadAll(prefix)
	prefix.Close()
	if err != nil || string(got) != "prefix" || trial.Warning() != "10 bytes below required coverage" {
		t.Fatalf("prefix %q, %v, %s", got, err, trial.Warning())
	}
	if err := store.Put(t.Context(), bytesReader("new"), refOf([]byte("new"))); err == nil {
		t.Fatal("outage downgraded required copies")
	}
	st, err = store.readUpload(upload.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.appendUpload(st, bytesReader(" and rest")); err == nil {
		t.Fatal("accepted a complete prefix on only one base")
	}
	if head, err := store.uploadOffset(upload.SHA256); err != nil || head.Offset != 6 {
		t.Fatalf("lost coverage advanced HEAD: %+v %v", head, err)
	}
	if err := trial.SetOnline("first", true); err != nil {
		t.Fatal(err)
	}
	free := uint64(100)
	admit := func(trusted bool, run func() error) error {
		return trial.AdmitLearner("first", trusted, 80, func() uint64 { return free }, run)
	}
	if admit(false, func() error { return nil }) == nil {
		t.Fatal("inherited trust from storage")
	}
	if err := admit(true, func() error { free = 79; return nil }); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("spent the control reserve: %v", err)
	}
	free = 100
	if err := admit(true, func() error { return trial.SetOnline("second", false) }); err == nil {
		t.Fatal("admitted after a topology change")
	}
	if err := trial.SetOnline("second", true); err != nil {
		t.Fatal(err)
	}
	peer := trial.bases[1].root
	// Let one append reach disk before the second base fails. A retry
	// must replace the unacknowledged tail, even with different bytes.
	progress := trialName("prefix/" + upload.SHA256)
	if err := peer.Rename(progress, "disconnected"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.appendUpload(st, bytesReader(" rejected")); err == nil {
		t.Fatal("accepted an append without the second prefix")
	}
	if err := peer.Rename("disconnected", progress); err != nil {
		t.Fatal(err)
	}
	if head, err := store.uploadOffset(upload.SHA256); err != nil || head.Offset != 6 {
		t.Fatalf("partial write advanced HEAD: %+v %v", head, err)
	}
	prefix, err = trial.open("prefix/" + upload.SHA256)
	if err != nil || prefix == nil {
		t.Fatalf("lost accepted prefix: %v", err)
	}
	got, err = io.ReadAll(prefix)
	prefix.Close()
	if err != nil || string(got) != "prefix" {
		t.Fatalf("uncommitted tail visible: %q %v", got, err)
	}
	st, err = store.appendUpload(st, bytesReader(" and rest"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.finishUpload(st); err != nil {
		t.Fatal(err)
	}
	readBlob(t, store, upload, "prefix and rest")
	if err := peer.Rename(ref.SHA256, "detached"); err != nil {
		t.Fatal(err)
	}
	if err := admit(true, func() error { return nil }); err == nil {
		t.Fatal("learner relied on a missing copy")
	}
	readBlob(t, store, ref, "name")
	if err := peer.Rename("detached", ref.SHA256); err != nil {
		t.Fatal(err)
	}
	if err := admit(true, func() error {
		readBlob(t, store, ref, "name")
		return store.Put(t.Context(), bytesReader("during"), refOf([]byte("during")))
	}); err != nil || !trial.bases[0].learner {
		t.Fatalf("admission on a serving base: %v", err)
	}
	readBlob(t, store, refOf([]byte("during")), "during")
}

func TestStorageQualification(t *testing.T) {
	l := StorageLayout{Reserve: 5 * gib, Workload: "mix"}
	var samples []rootSample
	for i, role := range []string{"control", "service", "store", "state", "cache"} {
		l.Roots = append(l.Roots, StorageRoot{Role: role, Pool: "shared", Backing: []string{"disk"}})
		samples = append(samples, rootSample{Volume: strconv.Itoa(i), Directory: role, Mount: role, Free: 50 * gib, Total: 200 * gib})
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
	samples[0].Free = 44 * gib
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

func TestOrderedExpiryRemainsGoneDuringColdReclaim(t *testing.T) {
	s, cold, index, _ := coldFixture(t)
	first := putHot(t, s, index, "failed unlink")
	second := putHot(t, s, index, "blocked unlink")
	s.expired = func(_ context.Context, sha string) (bool, error) {
		return sha == first.SHA256 || sha == second.SHA256, nil
	}
	assertGone := func(ref contract.FileRef) {
		t.Helper()
		reply := httptest.NewRecorder()
		s.Handler().ServeHTTP(reply, httptest.NewRequest(http.MethodGet, blobsPath+ref.SHA256, nil))
		if reply.Code != http.StatusGone {
			t.Fatalf("expired blob returned %d: %s", reply.Code, reply.Body)
		}
	}
	assertGone(second) // the ordered tombstone is visible before local cleanup
	current := func() (bool, error) { return true, nil }
	failure := errors.New("cold volume unavailable")
	cold.open = func() (*os.Root, error) { return nil, failure }
	if err := s.RemoveGuarded(t.Context(), first, current); !errors.Is(err, failure) {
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
		_ = s.RemoveGuarded(ctx, second, current)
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

func TestRestoreLegacyReplacementFromCold(t *testing.T) {
	for _, hot := range []string{"missing hot", "corrupt hot"} {
		t.Run(hot, func(t *testing.T) {
			s, cold, index, clock := coldFixture(t)
			cold.budget = NewNASCopyBudget(1<<20, advancingCopyClock{clock})
			const contents = "replacement in cold storage"
			ref := putHot(t, s, index, contents)
			// The replacement survived on the cold tier. The old unlink had
			// already marked and deleted the hot file when the NAS call failed.
			path := blobPath(cold.path, ref.SHA256)
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				t.Fatal(err)
			}
			writeFile(t, path, []byte(contents))
			if err := s.expireLocal(ref); err != nil {
				t.Fatal(err)
			}
			if hot == "corrupt hot" {
				writeFile(t, s.blobPath(ref.SHA256), []byte(strings.Repeat("X", len(contents))))
				needsCold, err := s.RestoreLegacyReplacement(t.Context(), ref, false, func() (bool, error) { return true, nil }, func(bool) error {
					t.Fatal("settled corrupt hot bytes without checking cold storage")
					return nil
				})
				if err != nil || !needsCold {
					t.Fatalf("corrupt hot copy should defer to the cold probe: %t, %v", needsCold, err)
				}
			}
			cold.restoring.Store(true)
			writeFile(t, path+".expired", nil)
			var restored bool
			_, err := s.RestoreLegacyReplacement(t.Context(), ref, true, func() (bool, error) { return true, nil }, func(present bool) error {
				restored = present
				return nil
			})
			if err != nil || !restored {
				t.Fatalf("restored cold replacement = %t, %v", restored, err)
			}
			if cold.budget.next.IsZero() {
				t.Fatal("legacy verification bypassed the NAS budget")
			}
			readBlob(t, s, ref, contents)
		})
	}
}

func TestLegacyReplacementProbeDoesNotBlockUpload(t *testing.T) {
	s, cold, index, _ := coldFixture(t)
	const contents = "replacement uploaded while share is blocked"
	ref := putHot(t, s, index, contents)
	if err := s.expireLocal(ref); err != nil {
		t.Fatal(err)
	}
	open := cold.open
	entered, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cold.open = func() (*os.Root, error) {
		close(entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return open()
		}
	}
	published := false // published under the same-digest publication lock
	s.stored = func(contract.FileRef) error {
		published = true
		return nil
	}
	settled := false
	done := make(chan error, 1)
	go func() {
		_, err := s.RestoreLegacyReplacement(ctx, ref, true, func() (bool, error) {
			return !published, nil
		}, func(bool) error {
			settled = true
			return nil
		})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("reconciliation did not enter the cold probe")
	}
	uploadCtx, cancelUpload := context.WithTimeout(ctx, 5*time.Second)
	defer cancelUpload()
	if err := s.Put(uploadCtx, strings.NewReader(contents), ref); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil || settled {
		t.Fatalf("superseded probe settled = %t, %v", settled, err)
	}
	readBlob(t, s, ref, contents)
}

func TestLegacyReplacementRejectsSameSizeCorruption(t *testing.T) {
	for _, tier := range []string{"hot", "cold"} {
		t.Run(tier, func(t *testing.T) {
			s, cold, index, _ := coldFixture(t)
			const contents = "verified content"
			ref := putHot(t, s, index, contents)
			if err := s.expireLocal(ref); err != nil {
				t.Fatal(err)
			}
			root := s.root
			if tier == "cold" {
				root = cold.path
			}
			path := blobPath(root, ref.SHA256)
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				t.Fatal(err)
			}
			writeFile(t, path, []byte(strings.Repeat("X", len(contents))))
			writeFile(t, path+".expired", nil)
			_, err := s.RestoreLegacyReplacement(t.Context(), ref, true, func() (bool, error) { return true, nil }, func(bool) error {
				t.Error("settled a corrupt copy")
				return nil
			})
			if !errors.Is(err, ErrIntegrity) {
				t.Fatalf("same-size corrupt %s replacement returned %v", tier, err)
			}
			if _, err := os.Stat(path + ".expired"); err != nil {
				t.Fatalf("removed the %s quarantine marker: %v", tier, err)
			}
		})
	}
}
