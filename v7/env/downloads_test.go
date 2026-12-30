package env

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

func TestUVDownloadSizeWithBracketsInCachePath(t *testing.T) {
	c := &Cache{root: filepath.Join(t.TempDir(), "cache[local]")}
	path := filepath.Join(c.root, uvDownloadsKey, "archive-v0", "wheel", "data")
	mustWrite(t, path, []byte("wheel"), 0600)
	mustWrite(t, filepath.Join(c.root, uvDownloadsKey, ".lock"), nil, 0600)
	entry, ok := c.uvDownloads(uvDownloadsKey)
	if !ok || entry.Bytes != 5 {
		t.Fatalf("download cache present = %t, bytes = %d, want 5 bytes", ok, entry.Bytes)
	}
}

func TestIdleUVDownloadsMakeRoomDuringAttemptRecovery(t *testing.T) {
	const mib = 1 << 20
	root := t.TempDir()
	sweep := files.NewSweeper(5 * mib)
	files.SetDisk(sweep, func(string) (uint64, uint64, error) {
		return 900 << 30, 1000 << 30, nil
	})
	c := New(root, sweep, &stepRunner{}).(*Cache)
	cache := filepath.Join(root, uvDownloadsKey)
	download := filepath.Join(cache, "archive-v0", "wheel", "data")
	lockPath := filepath.Join(cache, ".lock")
	installed := filepath.Join(c.envDir("recovered"), "venv", "package")
	mustWrite(t, download, make([]byte, 2*mib), 0600)
	mustWrite(t, installed, make([]byte, 2*mib), 0600)
	mustWrite(t, lockPath, nil, 0600)
	model := &shelf{entry: contract.CacheEntry{Key: "model", Volume: root, Bytes: mib}}
	sweep.Register(model)
	files.Read(sweep, "model", time.Minute, mib)
	release := c.HoldRecovered(nil)
	defer release()

	// The recovered command holds its installed packages. An installer may
	// also hold the downloads, but only for as long as it holds uv's lock.
	lock, err := os.Open(lockPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lock.Close() })
	if err := localfs.TrySharedLock(lock); err != nil {
		t.Fatal(err)
	}
	ctx := files.WithBackground(t.Context())
	if err := files.CheckHeadroom(ctx, sweep, root, 2*mib); err == nil || !exists(download) || model.gone {
		t.Fatalf("prefetch should refuse without removing the busy cache or the model: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	if err := files.CheckHeadroom(ctx, sweep, root, 2*mib); err != nil {
		t.Fatalf("prefetch could not reclaim idle downloads during recovery: %v", err)
	}
	if exists(download) || !exists(installed) || !exists(lockPath) {
		t.Fatal("sweep must remove only the idle download data")
	}
}

// Kill the eviction subprocess at each boundary between filesystem operations.
// The real uv must be able to install and import from every surviving state.
func TestInterruptedUVDownloadEviction(t *testing.T) {
	if root := os.Getenv("MYCE_TEST_UV_EVICTION_ROOT"); root != "" {
		step, err := strconv.Atoi(os.Getenv("MYCE_TEST_UV_EVICTION_STEP"))
		if err != nil {
			t.Fatal(err)
		}
		c := &Cache{root: root}
		detached, err := c.detachUVDownloads(&evictionCheckpoint{
			Context: t.Context(), step: step, stop: killEviction,
		}, uvDownloadsKey)
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range detached[:step-len(detached)] {
			if err := c.removeEvictedDownload(path); err != nil {
				t.Fatal(err)
			}
		}
		killEviction()
		return
	}
	need(t, "uv")
	need(t, "python3")
	wheel := fixtureWheel(t, "fixture")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "fixture-1.0-py3-none-any.whl", time.Time{}, bytes.NewReader(wheel))
	}))
	defer server.Close()

	install := func(t *testing.T, cache string) {
		t.Helper()
		target := t.TempDir()
		cmd := exec.CommandContext(t.Context(), "uv", "pip", "install", "--no-config", "--no-deps", "--no-index",
			"--no-python-downloads", "--target", target, "fixture @ "+server.URL+"/fixture-1.0-py3-none-any.whl")
		cmd.Env = append(os.Environ(), "UV_OFFLINE=0", "UV_CACHE_DIR="+cache, "NO_PROXY=127.0.0.1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("uv install: %v\n%s", err, out)
		}
		cmd = exec.CommandContext(t.Context(), "python3", "-I", "-S", "-c",
			"import sys; sys.path.insert(0, sys.argv[1]); import fixture; assert fixture.__version__ == '1.0'", target)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("import after install: %v\n%s", err, out)
		}
	}

	for step := 0; ; step++ {
		root := t.TempDir()
		cache := filepath.Join(root, uvDownloadsKey)
		install(t, cache)
		entries, err := os.ReadDir(cache)
		if err != nil {
			t.Fatal(err)
		}
		buckets := len(slices.DeleteFunc(entries, func(e os.DirEntry) bool { return !uvDownloadData(e) }))
		if buckets <= 1 || !exists(filepath.Join(cache, "archive-v0")) {
			t.Fatalf("expected unpacked archive and index buckets, found %d cache entries", buckets)
		}
		if step >= 2*buckets {
			break
		}
		t.Run(strconv.Itoa(step), func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestInterruptedUVDownloadEviction$")
			cmd.Env = append(os.Environ(), "MYCE_TEST_UV_EVICTION_ROOT="+root, "MYCE_TEST_UV_EVICTION_STEP="+strconv.Itoa(step))
			if out, err := cmd.CombinedOutput(); err == nil || !bytes.Contains(out, []byte("interrupting eviction")) ||
				cmd.ProcessState.ExitCode() != -1 {
				t.Fatalf("expected killed eviction subprocess: %v\n%s", err, out)
			}
			if got := exists(filepath.Join(cache, "archive-v0")); got != (step < buckets) {
				t.Fatalf("archive present = %v at step %d", got, step)
			}
			c, _, _ := newCache(t)
			c.root = root
			release := c.HoldRecovered(nil)
			defer release()
			detached := c.evictedDownloadEntries()
			if want := min(step, 2*buckets-step); len(detached) != want {
				t.Fatalf("detached entries = %d, want %d", len(detached), want)
			}
			if step == buckets {
				all := c.Entries()
				var charged uint64
				for _, entry := range detached {
					if !slices.Contains(all, entry) {
						t.Fatalf("detached entry is missing from quota: %+v", entry)
					}
					charged += entry.Bytes
				}
				if charged == 0 {
					t.Fatal("detached wheel and indexes carry no quota charge")
				}
			}
			install(t, cache)
			if err := c.PruneRetired(t.Context()); err != nil {
				t.Fatal(err)
			}
			if left := c.evictedDownloadEntries(); len(left) != 0 {
				t.Fatalf("evicted downloads left after pruning during recovery: %v", left)
			}
		})
	}
}

type evictionCheckpoint struct {
	context.Context
	step int
	stop func()
}

func (c *evictionCheckpoint) Err() error {
	if c.step == 0 {
		c.stop()
	}
	c.step--
	return c.Context.Err()
}

func killEviction() {
	fmt.Fprintln(os.Stderr, "interrupting eviction")
	self, err := os.FindProcess(os.Getpid())
	if err != nil {
		panic(err)
	}
	if err := self.Kill(); err != nil {
		panic(err)
	}
}

func TestCancelledUVRemovalStillDeletesDetachedBuckets(t *testing.T) {
	c, _, _ := newCache(t)
	cache := filepath.Join(c.root, uvDownloadsKey)
	index := filepath.Join(cache, "wheels-v5", "index")
	archive := filepath.Join(cache, "archive-v0", "wheel")
	for _, path := range []string{index, archive, filepath.Join(cache, ".lock")} {
		mustWrite(t, path, []byte("content"), 0600)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := c.removeUVDownloads(&evictionCheckpoint{
		Context: ctx, step: 1, stop: cancel,
	}, uvDownloadsKey)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation after the first rename: %v", err)
	}
	if exists(index) || !exists(archive) || len(c.evictedDownloadEntries()) != 0 {
		t.Fatal("cancelled removal did not clean up exactly the detached index")
	}
}

func TestDetachedUVDownloadsKeepTheirChargeUntilDeleted(t *testing.T) {
	c, _, _ := newCache(t)
	cache := filepath.Join(c.root, uvDownloadsKey)
	target := t.TempDir()
	if err := os.MkdirAll(filepath.Dir(cache), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, cache); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	mustWrite(t, filepath.Join(target, ".lock"), nil, 0600)
	mustWrite(t, filepath.Join(target, "archive-v0", "wheel", "data"), []byte("archive"), 0600)
	detached, err := c.detachUVDownloads(t.Context(), uvDownloadsKey)
	if err != nil || len(detached) != 1 || filepath.Dir(detached[0]) != cache {
		t.Fatalf("expected archive to be detached inside the linked cache: %v, %v", detached, err)
	}
	if _, ok := c.uvDownloads(uvDownloadsKey); ok {
		t.Fatal("detached archive also counted as active downloads")
	}
	entries := c.evictedDownloadEntries()
	if len(entries) != 1 || entries[0].Bytes != 7 || entries[0].Volume != cache {
		t.Fatalf("want seven bytes charged to the linked cache volume, got %+v", entries)
	}
	// Simulate an interrupted unlink. A listing keeps the original
	// conservative charge without walking the shrinking tree again.
	if err := os.Remove(filepath.Join(detached[0], "wheel", "data")); err != nil {
		t.Fatal(err)
	}
	if got := c.evictedDownloadEntries(); !slices.Equal(got, entries) {
		t.Fatalf("listing changed the cached charge: %+v", got)
	}
	if err := c.pruneEvictedDownloads(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.evictedDownloadSizes.Load(detached[0]); ok || len(c.evictedDownloadEntries()) != 0 {
		t.Fatal("deleting the detached archive should clear its cached charge")
	}
}

func partialDownloads(t *testing.T, cache string) []string {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join(cache, ".tmp??????"))
	if err != nil {
		t.Fatal(err)
	}
	return dirs
}

func TestPruneRemovesOnlyUnownedPartialDownloads(t *testing.T) {
	c, _, _ := newCache(t)
	var partial, kept []string
	for _, key := range []string{uvDownloadsKey, publicUVDownloadsKey} {
		cache := filepath.Join(c.root, key)
		partial = append(partial, filepath.Join(cache, ".tmpAb3dE9", "pkg", "data"))
		kept = append(kept, filepath.Join(cache, ".lock"), filepath.Join(cache, "CACHEDIR.TAG"),
			filepath.Join(cache, "archive-v0", "wheel", "data"),
			filepath.Join(cache, "builds-v0", ".tmpAb3dE9", "data"), // uv's own bucket
			filepath.Join(cache, ".tmpAb3dE9-kept", "data"), filepath.Join(cache, ".tmpFile01"))
	}
	for _, path := range slices.Concat(partial, kept) {
		mustWrite(t, path, []byte("data"), 0600)
	}
	prune := func(ctx context.Context) {
		t.Helper()
		if err := c.PruneRetired(ctx); err != nil && ctx.Err() == nil {
			t.Fatal(err)
		}
	}
	check := func(when string, want bool) {
		t.Helper()
		for _, path := range partial {
			if exists(path) != want {
				t.Fatalf("%s: partial download present = %v, want %v", when, !want, want)
			}
		}
		for _, path := range kept {
			if !exists(path) {
				t.Fatalf("%s: removed %s", when, path)
			}
		}
	}

	release := c.HoldRecovered(nil)
	prune(t.Context())
	check("recovered attempt", true)
	release()

	c.packages.RLock() // a Prepare in progress, whatever its uv version
	prune(t.Context())
	check("install under way", true)
	c.packages.RUnlock()

	var locks []*os.File
	for _, key := range []string{uvDownloadsKey, publicUVDownloadsKey} {
		lock, err := os.Open(filepath.Join(c.root, key, ".lock"))
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if err := localfs.TrySharedLock(lock); err != nil {
			t.Fatal(err)
		}
		locks = append(locks, lock)
	}
	prune(t.Context())
	check("uv holds the cache", true)
	for _, lock := range locks {
		lock.Close()
	}

	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	prune(stopped)
	check("worker stopping", true)

	// An earlier worker stopped after the rename and before the delete.
	mustWrite(t, filepath.Join(c.root, "downloads", evictedDownloads+"old", ".tmpZzzzz9", "data"), nil, 0600)
	prune(t.Context())
	check("idle cache", false)
	if left, _ := filepath.Glob(filepath.Join(c.root, "downloads", evictedDownloads+"*")); len(left) != 0 {
		t.Fatalf("evicted downloads remain: %v", left)
	}
}

// Kill a real uv while it unpacks a wheel, then prune during and after a
// second install that shares its cache.
func TestPruneAfterInterruptedUVKeepsConcurrentInstall(t *testing.T) {
	need(t, "uv")
	c, _, _ := newCache(t)
	cache := filepath.Join(c.root, uvDownloadsKey)
	// Keep the first half larger than the stream buffers after compression.
	padding := make([]byte, 256<<10)
	rand.Read(padding)
	wheel := fixtureWheelWithMain(t, "fixture", "pass #"+base64.StdEncoding.EncodeToString(padding))
	// uv also creates short-lived temporary entries during cache setup.
	// Only an extracted wheel member proves the installer reached unpacking.
	unpacking := func(n int) bool {
		files, err := filepath.Glob(filepath.Join(cache, ".tmp??????", "fixture", "__init__.py"))
		if err != nil {
			t.Fatal(err)
		}
		return len(files) == n
	}
	finish := make(chan struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		_, _ = w.Write(wheel[:len(wheel)/2])
		w.(http.Flusher).Flush()
		select {
		case <-finish:
			_, _ = w.Write(wheel[len(wheel)/2:])
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	defer server.CloseClientConnections()
	install := func(target string, args ...string) *exec.Cmd {
		argv := append([]string{"pip", "install", "--no-config", "--no-deps", "--no-index", "--no-python-downloads", "--target", target}, args...)
		cmd := exec.CommandContext(t.Context(), "uv", append(argv, "fixture @ "+server.URL+"/fixture-1.0-py3-none-any.whl")...)
		// The release gate sets UV_OFFLINE, which also forbids loopback.
		// Only the explicit fixture URL is needed. The final invocation
		// passes --offline after the server has shut down.
		cmd.Env = append(os.Environ(), "UV_OFFLINE=0", "UV_CACHE_DIR="+cache, "NO_PROXY=127.0.0.1")
		cmd.Dir = t.TempDir()
		return cmd
	}

	// Start uv and return once n installs are unpacking. How long uv takes to
	// launch and find Python is up to the machine; only its exit is a failure.
	start := func(cmd *exec.Cmd, n int) <-chan error {
		t.Helper()
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			err := cmd.Wait()
			if err != nil {
				err = fmt.Errorf("%w\n%s", err, stderr.String())
			}
			done <- err
		}()
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for !unpacking(n) {
			select {
			case err := <-done:
				t.Fatalf("uv exited before download %d: %v", n, err)
			case <-tick.C:
			}
		}
		return done
	}

	interrupted := install(t.TempDir())
	killed := start(interrupted, 1)
	if err := interrupted.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-killed
	orphan := partialDownloads(t, cache)
	if len(orphan) != 1 {
		t.Fatalf("killed uv left %v, want one partial download", orphan)
	}

	live := start(install(t.TempDir()), 2)
	if err := c.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := partialDownloads(t, cache); len(got) != 2 {
		t.Fatalf("pruned under a live uv: %v remain", got)
	}
	close(finish)
	if err := <-live; err != nil {
		t.Fatalf("concurrent install: %v", err)
	}
	if got := partialDownloads(t, cache); !slices.Equal(got, orphan) {
		t.Fatalf("after the install: %v, want only %v", got, orphan)
	}

	if err := c.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := partialDownloads(t, cache); len(got) != 0 {
		t.Fatalf("interrupted download remains: %v", got)
	}
	server.Close()
	if out, err := install(t.TempDir(), "--offline").CombinedOutput(); err != nil {
		t.Fatalf("finished download was not reusable: %v\n%s", err, out)
	}
}
