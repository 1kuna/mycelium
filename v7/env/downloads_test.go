package env

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

func TestUVDownloadSizeWithBracketsInCachePath(t *testing.T) {
	c := &Cache{root: filepath.Join(t.TempDir(), "cache[local]")}
	path := filepath.Join(c.root, uvDownloadsKey, "archive-v0", "wheel", "data")
	mustWrite(t, path, []byte("wheel"), 0600)
	entry, ok := c.uvDownloads(uvDownloadsKey)
	if !ok || entry.Bytes != 5 {
		t.Fatalf("download cache present = %t, bytes = %d, want 5 bytes", ok, entry.Bytes)
	}
}

func TestIdleUVDownloadsMakeRoomDuringAttemptRecovery(t *testing.T) {
	const mib = 1 << 20
	root := t.TempDir()
	sweep := files.NewSweeper(4 * mib)
	files.SetDisk(sweep, func(string) (uint64, uint64, error) {
		return 10 << 30, 20 << 30, nil
	})
	c := New(root, sweep, &stepRunner{}).(*Cache)
	cache := filepath.Join(root, uvDownloadsKey)
	download := filepath.Join(cache, "archive-v0", "wheel", "data")
	lockPath := filepath.Join(cache, ".lock")
	installed := filepath.Join(c.envDir("recovered"), "venv", "package")
	mustWrite(t, download, make([]byte, 2*mib), 0600)
	mustWrite(t, installed, make([]byte, 2*mib), 0600)
	mustWrite(t, lockPath, nil, 0600)
	release := c.HoldRecovered()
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
	if err := files.CheckHeadroom(ctx, sweep, root, mib); err == nil || !exists(download) {
		t.Fatalf("prefetch took room from an installer: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	if err := files.CheckHeadroom(ctx, sweep, root, mib); err != nil {
		t.Fatalf("prefetch could not reclaim idle downloads during recovery: %v", err)
	}
	if exists(download) || !exists(installed) || !exists(lockPath) {
		t.Fatal("sweep must remove only the idle download data")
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

	release := c.HoldRecovered()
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
