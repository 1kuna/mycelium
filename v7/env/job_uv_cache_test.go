//go:build linux || darwin

package env

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
)

// The fixture models a public lock, but the worker's uv fetches its wheel
// from loopback. Both the warm-up and the wrapper see the same registry URL.
type jobUVFixtureRunner struct {
	protectedRunner
	lock []byte
}

func (r *jobUVFixtureRunner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if err := os.WriteFile(filepath.Join(s.Workdir, "uv.lock"), r.lock, 0600); err != nil {
		return nil, err
	}
	s.Env["UV_OFFLINE"] = "0"
	s.Env["NO_PROXY"] = "127.0.0.1"
	return r.protectedRunner.Start(ctx, s)
}

func TestJobUVCacheNestedProject(t *testing.T) {
	if _, err := exec.LookPath("uv"); err != nil {
		if os.Getenv("CI") != "" || os.Getenv("MYCE_TEST_REQUIRE_UV") == "1" {
			t.Fatalf("uv is required for this test: %v", err)
		}
		t.Skip("requires uv")
	}
	need(t, "python3")
	root := t.TempDir()
	source, scratch := filepath.Join(root, "source"), filepath.Join(root, "scratch")
	project := filepath.Join(source, "subdir")
	for _, dir := range []string{project, scratch} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	wheel := fixtureWheel(t, "fixture")
	const wheelName = "fixture-1.0-py3-none-any.whl"
	var downloadedBytes atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=3600")
		switch r.URL.Path {
		case "/simple/fixture/":
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprintf(w, `<a href="/packages/%s#sha256=%x">%s</a>`, wheelName, sha256.Sum256(wheel), wheelName)
		case "/packages/" + wheelName:
			w.Header().Set("Content-Length", fmt.Sprint(len(wheel)))
			if r.Method == http.MethodGet {
				n, _ := w.Write(wheel)
				downloadedBytes.Add(int64(n))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	manifest := []byte(fmt.Sprintf(`[project]
name = "wrapper-fixture"
version = "1.0"
requires-python = ">=3.9"
dependencies = ["fixture==1.0"]

[[tool.uv.index]]
url = "%s/simple"
default = true
`, server.URL))
	mustWrite(t, filepath.Join(project, "pyproject.toml"), manifest, 0600)
	python := run(t, root, "python3", "-c", "import platform; print(platform.python_version())")
	wrapper := filepath.Join(source, "wrapper.sh")
	mustWrite(t, wrapper, []byte(`#!/bin/sh
export UV_PROJECT_ENVIRONMENT="$HOME/cache/venv"
exec uv run --locked --project subdir --python "$1" -- python -c 'import fixture'
`), 0700)
	runUV := func(cache, command string, args ...string) error {
		cmd := exec.CommandContext(t.Context(), command, args...)
		cmd.Dir = source
		cmd.Env = append(os.Environ(), "HOME="+t.TempDir(), "UV_CACHE_DIR="+cache, "UV_OFFLINE=0", "UV_PYTHON_DOWNLOADS=never",
			"UV_PYTHON_INSTALL_DIR="+filepath.Join(filepath.Dir(cache), "python"), "NO_PROXY=127.0.0.1")
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("%v: %s", err, out)
		}
		return nil
	}
	if err := runUV(filepath.Join(t.TempDir(), "uv"), "uv", "lock", "--project", "subdir", "--python", python); err != nil {
		t.Fatal(err)
	}
	lock, err := os.ReadFile(filepath.Join(project, "uv.lock"))
	if err != nil {
		t.Fatal(err)
	}
	// Replace only the source URLs used by the public provenance check.
	publicURLs := strings.NewReplacer(server.URL+"/simple", "https://pypi.org/simple",
		server.URL+"/packages", "https://files.pythonhosted.org/packages")
	recipe := contract.EnvironmentRecipe{LockFile: "subdir/uv.lock", Python: python, Files: map[string][]byte{
		"uv.lock": []byte(publicURLs.Replace(string(lock))), "pyproject.toml": []byte(publicURLs.Replace(string(manifest))),
	}}
	if !publicPythonRecipe(recipe) {
		t.Fatal("fixture lock did not qualify as public")
	}
	runner := &jobUVFixtureRunner{lock: lock}
	cache := newCacheWithClock(filepath.Join(root, "cache"), nil, runner, contract.SystemClock{})
	// The cache protocol gets coverage even on test filesystems without
	// reflinks. TestNativePublicClone covers the native copy operation.
	cache.public.cloneTree = func(ctx context.Context, source, dest string) string {
		if info, err := os.Stat(source); err == nil && info.IsDir() {
			return testCopyView(t)(ctx, source, dest)
		}
		body, err := os.ReadFile(source)
		if err == nil && os.WriteFile(dest, body, 0600) == nil {
			return "test"
		}
		return ""
	}
	req := contract.EnvRequest{Recipe: recipe}
	const parts = 4
	runParts := func(cacheForPart func(int) string) [parts]string {
		var caches [parts]string
		var group sync.WaitGroup
		for i := range parts {
			group.Go(func() {
				caches[i] = cacheForPart(i)
				if caches[i] == "" {
					t.Errorf("part %d got no cache", i)
					return
				}
				if err := runUV(filepath.Join(caches[i], "uv"), wrapper, python); err != nil {
					t.Errorf("part %d: %v", i, err)
				}
			})
		}
		group.Wait()
		return caches
	}
	downloadedBytes.Store(0)
	runParts(func(int) string { return t.TempDir() })
	cold := downloadedBytes.Swap(0)
	if want := int64(parts * len(wheel)); cold != want {
		t.Fatalf("four cold wrappers downloaded %d bytes, want %d", cold, want)
	}

	views := runParts(func(int) string { return cache.JobUVCache(t.Context(), req, scratch) })
	seed := downloadedBytes.Swap(0)
	if want := int64(len(wheel)); seed != want {
		t.Fatalf("four wrappers sharing a cold seed downloaded %d bytes, want %d", seed, want)
	}
	if t.Failed() {
		return
	}
	mustWrite(t, filepath.Join(views[0], "private"), []byte("job write"), 0600)
	for _, view := range views[1:] {
		if _, err := os.Stat(filepath.Join(view, "private")); !os.IsNotExist(err) {
			t.Fatalf("a separate job's cache sees the first job's write: %v", err)
		}
	}
	runParts(func(int) string { return cache.JobUVCache(t.Context(), req, scratch) })
	warm := downloadedBytes.Load()
	if warm != 0 {
		t.Fatalf("four warm wrappers downloaded %d bytes, want 0", warm)
	}
	t.Logf("four parts: %d bytes without a seed, %d with a cold seed, %d with a warm seed", cold, seed, warm)
	cache.public.cloneTree = func(context.Context, string, string) string { return "" }
	empty := cache.JobUVCache(t.Context(), req, scratch)
	if empty == "" || filepath.Dir(filepath.Dir(empty)) != scratch {
		t.Fatalf("non-cloning volume did not get a private cache path: %q", empty)
	}
	if _, err := os.Stat(empty); !os.IsNotExist(err) {
		t.Fatalf("non-cloning cache did not start empty: %v", err)
	}
	coldCache := newCacheWithClock(filepath.Join(root, "empty-cache"), nil, runner, contract.SystemClock{})
	req.AttemptOnly = true
	if cold := coldCache.JobUVCache(t.Context(), req, scratch); cold == "" {
		t.Fatal("attempt-only job did not get a private cache")
	}
	if got := len(runner.started()); got != 1 {
		t.Fatalf("fallback or attempt-only job ran another seed install: %d total", got)
	}
}
