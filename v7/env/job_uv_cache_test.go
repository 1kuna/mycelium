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
	need(t, "uv")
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
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=3600")
		switch r.URL.Path {
		case "/simple/fixture/":
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprintf(w, `<a href="/packages/%s#sha256=%x">%s</a>`, wheelName, sha256.Sum256(wheel), wheelName)
		case "/packages/" + wheelName:
			w.Header().Set("Content-Length", fmt.Sprint(len(wheel)))
			if r.Method == http.MethodGet {
				downloads.Add(1)
			}
			_, _ = w.Write(wheel)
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
	uv := func(cache string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "uv", args...)
		cmd.Dir = source
		cmd.Env = append(os.Environ(), "UV_CACHE_DIR="+cache, "UV_OFFLINE=0", "UV_PYTHON_DOWNLOADS=never",
			"UV_PROJECT_ENVIRONMENT="+filepath.Join(t.TempDir(), "venv"), "NO_PROXY=127.0.0.1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("uv %s: %v\n%s", args[0], err, out)
		}
	}
	uv(t.TempDir(), "lock", "--project", "subdir", "--python", python)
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
	args := []string{"run", "--locked", "--project", "subdir", "--python", python, "--", "python", "-c", "import fixture"}
	downloads.Store(0)
	uv(t.TempDir(), args...)
	if cold := downloads.Load(); cold == 0 {
		t.Fatal("cold wrapper downloaded no wheel")
	} else {
		t.Logf("cold wrapper wheel requests: %d", cold)
	}

	first := cache.JobUVCache(t.Context(), req, scratch)
	if first == "" {
		t.Fatal("first job got no cache")
	}
	mustWrite(t, filepath.Join(first, "private"), []byte("job write"), 0600)
	second := cache.JobUVCache(t.Context(), req, scratch)
	if second == "" || first == second {
		t.Fatalf("second job did not get its own cache: %q", second)
	}
	if _, err := os.Stat(filepath.Join(second, "private")); !os.IsNotExist(err) {
		t.Fatalf("second job sees first job's write: %v", err)
	}
	if got := len(runner.started()); got != 1 {
		t.Fatalf("worker ran %d seed installs, want 1", got)
	}
	downloads.Store(0)
	uv(first, args...)
	uv(second, args...)
	if warm := downloads.Load(); warm != 0 {
		t.Fatalf("warm wrappers downloaded %d wheels, want 0", warm)
	}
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
