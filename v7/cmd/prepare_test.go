//go:build darwin || linux

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/runtime"
)

// The whole switch with real uv: build beside an installed worker's cache,
// start the next worker on it, and find nothing left to build.
func TestPrepareBeforeSwitch(t *testing.T) {
	if os.Getenv("MYCE_TEST_REAL_UV") != "1" {
		t.Skip("requires public package downloads")
	}
	root := t.TempDir()
	x := contract.Extension{Name: "fixture", Version: "1", Files: map[string][]byte{
		"requirements.txt": []byte("docopt-ng==0.9.0\npygments==2.19.2\n"),
		"in.txt":           []byte("same\n"), "out.txt": []byte("same\n"),
		"extension.yaml": fmt.Appendf(nil, `name: fixture
version: "1"
purpose: test
variants:
  - target: {os: %s, arch: %s, platform: cpu}
    environments: {app: {backend: uv, python: "3.12.8", lock_file: requirements.txt}}
    needs: {memory_gb: 0}
    execution: {main: {command: [python, -c, pass], environment: app}}
    check: [python, -c, pass]
    baselines: {'extension:fixture': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}
`, goruntime.GOOS, goruntime.GOARCH)}}
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/status" {
			_, _ = io.WriteString(w, `{"machines":[{"id":"fixture","sample":{"disk":[{"cache_root":true,"writes":[{"remaining":1048576}]}]}}]}`)
			return
		}
		if r.URL.Path != "/api/extensions/fixture@1" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(x)
	}))
	defer queue.Close()
	n := contract.NodeConfig{Host: "fixture", Queue: queue.URL, Credentials: filepath.Join(root, "credentials"),
		StateRoot: filepath.Join(root, "state"), CacheRoot: filepath.Join(root, "cache"), Path: os.Getenv("PATH")}
	if os.Getenv("MYCE_TEST_USER_SYSTEMD") == "1" {
		n.Slice = "myce-worker.service"
	}
	config := filepath.Join(root, "config.json")
	data, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{config: data, n.Credentials: []byte(contract.EnvToken + "=fixture\n")} {
		if err := os.WriteFile(name, body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(n.StateRoot, 0700); err != nil {
		t.Fatal(err)
	}
	prepare := func(flags ...string) string {
		t.Helper()
		var out bytes.Buffer
		if code := run(append(append([]string{"prepare", "--config", config}, flags...), "fixture@1"), nil, io.MultiWriter(&out, t.Output()), t.Output()); code != 0 {
			t.Fatalf("exit %d", code)
		}
		if strings.Count(out.String(), " ready, ") != 1 {
			t.Fatalf("report %q", out.String())
		}
		return out.String()
	}
	live := filepath.Join(n.CacheRoot, "environments")
	if err := os.MkdirAll(live, 0700); err != nil {
		t.Fatal(err)
	}
	var checks sync.WaitGroup
	start := func() contract.Environments {
		t.Helper()
		runner := runtime.New(runtime.Config{Installed: true, StateRoot: n.StateRoot, EnvironmentEntryParents: env.EnvironmentEntryParents(live), BuildDataRoot: n.CacheRoot, EnvironmentCache: live,
			PublicImages: env.PublicImageRoot(live), PrivateWheelCache: env.ProjectWheelCache(live)})
		cache := env.NewWithProjectWheels(live, files.NewSweeper(0), runner, nil, nil)
		if err := cache.RecoverBuilds(t.Context()); err != nil {
			t.Fatal(err)
		}
		// What the hourly maintenance does. On an installed Mac it sets permissions.
		if err := cache.PruneRetired(t.Context()); err != nil {
			t.Fatal(err)
		}
		check := cache.(*env.Cache).AdoptPrepared(t.Context())
		checks.Go(func() { check(t.Context()) })
		return cache
	}
	start()
	key, how, _ := strings.Cut(prepare(), " ")
	if !strings.Contains(how, "built in") || !strings.Contains(prepare(), key+" ready") {
		t.Fatal("the second preparation lost the first one's image")
	}

	// Damage to a finished image is caught by the next check and repaired.
	module, err := filepath.Glob(filepath.Join(env.PreparedRoot(live), "*", "envs-v2", key, "venv", "lib", "python*", "site-packages", "docopt", "__init__.py"))
	if err != nil || len(module) != 1 {
		t.Fatalf("prepared package: %v, %v", module, err)
	}
	if err := os.Truncate(module[0], 0); err != nil {
		t.Fatal(err)
	}
	if out := prepare(); !strings.HasPrefix(out, key) || !strings.Contains(out, "built in") {
		t.Fatalf("a damaged image is ready: %q", out)
	}
	// The import check in docs/operations.md, before the image has moved.
	site := filepath.Dir(filepath.Dir(module[0]))
	base, err := filepath.Glob(filepath.Join(site, "..", "..", "..", "..", "python", "*", "bin", "python3"))
	if err != nil || len(base) != 1 {
		t.Fatalf("prepared interpreter: %v, %v", base, err)
	}
	if out, err := exec.CommandContext(t.Context(), base[0], "-B", "-c", "import site, sys; site.addsitedir(sys.argv[1]); import docopt, pygments", site).CombinedOutput(); err != nil {
		t.Fatalf("prepared packages don't import: %v\n%s", err, out)
	}

	cache := start()
	if out := prepare("--adopted"); !strings.HasPrefix(out, key) || !strings.Contains(out, "in the worker's cache") {
		t.Fatalf("after the switch: %q", out)
	}
	checks.Wait() // it still deletes the emptied folder
	// A worker that stopped before its check leaves this. Nobody is reading it.
	unchecked := filepath.Join(filepath.Dir(env.PublicImageRoot(env.PreparedRoot(live))), "unchecked", key)
	if err := errors.Join(os.MkdirAll(filepath.Dir(unchecked), 0700), os.WriteFile(unchecked, nil, 0600)); err != nil {
		t.Fatal(err)
	}
	if code := run([]string{"prepare", "--config", config, "--adopted", "fixture@1"}, nil, t.Output(), t.Output()); code == 0 {
		t.Fatal("an unchecked environment passed")
	}
	if err := os.RemoveAll(env.PreparedRoot(live)); err != nil {
		t.Fatal(err)
	}
	x, err = env.Register(x)
	if err != nil {
		t.Fatal(err)
	}
	vs, err := env.Variants(contract.Spec{Project: "customer", Extension: "fixture@1"}, &x)
	if err != nil {
		t.Fatal(err)
	}
	recipe := vs[0].Environment.SelectImage()
	act, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe, CacheOnly: true})
	if err != nil {
		t.Fatalf("a production launch would build: %v", err)
	}
	cache.Release(act.Key)
	// Python 3.12.8 is one of the releases that need their base directory.
	dir, _, err := env.CheckImage(t.Context(), live, recipe)
	if err != nil {
		t.Fatal(err)
	}
	own := filepath.Join(root, "own")
	for _, argv := range [][]string{{filepath.Join(dir, "venv", "bin", "python"), "-B", "-c", "import docopt, pygments"},
		{filepath.Join(dir, "venv", "bin", "python"), "-B", "-m", "venv", "--without-pip", own}, {filepath.Join(own, "bin", "python"), "-c", "import json"}} {
		if out, err := exec.CommandContext(t.Context(), argv[0], argv[1:]...).CombinedOutput(); err != nil {
			t.Fatalf("%q: %v\n%s", argv, err, out)
		}
	}
	start()
	checks.Wait()
	// An earlier check failed. This one passes, so its record must go.
	if err := env.RecordDamaged(live, dir); err != nil {
		t.Fatal(err)
	}
	if out := prepare(); !strings.HasPrefix(out, key) || !strings.Contains(out, "already present: "+dir) {
		t.Fatalf("after use and a restart: %q", out)
	}
	if _, err := os.Stat(filepath.Join(env.PreparedRoot(live), "damaged", key)); !os.IsNotExist(err) {
		t.Fatalf("a good copy is still recorded as damaged: %v", err)
	}
}
