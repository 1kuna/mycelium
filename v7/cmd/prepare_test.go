//go:build darwin || linux

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/runtime"
)

// The prepare command runs this binary again in a systemd unit, and the
// runtime runs it again for each build step.
func TestMain(m *testing.M) {
	runtime.RunChild()
	if len(os.Args) > 1 && os.Args[1] == "prepare" {
		os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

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
    environments: {app: {backend: uv, python: "3.12", lock_file: requirements.txt}}
    needs: {memory_gb: 0}
    execution: {main: {command: [python, -c, pass], environment: app}}
    check: [python, -c, pass]
    baselines: {'extension:fixture': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}
`, goruntime.GOOS, goruntime.GOARCH)}}
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	prepare := func() string {
		t.Helper()
		var out bytes.Buffer
		if code := run([]string{"prepare", "--config", config, "fixture@1"}, nil, io.MultiWriter(&out, t.Output()), t.Output()); code != 0 {
			t.Fatalf("exit %d", code)
		}
		if strings.Count(out.String(), " ready, ") != 1 {
			t.Fatalf("report %q", out.String())
		}
		return out.String()
	}
	key, how, _ := strings.Cut(prepare(), " ")
	if !strings.Contains(how, "built in") || !strings.Contains(prepare(), key+" ready") {
		t.Fatal("the second preparation lost the first one's image")
	}

	live := filepath.Join(n.CacheRoot, "environments")
	runner := runtime.New(runtime.Config{StateRoot: n.StateRoot, BuildDataRoot: n.CacheRoot, EnvironmentCache: live,
		PublicImages: env.PublicImageRoot(live), PrivateWheelCache: env.ProjectWheelCache(live)})
	cache := env.NewWithProjectWheels(live, files.NewSweeper(0), runner, nil, nil)
	if err := cache.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if out := prepare(); !strings.HasPrefix(out, key) || !strings.Contains(out, "already present") {
		t.Fatalf("after the switch: %q", out)
	}
	x, err = env.Register(x)
	if err != nil {
		t.Fatal(err)
	}
	vs, err := env.Variants(contract.Spec{Project: "customer", Extension: "fixture@1"}, &x)
	if err != nil {
		t.Fatal(err)
	}
	attempt := filepath.Join(root, "attempt")
	act, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: vs[0].Environment.SelectImage(), CacheOnly: true,
		ViewRoot: filepath.Join(attempt, "view"), PrivateRoot: filepath.Join(attempt, "private"), Logs: io.Discard})
	if err != nil {
		t.Fatalf("a production launch would build: %v", err)
	}
	act.CloseViews()
	cache.Release(act.Key)
}
