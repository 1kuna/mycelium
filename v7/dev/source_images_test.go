//go:build darwin || linux

package dev

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/runtime"
)

// This runtime canary downloads uv's managed Python once into a disposable
// image. The packages, Git server, queue and worker all use local fixtures.
func TestEphemeralSourceImageReuse(t *testing.T) {
	if os.Getenv("MYCE_TEST_SOURCE_IMAGES") != "1" {
		t.Skip("set MYCE_TEST_SOURCE_IMAGES=1 to run the managed-Python canary")
	}
	if !slices.ContainsFunc(runtime.Sandboxes(), func(name string) bool { return name == "bwrap" || name == "seatbelt" }) {
		t.Skip("no isolated build runtime")
	}
	for _, tool := range []string{"uv", "git"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is unavailable", tool)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	fixture := t.TempDir()
	gitPackage := filepath.Join(fixture, "git-demo")
	if err := os.Mkdir(gitPackage, 0700); err != nil {
		t.Fatal(err)
	}
	run := func(dir, exe string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, exe, args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", exe, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(file string, data []byte) {
		t.Helper()
		if err := os.WriteFile(file, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	manifest := func(name string) []byte {
		return []byte(fmt.Sprintf("[build-system]\nrequires = []\nbuild-backend = 'fixture'\nbackend-path = ['.']\n[project]\nname = %q\nversion = '1.0'\n", name))
	}
	backend := func(name string) []byte {
		return []byte(fmt.Sprintf(`
import base64
import hashlib
import os
import zipfile

NAME = %q

def build_wheel(wheel_directory, config_settings=None, metadata_directory=None):
    dist = NAME + "-1.0.dist-info"
    filename = NAME + "-1.0-py3-none-any.whl"
    files = {
        NAME + "/__init__.py": b"VALUE = 42\n",
        dist + "/METADATA": ("Metadata-Version: 2.1\nName: " + NAME + "\nVersion: 1.0\n").encode(),
        dist + "/WHEEL": b"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    records = []
    with zipfile.ZipFile(os.path.join(wheel_directory, filename), "w") as wheel:
        for path, data in files.items():
            wheel.writestr(path, data)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip("=")
            records.append(f"{path},sha256={digest},{len(data)}")
        wheel.writestr(dist + "/RECORD", "\n".join(records + [dist + "/RECORD,,", ""]))
    return filename
`, name))
	}
	write(filepath.Join(gitPackage, "pyproject.toml"), manifest("git_demo"))
	write(filepath.Join(gitPackage, "fixture.py"), backend("git_demo"))
	run(gitPackage, "git", "init", "-q")
	run(gitPackage, "git", "add", ".")
	run(gitPackage, "git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
		"-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
	commit := run(gitPackage, "git", "rev-parse", "HEAD")
	run(gitPackage, "git", "update-server-info")

	var archive bytes.Buffer
	gz := gzip.NewWriter(&archive)
	tr := tar.NewWriter(gz)
	for name, data := range map[string][]byte{
		"pyproject.toml": manifest("archive_demo"), "fixture.py": backend("archive_demo"),
	} {
		if err := tr.WriteHeader(&tar.Header{Name: "archive_demo-1.0/" + name, Mode: 0600, Size: int64(len(data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tr.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	write(filepath.Join(fixture, "archive_demo-1.0.tar.gz"), archive.Bytes())

	sources := httptest.NewServer(http.FileServer(http.Dir(fixture)))
	defer sources.Close()
	projectManifest := []byte(fmt.Sprintf(`[project]
name = "source-image-fixture"
version = "1.0"
requires-python = ">=3.12,<3.13"
dependencies = [
    "git-demo @ git+%s/git-demo/.git@%s",
    "archive-demo @ %s/archive_demo-1.0.tar.gz",
]
`, sources.URL, commit, sources.URL))
	archiveURL := sources.URL + "/archive_demo-1.0.tar.gz"
	lock := []byte(fmt.Sprintf(`version = 1
revision = 3
requires-python = ">=3.12, <3.13"

[[package]]
name = "archive-demo"
version = "1.0"
source = { url = %[1]q }
sdist = { url = %[1]q, hash = "sha256:%[2]x", size = %[3]d }

[[package]]
name = "git-demo"
version = "1.0"
source = { git = %[4]q }

[[package]]
name = "source-image-fixture"
version = "1.0"
source = { virtual = "." }
dependencies = [{ name = "archive-demo" }, { name = "git-demo" }]
`, archiveURL, sha256.Sum256(archive.Bytes()), archive.Len(), sources.URL+"/git-demo/.git?rev="+commit+"#"+commit))

	root := t.TempDir()
	const token = "test-fleet"
	dev, err := start(Options{Root: root, Token: token, Workers: 1, MemoryGB: 8, Clock: &Clock{}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(dev.Handler)
	workCtx, stopWorkers := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- dev.Workers(workCtx, server.URL) }()
	stopAndWait := sync.OnceFunc(func() {
		stopWorkers()
		<-done
	})
	t.Cleanup(func() {
		stopAndWait()
		server.Close()
		if err := dev.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := ready(ctx, server.URL, token, 1, done); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(client.Config{Queue: server.URL, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	spec := contract.Spec{
		Name: "source image fixture", Project: "fixture", WorkerData: contract.WorkerDataEphemeral,
		Needs:       contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"fake"}}, MemoryGB: 1},
		Run:         contract.RunSpec{Command: []string{"python", "-c", "import git_demo, archive_demo; assert git_demo.VALUE == archive_demo.VALUE == 42"}},
		Environment: contract.Environment{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{"uv.lock": lock, "pyproject.toml": projectManifest}},
	}
	attempt := func(spec contract.Spec) contract.DeletionReceipt {
		t.Helper()
		job, err := c.Submit(ctx, spec, "")
		if err != nil {
			t.Fatal(err)
		}
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			current, err := c.Job(ctx, job.ID, "")
			if err != nil {
				t.Fatal(err)
			}
			if current.State.Terminal() && current.State != contract.StateSucceeded {
				t.Fatalf("job %s: %s (%s), cause=%+v", job.ID, current.State, current.Reason, current.ExecutionCause)
			}
			if receipt, ok := current.WorkerDataDeletions[1]; ok && receipt.Verified {
				return receipt
			}
			select {
			case <-ctx.Done():
				t.Fatalf("source job did not reach verified deletion: %s: %s, cause=%+v preparation=%+v", current.State, current.Reason, current.ExecutionCause, current.EnvironmentPreparation)
			case <-ticker.C:
			}
		}
	}
	first := attempt(spec)
	if first.EnvironmentView == nil || len(first.IsolatedEnvironments) != 1 || !slices.Contains(first.Retained, contract.RetainedProjectEnvironment) {
		t.Fatalf("first source image receipt: %+v", first)
	}
	// The extra comment gives the sidecar an independent frozen image key.
	// The main command waits for a marker the sidecar writes after importing
	// packages from its own environment.
	extension := contract.Extension{Files: map[string][]byte{
		"extension.yaml": fmt.Appendf(nil, `name: source-fixture
version: "1"
purpose: verify source-built main and sidecar environments
variants:
  - target: {os: %s, arch: %s, platform: fake}
    needs: {memory_gb: 1}
    environments:
      main: {lock_file: main/uv.lock, python: '3.12'}
      side: {lock_file: side/uv.lock, python: '3.12'}
    setup: ['{env.main.python}', '{extension}/setup.py']
    execution:
      main:
        environment: main
        command: ['{env.main.python}', '{extension}/main.py', '{cache}/setup-ready']
      sidecars:
        - name: side
          environment: side
          command: ['{env.side.python}', '{extension}/side.py']
`, goruntime.GOOS, goruntime.GOARCH),
		"main/pyproject.toml": projectManifest,
		"main/uv.lock":        lock,
		"side/pyproject.toml": projectManifest,
		"side/uv.lock":        append(bytes.Clone(lock), []byte("\n# sidecar image\n")...),
		"setup.py": []byte(`import pathlib
import archive_demo, git_demo

assert archive_demo.VALUE == git_demo.VALUE == 42
pathlib.Path("setup-ready").touch()
`),
		"main.py": []byte(`import pathlib, sys, time
import archive_demo, git_demo

assert archive_demo.VALUE == git_demo.VALUE == 42
assert pathlib.Path(sys.argv[1]).is_file()
for _ in range(100):
    if pathlib.Path("side-ready").exists():
        break
    time.sleep(0.05)
else:
    raise RuntimeError("sidecar did not run from its image")
`),
		"side.py": []byte(`import pathlib, time
import archive_demo, git_demo

assert archive_demo.VALUE == git_demo.VALUE == 42
pathlib.Path("side-ready").touch()
time.sleep(60)
`),
	}}
	if err := c.Call(ctx, http.MethodPost, "/api/extensions", extension, nil); err != nil {
		t.Fatal(err)
	}
	extensionSpec := contract.Spec{
		Name: "two source image fixture", Project: spec.Project, WorkerData: contract.WorkerDataEphemeral,
		Extension: "source-fixture@1", Needs: spec.Needs,
	}
	withSidecar := attempt(extensionSpec)
	if len(withSidecar.IsolatedEnvironments) != 2 || !slices.Contains(withSidecar.IsolatedEnvironments, first.IsolatedEnvironments[0]) {
		t.Fatalf("extension source image receipt: %+v", withSidecar)
	}
	// The source server is now unreachable. A rebuild cannot succeed.
	sources.Close()
	warm := time.Now()
	second := attempt(spec)
	if second.EnvironmentView == nil || !slices.Equal(first.IsolatedEnvironments, second.IsolatedEnvironments) ||
		!slices.Equal(first.RetainedArtifacts, second.RetainedArtifacts) {
		t.Fatalf("repeat source image receipt: %+v", second)
	}
	t.Logf("reused isolated image via %s, warm submit to deletion %s", second.EnvironmentView.Method, time.Since(warm))
	secondExtension := attempt(extensionSpec)
	if !slices.Equal(withSidecar.IsolatedEnvironments, secondExtension.IsolatedEnvironments) {
		t.Fatalf("repeat extension source image receipt: %+v", secondExtension)
	}

	// Use the queue's protection after all jobs finish, against the actual
	// worker images. Stop the disposable worker before opening its cache.
	stopAndWait()
	checkin, err := c.Checkin(ctx, contract.Checkin{Machine: "trim-fixture", Session: "trim-session", Inventory: &contract.Inventory{
		Kind: contract.MachineKind{OS: goruntime.GOOS, Arch: goruntime.GOARCH},
	}})
	if err != nil {
		t.Fatal(err)
	}
	cacheRoot := filepath.Join(root, "workers", "fake-1", "cache", "environments")
	sweep := files.NewSweeper(0)
	env.NewWithProjectWheels(cacheRoot, sweep, nil, nil, nil)
	sweep.SetNeeded(checkin.Needed)
	if err := sweep.Trim(ctx, cacheRoot, true); err != nil {
		t.Fatal(err)
	}
	for _, key := range withSidecar.IsolatedEnvironments {
		if !env.IsolatedEnvironmentRetained(cacheRoot, key) {
			t.Errorf("registered source image %s did not survive trim between jobs", key)
		}
	}
}
