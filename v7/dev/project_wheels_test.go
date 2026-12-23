//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/runtime"
)

func TestProjectWheelUploadAndReuse(t *testing.T) {
	for _, command := range []string{"python3", "uv"} {
		if _, err := exec.LookPath(command); err != nil {
			t.Skipf("%s is unavailable", command)
		}
	}
	if !slices.ContainsFunc(runtime.Sandboxes(), func(name string) bool { return name == "bwrap" || name == "seatbelt" }) {
		t.Skip("the worker cannot isolate wheel images")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	root := t.TempDir()
	t.Chdir(root)
	path := filepath.Join(root, "example_pkg-1.0-py3-none-any.whl")
	python, err := exec.CommandContext(ctx, "python3", "-c", `
import base64, hashlib, sys, zipfile
dist = 'example_pkg-1.0.dist-info'
files = {
    'example_pkg/__init__.py': b'value = "pinned wheel"\n',
    dist + '/METADATA': b'Metadata-Version: 2.1\nName: example-pkg\nVersion: 1.0\n',
    dist + '/WHEEL': b'Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n',
}
with zipfile.ZipFile(sys.argv[1], 'w') as wheel:
    record = ''
    for name, content in files.items():
        wheel.writestr(name, content)
        digest = base64.urlsafe_b64encode(hashlib.sha256(content).digest()).decode().rstrip('=')
        record += f'{name},sha256={digest},{len(content)}\n'
    wheel.writestr(dist + '/RECORD', record + dist + '/RECORD,,\n')
print('.'.join(map(str, sys.version_info[:3])))
`, path).CombinedOutput()
	if err != nil {
		t.Fatalf("build fixture wheel: %v\n%s", err, python)
	}

	const token = "test-fleet"
	dev, err := start(Options{Root: root, Token: token, Workers: 1, MemoryGB: 8, Clock: &Clock{}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(dev.Handler)
	workCtx, stopWorkers := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- dev.Workers(workCtx, server.URL)
	}()
	t.Cleanup(func() {
		stopWorkers()
		<-done
		server.Close()
		if err := dev.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := ready(ctx, server.URL, token, 1, done); err != nil {
		t.Fatal(err)
	}

	t.Setenv("MYCE_QUEUE", server.URL)
	t.Setenv("MYCE_TOKEN", token)
	t.Setenv(contract.EnvJoin, "")
	var upload, stderr bytes.Buffer
	if code := cli.Main([]string{"file", "put", "--project", "alpha", "--wheel", path}, strings.NewReader(""), &upload, &stderr); code != 0 {
		t.Fatalf("wheel upload exit %d: %s", code, &stderr)
	}
	ref, err := client.Identify(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(upload.String(), ref.SHA256) {
		t.Fatalf("wheel upload receipt: %s", &upload)
	}
	c, err := client.New(client.Config{Queue: server.URL, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	if present, err := c.Has(ctx, ref); err != nil || present {
		t.Fatalf("project wheel reached the ordinary file store: present=%v err=%v", present, err)
	}
	lock := fmt.Sprintf(`lock-version = "1.0"
created-by = "uv"

[[packages]]
name = "example-pkg"
version = "1.0"
archive = {url = "https://myce.invalid/wheels/%d/%s", hashes = {sha256 = "%s"}}
`, ref.SizeBytes, filepath.Base(path), ref.SHA256)
	spec := contract.Spec{Name: "wheel test", Project: "alpha", WorkerData: contract.WorkerDataEphemeral,
		Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"fake"}}, MemoryGB: 1},
		Run:   contract.RunSpec{Command: []string{"python", "-c", "import example_pkg; assert example_pkg.value == 'pinned wheel'"}},
		Environment: contract.Environment{LockFile: "pylock.toml", Python: strings.TrimSpace(string(python)),
			Files: map[string][]byte{"pylock.toml": []byte(lock)}}}
	submit := func(s contract.Spec) contract.Job {
		t.Helper()
		job, err := c.Submit(ctx, s, "")
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	awaitDeletion := func(job contract.Job) contract.DeletionReceipt {
		t.Helper()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			current, err := c.Job(ctx, job.ID, "")
			if err != nil {
				t.Fatal(err)
			}
			if current.State.Terminal() && current.State != contract.StateSucceeded {
				t.Fatalf("job %s: %s (%s)", job.ID, current.State, current.Reason)
			}
			if receipt, ok := current.WorkerDataDeletions[1]; ok && receipt.Verified {
				if receipt.EnvironmentView != nil && (current.EnvironmentView == nil || *current.EnvironmentView != *receipt.EnvironmentView) {
					t.Fatalf("job status view = %+v, deletion receipt view = %+v", current.EnvironmentView, receipt.EnvironmentView)
				}
				return receipt
			}
			select {
			case <-ctx.Done():
				t.Fatalf("wheel job %s never reached verified deletion: %+v", job.ID, current)
			case <-ticker.C:
			}
		}
	}

	if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "source", "README.md"), []byte("test job"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "pylock.toml"), []byte(lock), 0600); err != nil {
		t.Fatal(err)
	}
	adapter := []byte(fmt.Sprintf(`project: alpha
entries:
  wheel:
    source: {directory: source}
    advanced: {worker_data: ephemeral}
    needs: {platform: fake, memory_gb: 1}
    environment: {lock_file: pylock.toml, python: "%s"}
    run:
      command: [python, -c, "import example_pkg; assert example_pkg.value == 'pinned wheel'"]
`, spec.Environment.Python))
	adapterPath := filepath.Join(root, "adapter.yaml")
	if err := os.WriteFile(adapterPath, adapter, 0600); err != nil {
		t.Fatal(err)
	}
	var entry bytes.Buffer
	stderr.Reset()
	if code := cli.Main([]string{"run", "--adapter", adapterPath, "--entry", "wheel"}, strings.NewReader(""), &entry, &stderr); code != 0 {
		t.Fatalf("entry submit exit %d: %s", code, &stderr)
	}
	var started struct {
		ID string `json:"job_id"`
	}
	if err := json.Unmarshal(entry.Bytes(), &started); err != nil || started.ID == "" {
		t.Fatalf("entry submission response: %s (%v)", &entry, err)
	}
	first := awaitDeletion(contract.Job{ID: started.ID})
	if first.EnvironmentView == nil || !slices.Equal(first.Retained, []string{contract.RetainedProjectEnvironment}) || len(first.RetainedArtifacts) != 1 {
		t.Fatalf("first wheel image receipt: %+v", first)
	}
	key := strings.TrimPrefix(first.RetainedArtifacts[0], "environment:sha256:")
	image := filepath.Join(root, "workers", "fake-1", "cache", "environments", "project-wheels", "envs-v2", key)
	before, err := os.Stat(image)
	if err != nil {
		t.Fatal(err)
	}
	// The queue needs the upload for a new build, so retaining the same
	// image directory, with a later view, proves that the warm run reused it.
	second := awaitDeletion(submit(spec))
	after, err := os.Stat(image)
	if err != nil || !os.SameFile(before, after) || second.EnvironmentView == nil ||
		second.EnvironmentView.Method != first.EnvironmentView.Method || !slices.Equal(first.RetainedArtifacts, second.RetainedArtifacts) {
		t.Fatalf("repeat wheel image receipt: %+v, image status: %v", second, err)
	}
	// Python wrote to each job's view, never to the image.
	vs, err := env.Variants(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if dir, _, err := env.CheckImage(ctx, filepath.Join(root, "workers", "fake-1", "cache", "environments"), vs[0].Environment.SelectImage()); err != nil || dir != image {
		t.Fatalf("the image changed after jobs used it: %s, %v", dir, err)
	}
	other := spec
	other.Project = "beta"
	var apiErr *contract.APIError
	if _, err := c.Submit(ctx, other, ""); !errors.As(err, &apiErr) ||
		apiErr.Code != "job_environment_invalid" || !strings.Contains(apiErr.Message, "upload the project wheel") {
		t.Fatalf("another project resolved an upload by hash: %v", err)
	}
	// An unrelated job on the same host cannot open the retained package.
	unrelated := other
	unrelated.Environment = contract.Environment{}
	unrelated.Run.Command = []string{"sh", "-c", "test ! -r \"$1/venv/pyvenv.cfg\"", "test", image}
	awaitDeletion(submit(unrelated))

	sdist := spec
	sdist.Environment.Files = map[string][]byte{"pylock.toml": []byte(strings.Replace(lock, "archive =", "sdist =", 1))}
	if _, err := c.Submit(ctx, sdist, ""); !errors.As(err, &apiErr) || apiErr.Code != "job_environment_invalid" {
		t.Fatalf("source distribution was admitted to the wheel-image path: %v", err)
	}
	t.Logf("first and repeat attempts reused one image via %s (repeat view %s)", second.EnvironmentView.Method, second.EnvironmentView.Duration)
}
