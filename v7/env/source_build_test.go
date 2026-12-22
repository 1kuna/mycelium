//go:build darwin || linux

package env

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// The extension cache is HOME for its setup command, which shares uv's cache
// with managed builds. Its contents belong to the extension.
func TestBuildConfigPreservesExistingFiles(t *testing.T) {
	home, user := t.TempDir(), filepath.Join(t.TempDir(), "user.cfg")
	config := filepath.Join(home, ".pydistutils.cfg")
	c := newCacheAt(t.TempDir(), nil, &execRunner{}, nil)
	setup := func() {
		t.Helper()
		var output installerOutput
		if _, err := c.exec(t.Context(), []string{"/bin/sh", "-c", "exit 0"}, home, nil, nil, nil, true,
			contract.EnvRequest{}, 0, &output, "", nil, "", contract.OverlaySetup); err != nil {
			t.Fatal(err)
		}
	}
	setup()
	if got, err := os.ReadFile(config); err != nil || string(got) != forceSourceBuilds {
		t.Fatalf("setup ran without the build config: %q, %v", got, err)
	}
	if err := os.Remove(config); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(user, config); err != nil {
		t.Fatal(err)
	}
	setup() // a dangling link must not create its target
	if _, err := os.Lstat(user); !os.IsNotExist(err) {
		t.Fatalf("followed a link out of the build's home: %v", err)
	}
	if target, err := os.Readlink(config); err != nil || target != user {
		t.Fatalf("replaced an existing entry: %q, %v", target, err)
	}
}

// Kill uv partway through each copy setuptools makes, then install the same
// commit again from the same shared cache.
func TestInterruptedSourceBuildIsNotReused(t *testing.T) {
	if os.Getenv("MYCE_TEST_REAL_UV") != "1" {
		t.Skip("requires uv, git, and public package downloads")
	}
	const setup = `import os, signal, setuptools, distutils.file_util as f
copy = f._copy_file_contents
def interrupted(src, dst, *a, **k):
    wheel = "bdist." in str(dst)
    if src.endswith("payload.py") and wheel == ("STAGE" == "wheel") and not os.path.exists("KILLED"):
        open("KILLED", "w").close()
        open(dst, "wb").write(open(src, "rb").read(16384))
        os.kill(os.getppid(), signal.SIGKILL)
        os._exit(1)
    return copy(src, dst, *a, **k)
f._copy_file_contents = interrupted
setuptools.setup(name="demo", version="1", packages=["demo"])
`
	payload := bytes.Repeat([]byte("# x\n"), 15000)
	for _, stage := range []string{"build", "wheel"} {
		t.Run(stage, func(t *testing.T) {
			src, killed := t.TempDir(), filepath.Join(t.TempDir(), "killed")
			script := strings.NewReplacer("STAGE", stage, "KILLED", killed).Replace(setup)
			mustWrite(t, filepath.Join(src, "setup.py"), []byte(script), 0600)
			mustWrite(t, filepath.Join(src, "pyproject.toml"), []byte("[build-system]\nrequires = [\"setuptools==80.9.0\"]\nbuild-backend = \"setuptools.build_meta\"\n"), 0600)
			mustWrite(t, filepath.Join(src, "demo", "__init__.py"), nil, 0600)
			mustWrite(t, filepath.Join(src, "demo", "payload.py"), payload, 0600)
			run(t, src, "git", "init", "-q")
			run(t, src, "git", "add", ".")
			run(t, src, "git", "-c", "user.name=x", "-c", "user.email=x@example.com", "commit", "-qm", "x")
			lock := "demo @ git+file://" + src + "@" + run(t, src, "git", "rev-parse", "HEAD") + "\n"

			c, _, _ := newCache(t)
			r := contract.EnvironmentRecipe{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
				Files: map[string][]byte{"requirements.txt": []byte(lock)}}
			r.Key = RecipeKey(r)
			var logs bytes.Buffer
			if _, err := c.build(t.Context(), r, contract.EnvRequest{}, &logs, nil); err == nil {
				t.Fatal("the first build was not interrupted")
			}
			if _, err := os.Stat(killed); err != nil {
				t.Fatalf("the first build failed before the copy: %v\n%s", err, logs.Bytes())
			}
			if _, err := c.build(t.Context(), r, contract.EnvRequest{}, &logs, nil); err != nil {
				t.Fatalf("%v\n%s", err, logs.Bytes())
			}
			got, err := os.ReadFile(filepath.Join(c.envDir(r.Key), "venv", "lib", "python3.12", "site-packages", "demo", "payload.py"))
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("installed %d of %d bytes: %v", len(got), len(payload), err)
			}
		})
	}
}
