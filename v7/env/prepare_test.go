package env

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// A release builds production's images before it takes over. Its worker must
// find them under their keys at startup, and only those it can use.
func TestWorkerAdoptsPreparedImages(t *testing.T) {
	root := t.TempDir()
	worker := func() *Cache {
		return NewWithProjectWheels(root, nil, &isolatingExecRunner{}, nil, nil).(*Cache)
	}
	before := NewWithProjectWheels(PreparedRoot(root), nil, &isolatingExecRunner{}, nil, nil).(*Cache)
	public, project := testImageRecipe(emptyWheelLock()), testImageRecipe(pythonRequirements("example @ https://example.invalid/example-1.tar.gz#sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n"))
	writeTestImage(t, before.public, public.Key)
	writeTestImage(t, before.project, project.Key)
	if err := before.project.recordBytes(project.Key, 42); err != nil {
		t.Fatal(err)
	}
	other := hash("an older build format")
	mustWrite(t, filepath.Join(before.project.envDir(other), markerFile), []byte(`{"key":"`+other+`","isolated_build":true}`), 0600)

	busy, err := LockPrepared(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockPrepared(root); !localfs.LockBusy(err) {
		t.Fatalf("a second preparation started: %v", err)
	}
	if err := worker().RecoverBuilds(t.Context()); err != nil || !exists(before.public.envDir(public.Key)) {
		t.Fatalf("the worker took images from a running preparation: %v", err)
	}
	busy.Close()

	c := worker()
	if err := c.RecoverBuilds(t.Context()); err != nil || !exists(before.project.envDir(project.Key)) {
		t.Fatalf("starting the worker waited for its images: %v", err)
	}
	// A launch that needs an image doesn't wait for the others, or build.
	act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: project, CacheOnly: true})
	if err != nil {
		t.Fatalf("a launch would build a prepared image: %v", err)
	}
	c.Release(act.Key)
	if exists(c.public.envDir(public.Key)) {
		t.Fatal("the launch waited for another image")
	}
	c.AdoptPrepared(t.Context())
	for _, r := range []contract.EnvironmentRecipe{public, project} {
		dir, _, err := CheckImage(t.Context(), root, r)
		if err != nil {
			t.Fatalf("image %s: %v", r.Key, err)
		}
		if b, err := os.ReadFile(filepath.Join(dir, imageConfig)); err != nil || !strings.HasPrefix(string(b), "home = "+dir+"/python/") {
			t.Errorf("the moved image names another interpreter: %q, %v", b, err)
		}
		act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true})
		if err != nil {
			t.Fatalf("a launch would build %s: %v", r.Key, err)
		}
		c.Release(act.Key)
	}
	if got := c.project.measuredBytes(project.Key); got != 42 {
		t.Errorf("learned size %d", got)
	}
	if _, _, err := CheckImage(t.Context(), root, contract.EnvironmentRecipe{Key: other}); !errors.Is(err, fs.ErrNotExist) || exists(PreparedRoot(root)) {
		t.Errorf("an unusable image stayed: %v", err)
	}
}

// Each of these once passed as ready.
func TestDamagedImageIsNeitherReadyNorAdopted(t *testing.T) {
	r := testImageRecipe(emptyWheelLock())
	lib := filepath.Join("venv", "lib", "python3.12", "site-packages")
	for name, damage := range map[string]func(dir string) error{
		"emptied package file": func(dir string) error { return os.Truncate(filepath.Join(dir, lib, "fixture.py"), 0) },
		"changed package file": func(dir string) error {
			return os.WriteFile(filepath.Join(dir, lib, "fixture.py"), []byte("value = 2\n"), 0)
		},
		"missing package":   func(dir string) error { return os.RemoveAll(filepath.Join(dir, lib)) },
		"empty interpreter": func(dir string) error { return os.Truncate(filepath.Join(dir, "venv", "bin", "python"), 0) },
		"unrunnable":        func(dir string) error { return os.Chmod(filepath.Join(dir, "venv", "bin", "python"), 0600) },
		"other base directory": func(dir string) error {
			return os.WriteFile(filepath.Join(dir, imageConfig), []byte("home = /usr/bin\n"), 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			c := NewWithProjectWheels(root, nil, &isolatingExecRunner{}, nil, nil).(*Cache)
			before := NewWithProjectWheels(PreparedRoot(root), nil, &isolatingExecRunner{}, nil, nil).(*Cache)
			if err := damage(writeTestImage(t, before.public, r.Key)); err != nil {
				t.Fatal(err)
			}
			if _, _, err := CheckImage(t.Context(), PreparedRoot(root), r); !DamagedImage(err) {
				t.Fatalf("a damaged image is ready: %v", err)
			}
			if err := c.RecoverBuilds(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true}); err == nil {
				t.Fatal("a launch took a damaged image")
			}
			c.AdoptPrepared(t.Context())
			if exists(c.public.envDir(r.Key)) || exists(PreparedRoot(root)) {
				t.Fatal("the worker kept a damaged image")
			}

			// A good copy replaces a damaged one in the worker's cache.
			writeTestImage(t, before.public, r.Key)
			if err := damage(writeTestImage(t, c.public, r.Key)); err != nil {
				t.Fatal(err)
			}
			if err := c.RecoverBuilds(t.Context()); err != nil {
				t.Fatal(err)
			}
			c.AdoptPrepared(t.Context())
			if _, _, err := CheckImage(t.Context(), root, r); err != nil {
				t.Fatalf("the worker kept its damaged image: %v", err)
			}
		})
	}
}
