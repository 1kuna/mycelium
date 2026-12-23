package env

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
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
	for _, dir := range []string{writeTestImage(t, before.public, public.Key), writeTestImage(t, before.project, project.Key)} {
		if err := os.MkdirAll(filepath.Join(dir, "venv", "lib", "python3.12", "site-packages"), 0700); err != nil {
			t.Fatal(err)
		}
	}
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
	if err := c.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, r := range []contract.EnvironmentRecipe{public, project} {
		if _, err := CheckImage(t.Context(), root, r); err != nil {
			t.Errorf("image %s: %v", r.Key, err)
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
	if _, err := CheckImage(t.Context(), root, contract.EnvironmentRecipe{Key: other}); !errors.Is(err, fs.ErrNotExist) || exists(PreparedRoot(root)) {
		t.Errorf("an unusable image stayed: %v", err)
	}
}
