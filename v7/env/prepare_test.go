package env

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// A release builds production's images before it takes over. Its worker must
// have them under their keys before it first checks in, unchanged, and only
// those it can use.
func TestWorkerAdoptsPreparedImages(t *testing.T) {
	root := t.TempDir()
	worker := func() *Cache {
		return NewWithProjectWheels(root, nil, &isolatingExecRunner{}, nil, nil).(*Cache)
	}
	before := NewPrepared(root, nil, &isolatingExecRunner{}).(*Cache)
	public, project := testImageRecipe(emptyWheelLock()), testImageRecipe(pythonRequirements("example @ https://example.invalid/example-1.tar.gz#sha256=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n"))
	config := map[string]os.FileInfo{}
	for r, c := range map[*contract.EnvironmentRecipe]*Cache{&public: before.public, &project: before.project} {
		info, err := os.Stat(filepath.Join(writeTestImage(t, c, r.Key), imageConfig))
		if err != nil {
			t.Fatal(err)
		}
		config[r.Key] = info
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
	c := worker()
	if err := c.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.AdoptPrepared()(t.Context())
	if !exists(before.public.envDir(public.Key)) {
		t.Fatal("the worker took images from a running preparation")
	}
	busy.Close()

	c = worker()
	if err := c.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	check := c.AdoptPrepared()
	for _, r := range []contract.EnvironmentRecipe{public, project} {
		// The check hasn't run, and launches already use the images.
		if !slices.Contains(c.Ready(contract.Inventory{}), r.Key) {
			t.Fatalf("image %s isn't ready at the first check-in", r.Key)
		}
		act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true})
		if err != nil {
			t.Fatalf("a launch would build %s: %v", r.Key, err)
		}
		c.Release(act.Key)
	}
	if !PreparedUnchecked(root) {
		t.Fatal("the images count as checked")
	}
	check(t.Context())
	if PreparedUnchecked(root) || exists(PreparedRoot(root)) {
		t.Error("the taken over folder stayed")
	}
	for _, r := range []contract.EnvironmentRecipe{public, project} {
		dir, _, err := CheckImage(t.Context(), root, r)
		if err != nil {
			t.Fatalf("image %s: %v", r.Key, err)
		}
		if b, err := os.ReadFile(filepath.Join(dir, imageConfig)); err != nil || !strings.HasPrefix(string(b), "home = "+dir+"/python/") {
			t.Errorf("the moved image names another interpreter: %q, %v", b, err)
		}
		if info, err := os.Stat(filepath.Join(dir, imageConfig)); err != nil || !os.SameFile(info, config[r.Key]) {
			t.Errorf("taking the image over rewrote a file in it: %v", err)
		}
	}
	if got := c.project.measuredBytes(project.Key); got != 42 {
		t.Errorf("learned size %d", got)
	}
	if _, _, err := CheckImage(t.Context(), root, contract.EnvironmentRecipe{Key: other}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("an unusable image stayed: %v", err)
	}
}

// Each of these once passed as ready.
func TestDamagedImageIsDropped(t *testing.T) {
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
			before := NewPrepared(root, nil, &isolatingExecRunner{}).(*Cache)
			if err := damage(writeTestImage(t, before.public, r.Key)); err != nil {
				t.Fatal(err)
			}
			if _, _, err := CheckImage(t.Context(), PreparedRoot(root), r); !DamagedImage(err) {
				t.Fatalf("a damaged image is ready: %v", err)
			}
			stopped, _ := startAdopting(t, root)
			stopped.preparedLock.Close() // before its check, which the next worker repeats
			c, check := startAdopting(t, root)
			check(t.Context())
			if _, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true}); err == nil || exists(c.public.envDir(r.Key)) || exists(PreparedRoot(root)) {
				t.Fatalf("the worker kept a damaged image: %v", err)
			}

			// A good copy replaces a damaged one in the worker's cache.
			writeTestImage(t, before.public, r.Key)
			if err := damage(writeTestImage(t, c.public, r.Key)); err != nil {
				t.Fatal(err)
			}
			_, check = startAdopting(t, root)
			if _, _, err := CheckImage(t.Context(), root, r); err != nil {
				t.Fatalf("the worker kept its damaged image: %v", err)
			}
			check(t.Context())
		})
	}
}

func startAdopting(t *testing.T, root string, held ...string) (*Cache, func(context.Context)) {
	t.Helper()
	c := NewWithProjectWheels(root, nil, &isolatingExecRunner{}, nil, nil).(*Cache)
	if err := c.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(held) > 0 {
		c.HoldRecovered(held...)
	}
	return c, c.AdoptPrepared()
}

// A job keeps the damaged image it runs from. No other job starts from it,
// and nothing calls it ready.
func TestRunningJobKeepsDamagedImage(t *testing.T) {
	r := testImageRecipe(emptyWheelLock())
	for _, survivor := range []bool{true, false} {
		t.Run(fmt.Sprintf("survivor=%t", survivor), func(t *testing.T) {
			root := t.TempDir()
			before := NewPrepared(root, nil, &isolatingExecRunner{}).(*Cache)
			source := writeTestImage(t, before.public, r.Key)
			live := filepath.Join(root, publicCacheDir, envsDir, r.Key)
			var held []string
			if survivor {
				// The job outlived the old worker, and a good copy waits.
				writeTestImage(t, NewWithProjectWheels(root, nil, &isolatingExecRunner{}, nil, nil).(*Cache).public, r.Key)
				held, source = []string{r.Key}, live
			}
			payload := filepath.Join("venv", "bin", "python")
			if err := os.WriteFile(filepath.Join(source, payload), []byte("broken"), 0); err != nil {
				t.Fatal(err)
			}
			c, check := startAdopting(t, root, held...)
			if !survivor {
				if _, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true}); err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan struct{})
			go func() { check(t.Context()); close(done) }()
			eventually(t, "the damaged copy is dropped", func() bool {
				_, _, err := FindImage(root, r)
				return errors.Is(err, fs.ErrNotExist) && !PreparedUnchecked(root)
			})
			if _, _, err := FindImage(PreparedRoot(root), r); (err == nil) != survivor {
				t.Errorf("prepared copy waiting: %v", err)
			}
			if b, err := os.ReadFile(filepath.Join(live, payload)); err != nil || string(b) != "broken" {
				t.Errorf("the running job lost its files: %q, %v", b, err)
			}
			if slices.Contains(c.Ready(contract.Inventory{}), r.Key) {
				t.Error("a damaged image is ready")
			}
			c.Release(r.Key)
			<-done
			if _, _, err := CheckImage(t.Context(), root, r); (err == nil) != survivor || !survivor && exists(live) {
				t.Errorf("after the job ended: %v", err)
			}
		})
	}
}
