package env

import (
	"context"
	"errors"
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
	c.AdoptPrepared(t.Context())(t.Context())
	if !exists(before.public.envDir(public.Key)) {
		t.Fatal("the worker took images from a running preparation")
	}
	busy.Close()

	c = worker()
	if err := c.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	check := c.AdoptPrepared(t.Context())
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
			stop, cancel := context.WithCancel(t.Context())
			cancel()
			_, check := startAdopting(t, root)
			check(stop) // the next worker repeats it
			c, check := startAdopting(t, root)
			check(t.Context())
			if _, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true}); err == nil || exists(c.public.envDir(r.Key)) || exists(PreparedRoot(root)) {
				t.Fatalf("the worker kept a damaged image: %v", err)
			}

			// A good copy replaces a damaged one in the worker's cache.
			writeTestImage(t, before.public, r.Key)
			own := writeTestImage(t, c.public, r.Key)
			if err := errors.Join(damage(own), RecordDamaged(root, own)); err != nil {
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
	return c, c.AdoptPrepared(t.Context())
}

// A job keeps the image it runs from. Nothing waits for it, no launch starts
// from a damaged copy, and a good copy stays in service.
func TestRunningJobKeepsItsImage(t *testing.T) {
	r := testImageRecipe(emptyWheelLock())
	payload := filepath.Join("venv", "bin", "python")
	for _, tc := range []struct {
		name                    string
		own, damaged, ready, ok bool // ok: usable without a build after the job
		early                   bool // the job ends before the background check
	}{
		{name: "good copy and an extra one", own: true, ready: true, ok: true},
		{name: "copy the preparation found damaged", own: true, damaged: true, ok: true},
		{name: "damaged copy whose job ends during the check", own: true, damaged: true, ok: true, early: true},
		{name: "damaged after the preparation", damaged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := writeTestImage(t, NewPrepared(root, nil, &isolatingExecRunner{}).(*Cache).public, r.Key)
			if tc.own {
				dir = writeTestImage(t, NewWithProjectWheels(root, nil, &isolatingExecRunner{}, nil, nil).(*Cache).public, r.Key)
			}
			if tc.damaged {
				if err := os.WriteFile(filepath.Join(dir, payload), []byte("broken"), 0); err != nil {
					t.Fatal(err)
				}
				if tc.own {
					if err := RecordDamaged(root, dir); err != nil {
						t.Fatal(err)
					}
				}
			}
			other := testImageRecipe(pythonRequirements("example @ https://example.invalid/example-1.tar.gz#sha256=" + strings.Repeat("0", 64) + "\n"))
			writeTestImage(t, NewPrepared(root, nil, &isolatingExecRunner{}).(*Cache).project, other.Key)
			live := filepath.Join(root, publicCacheDir, envsDir, r.Key)
			c, check := startAdopting(t, root, r.Key)
			if !slices.Contains(c.Ready(contract.Inventory{}), other.Key) {
				t.Error("one image kept out another")
			}
			if tc.early {
				c.Release(r.Key)
				act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r}) // a build would panic
				if err != nil {
					t.Fatal(err)
				}
				c.Release(act.Key)
				check(t.Context())
				if _, _, err := CheckImage(t.Context(), root, r); err != nil {
					t.Error(err)
				}
				lock, err := LockPrepared(root)
				if err != nil {
					t.Fatalf("the worker kept the lock: %v", err)
				}
				lock.Close()
				return
			}
			before, err := os.Stat(live)
			if err != nil {
				t.Fatal(err)
			}
			check(t.Context())
			if after, err := os.Stat(filepath.Join(live, payload)); err != nil || after.Size() == 0 {
				t.Fatalf("the running job lost its files: %v", err)
			}
			if lock, err := LockPrepared(root); err != nil || PreparedUnchecked(root) {
				t.Fatalf("the takeover still waits: %v", err)
			} else {
				lock.Close()
			}
			if ready := slices.Contains(c.Ready(contract.Inventory{}), r.Key); ready != tc.ready {
				t.Errorf("ready %t", ready)
			}
			launch, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true})
			if (err == nil) != tc.ready {
				t.Errorf("second launch: %v", err)
			}
			c.Release(launch.Key)
			refused := func(beside string) {
				t.Helper()
				var refusal *contract.CauseError
				if _, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r}); !errors.As(err, &refusal) || refusal.Cause.DetailCode != contract.EnvironmentInUse {
					t.Errorf("preparation beside %s: %v", beside, err)
				}
			}
			if !tc.ready {
				refused("the running job")
			}

			c.Release(r.Key)
			if !tc.ok {
				return
			}
			if !tc.ready {
				lock, err := LockPrepared(root)
				if err != nil {
					t.Fatal(err)
				}
				refused("the next release's preparation")
				lock.Close()
			}
			act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r})
			if err != nil {
				t.Fatal("after the job:", err)
			}
			c.Release(act.Key)
			if _, _, err := CheckImage(t.Context(), root, r); err != nil {
				t.Error(err)
			}
			if after, err := os.Stat(live); tc.ready && (err != nil || !os.SameFile(before, after)) {
				t.Errorf("the good copy was replaced: %v", err)
			}
		})
	}
}
