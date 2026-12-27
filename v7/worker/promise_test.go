package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

// A job's declared disk stays its own while it runs, written or not and across
// a worker restart. A growing build once took all of it (#3966).
func TestGrowingBuildLeavesPromisedDisk(t *testing.T) {
	const mib = 1 << 20
	h := makeHarness(t)
	boot := func() contract.Sweeper {
		cfg := h.config()
		cfg.Sweeper = files.NewSweeper(64 * mib)
		h.bootWith(cfg)
		return cfg.Sweeper
	}
	id, err := localfs.Volume(h.root)
	if err != nil {
		t.Fatal(err)
	}
	var build contract.DiskReservation
	path := filepath.Join(h.root, "build")
	reserve := func(sweep contract.Sweeper) {
		t.Helper()
		var err error
		if build, err = sweep.Reserve(h.ctx, contract.DiskWrite{Path: path, Bytes: 8 * mib}); err != nil {
			t.Fatal(err)
		}
	}
	grow := func(bytes uint64) error { return files.Grow(h.ctx, build, map[string]uint64{path: bytes}) }
	remaining := func() uint64 {
		var n uint64
		for _, vol := range files.SampleWrites(h.w.cfg.Sweeper, []contract.DiskVolume{{ID: id, Roots: []string{h.root}}}) {
			for _, w := range vol.Writes {
				if w.Owner == ref1 {
					n += w.Remaining
				}
			}
		}
		return n
	}

	sweep := boot()
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.DiskBytes = 32 * mib })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	reserve(sweep)
	if err := grow(25 * mib); !errors.Is(err, files.ErrNoRoom) {
		t.Fatalf("the build took promised disk: %v", err)
	}
	if err := grow(20 * mib); err != nil {
		t.Fatalf("the build could not use the rest: %v", err)
	}

	dirs := h.runner.spec(0).Dirs
	if err := os.WriteFile(filepath.Join(dirs.Scratch, "half"), make([]byte, 16*mib), 0600); err != nil {
		t.Fatal(err)
	}
	h.until(func() bool { return remaining() == 16*mib }, true)
	if err := grow(5 * mib); !errors.Is(err, files.ErrNoRoom) {
		t.Fatalf("the build took the unwritten half: %v", err)
	}

	proc := h.runner.proc(0)
	h.runner.adopt[ref1] = proc
	h.stop()
	h.w.wg.Wait()
	reserve(boot())
	if err := grow(25 * mib); !errors.Is(err, files.ErrNoRoom) {
		t.Fatalf("the build took promised disk after a restart: %v", err)
	}
	h.until(func() bool { return remaining() == 16*mib }, true)

	// Its tree may still write when the next worker can't adopt it.
	delete(h.runner.adopt, ref1)
	h.stop()
	h.w.wg.Wait()
	reserve(boot())
	if !h.phase(ref1, contract.PhaseRecovering)() {
		t.Fatal("adopted")
	}
	h.until(func() bool { return remaining() == 16*mib }, true)
	if err := grow(25 * mib); !errors.Is(err, files.ErrNoRoom) {
		t.Fatalf("the build took promised disk from a job that may still run: %v", err)
	}
	if err := grow(20 * mib); err != nil {
		t.Fatalf("the preserved files count twice: %v", err)
	}
	h.runner.exited = func(c contract.Custody) bool { return c.Ref == ref1 }
	h.until(func() bool { return grow(16*mib) == nil }, true)
}

func TestAttemptBytesCountsAFileOnce(t *testing.T) {
	d := attemptDirs(t.TempDir(), "a")
	if err := makeDirs(d); err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(d.Scratch, "shard")
	if err := os.WriteFile(first, make([]byte, 1<<20), 0600); err != nil {
		t.Fatal(err)
	}
	want := attemptBytes(d)
	if err := os.Link(first, filepath.Join(d.Checkpoint, "save")); err != nil {
		t.Fatal(err)
	}
	if got := attemptBytes(d); got != want {
		t.Fatalf("a second name for the file made %d bytes into %d", want, got)
	}
	upper := filepath.Join(d.Root, ".myce-volatile", "scratch", "upper")
	if err := os.MkdirAll(upper, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(upper, "spill"), make([]byte, 1<<20), 0600); err != nil {
		t.Fatal(err)
	}
	if got := attemptBytes(d); got < want+1<<20 {
		t.Fatalf("volatile upper was not counted: %d, want at least %d", got, want+1<<20)
	}
}

// What an accepted launch will use stays until its stores hold it. Clearing the
// disk for one production launch once took its own image, or that of another.
func TestAcceptedLaunchKeepsWhatItWillUse(t *testing.T) {
	const mib = 1 << 20
	for _, c := range []struct {
		name    string
		lent    uint64
		peer    bool // another launch here already waits to use the other image
		private bool // it fetches its own input, so the cached one may go
		removed []string
		refused bool
	}{
		{name: "still short without the other image", lent: 20 * mib, refused: true},
		{name: "room without the other image", lent: 21 * mib, removed: []string{"other"}},
		{name: "the other image is spoken for", lent: 21*mib + 1, peer: true, refused: true},
		{name: "a private launch leaves the cached input", lent: 22 * mib, peer: true, private: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := makeHarness(t)
			sweep := files.NewSweeper(c.lent)
			images := &imageShelf{volume: h.root, sizes: map[string]uint64{"image": 10 * mib, "other": 6 * mib}}
			sweep.Register(images)
			stager := files.NewStager(filepath.Join(h.root, "inputs"), "", h.xfer, sweep)
			inputs := contract.FileManifest{"data": h.xfer.ref(strings.Repeat("x", 5*mib))}
			fetched := files.NewStager(filepath.Join(h.root, "inputs"), "", h.xfer, files.NewSweeper(0))
			if err := fetched.Prefetch(t.Context(), t.Context(), contract.Launch{Inputs: inputs}); err != nil {
				t.Fatal(err)
			}
			ref2, entered := contract.AttemptRef{Job: "job-2", Attempt: 1}, make(chan struct{}, 2)
			cfg := h.config()
			cfg.Sweeper, cfg.Stager, cfg.Envs = sweep, stager, stalledEnvs{entered: entered}
			h.bootWith(cfg)
			launch := func(ref contract.AttemptRef, image string, inputs contract.FileManifest) contract.Directive {
				return start(ref, func(l *contract.Launch) {
					l.Class, l.Inputs = "production", inputs
					if c.private {
						l.WorkerData = contract.WorkerDataEphemeral
					}
					l.Variant.Environment = &contract.EnvironmentRecipe{Key: "recipe of " + image, ImageKey: image}
				})
			}
			if c.peer {
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{launch(ref2, "other", nil)}})
				h.cycle()
				<-entered
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{launch(ref1, "image", inputs)}})
			h.cycle()
			if c.refused {
				h.until(h.phase(ref1, contract.PhaseRefused), false)
			} else {
				<-entered
			}
			if got := images.gone(); !slices.Equal(got, c.removed) {
				t.Fatalf("removed %v, want %v", got, c.removed)
			}
			if got := stager.Cached(); slices.Contains(got, contract.FileKey(inputs["data"])) == c.private {
				t.Fatalf("cached inputs: %v", got)
			}
		})
	}
}

// imageShelf is a store of images that knows no readers, as before Prepare.
type imageShelf struct {
	volume  string
	mu      sync.Mutex
	sizes   map[string]uint64
	removed []string
}

func (s *imageShelf) Entries() []contract.CacheEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []contract.CacheEntry
	for key, size := range s.sizes {
		used := time.Unix(1, 0)
		if key == "other" {
			used = time.Unix(2, 0) // the launch's own would go first
		}
		out = append(out, contract.CacheEntry{Key: key, Volume: s.volume, Bytes: size, LastUsed: used})
	}
	return out
}

func (s *imageShelf) Remove(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sizes, key)
	s.removed = append(s.removed, key)
	return nil
}

func (s *imageShelf) gone() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.removed)
}
