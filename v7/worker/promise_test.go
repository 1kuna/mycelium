package worker

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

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
}
