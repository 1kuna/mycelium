//go:build darwin || linux

package worker

import (
	"context"
	"errors"
	"io/fs"
	"mycelium/v7/contract"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

type onePassSweeper struct {
	fakeSweeper
	done context.CancelFunc
}

func (s onePassSweeper) Reserve(context.Context, string, uint64) (contract.DiskReservation, error) {
	s.done()
	return fakeDiskReservation{}, nil
}

func TestMaintenanceRetiresOnlyR677WorkerCaches(t *testing.T) {
	h := newHarness(t)
	base, err := filepath.EvalSymlinks(h.root)
	if err != nil {
		t.Fatal(err)
	}
	workerRoot := filepath.Join(base, "worker")
	state := filepath.Join(workerRoot, "state")
	v7 := filepath.Join(workerRoot, "v7")
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(base, ".v7-cutover", "r6.77", "worker", "kept"), nil)
	write(filepath.Join(state, ".myce-format"), []byte("v3\n"))
	write(filepath.Join(state, "worker.lock"), nil)
	caches := []string{"model-cache", "compiler-cache", "file-cache", "environment-cache"}
	for _, name := range caches {
		write(filepath.Join(state, name, "payload"), make([]byte, 8192))
	}
	protected := []string{"state/myce.db", "state/myce.db-wal", "state/job-files/result",
		"state/checkpoints/checkpoint", "state/files/blob", "myce", "v7/cache/inputs/payload"}
	for _, path := range protected {
		write(filepath.Join(workerRoot, path), []byte("keep"))
	}
	if err := os.Symlink(filepath.Join(state, "job-files"), filepath.Join(state, "file-cache", "link")); err != nil {
		t.Fatal(err)
	}
	h.w.cfg.Node.StateRoot, h.w.cfg.Node.CacheRoot = v7, filepath.Join(v7, "cache")
	close(h.w.bound)
	sweep := func() {
		ctx, cancel := context.WithCancel(h.ctx)
		defer cancel()
		h.w.cfg.Sweeper = onePassSweeper{done: cancel}
		h.w.maintainDisk(ctx)
	}
	lock, err := os.Open(filepath.Join(state, "worker.lock"))
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		t.Fatal(err)
	}
	sweep()
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range caches {
		if _, err := os.Stat(filepath.Join(state, name, "payload")); err != nil {
			t.Fatalf("locked r6.77 cache %s: %v", name, err)
		}
	}
	sweep()
	receipts := h.w.checkin().Sample.RetiredCaches
	if len(receipts) != len(caches) {
		t.Errorf("retired cache receipts: %+v", receipts)
	} else {
		for i, receipt := range receipts {
			if receipt.Directory != "state/"+caches[i] || receipt.AllocatedBytes < 8192 || receipt.At.IsZero() {
				t.Errorf("invalid retired cache receipt: %+v", receipt)
			}
		}
	}
	for _, name := range caches {
		if _, err := os.Lstat(filepath.Join(state, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("retired cache %s remains: %v", name, err)
		}
	}
	for _, path := range protected {
		if got, err := os.ReadFile(filepath.Join(workerRoot, path)); err != nil || string(got) != "keep" {
			t.Errorf("protected file %s changed: %q, %v", path, got, err)
		}
	}

	// A cache root redirected to protected data is ambiguous.
	if err := os.Symlink(filepath.Join(state, "job-files"), filepath.Join(state, "file-cache")); err != nil {
		t.Fatal(err)
	}
	sweep()
	if _, err := os.Readlink(filepath.Join(state, "file-cache")); err != nil {
		t.Fatalf("ambiguous cache root changed: %v", err)
	}
}
