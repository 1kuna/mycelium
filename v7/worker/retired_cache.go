//go:build darwin || linux

package worker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
	"mycelium/v7/contract"
)

func (w *worker) pruneR677Caches(ctx context.Context) error {
	stateRoot := w.cfg.Node.StateRoot
	role := filepath.Dir(stateRoot)
	if !filepath.IsAbs(stateRoot) || filepath.Base(stateRoot) != "v7" ||
		filepath.Base(role) != "worker" || w.cfg.Node.CacheRoot != filepath.Join(stateRoot, "cache") {
		return nil
	}
	base := filepath.Dir(role)
	root, err := os.OpenRoot(base)
	if err != nil {
		return err
	}
	defer root.Close()
	marker := filepath.Join(".v7-cutover", "r6.77", "worker", "kept")
	kept, err := root.Lstat(marker)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}

	old := filepath.Join(role, "state")
	if _, err := root.Lstat("worker/state"); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	// The cutover records a stopped worker before replacing its service.
	// Only its ordinary sibling state tree is eligible.
	for _, path := range []string{old, stateRoot, w.cfg.Node.CacheRoot, filepath.Join(base, marker)} {
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			return err
		}
		if resolved != path {
			return fmt.Errorf("ambiguous r6.77 cutover path %q", path)
		}
	}
	if !kept.Mode().IsRegular() || kept.Size() != 0 {
		return fmt.Errorf("invalid r6.77 worker cutover marker")
	}
	if err := refuseLegacyMounts(role, old); err != nil {
		return err
	}
	legacy, err := root.OpenRoot("worker/state")
	if err != nil {
		return err
	}
	defer legacy.Close()

	// Use the very same lock as r6.77 so a rollback cannot start using the
	// caches during the sweep. A missing or redirected lock is ambiguous.
	info, err := legacy.Lstat("worker.lock")
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("invalid r6.77 worker lock")
	}
	lock, err := legacy.Open("worker.lock")
	if err != nil {
		return err
	}
	defer lock.Close()
	actual, err := lock.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, actual) {
		return fmt.Errorf("r6.77 worker lock changed")
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("acquire r6.77 worker lock: %w", err)
	}

	legacyInfo, err := legacy.Stat(".")
	if err != nil {
		return err
	}
	roleInfo, err := root.Stat("worker")
	if err != nil {
		return err
	}
	dev := uint64(roleInfo.Sys().(*syscall.Stat_t).Dev)
	legacyStat := legacyInfo.Sys().(*syscall.Stat_t)
	if int(legacyStat.Uid) != os.Geteuid() {
		return fmt.Errorf("r6.77 state is owned by another user")
	}
	if uint64(legacyStat.Dev) != dev {
		return fmt.Errorf("r6.77 worker state is on a separate mount")
	}

	format, err := legacy.Lstat(".myce-format")
	if err != nil {
		return err
	}
	if !format.Mode().IsRegular() || format.Size() > 3 {
		return fmt.Errorf("invalid r6.77 worker state marker")
	}
	data, err := legacy.ReadFile(".myce-format")
	if err != nil {
		return err
	}
	if string(data) != "v3\n" {
		return fmt.Errorf("unrecognized r6.77 worker state format")
	}

	var failed error
	// r6.77 install.go defines model-cache and environment-cache.
	// worker_custodian.go and worker_files.go define the other two.
	for _, name := range []string{"model-cache", "compiler-cache", "file-cache", "environment-cache"} {
		if err := ctx.Err(); err != nil {
			return errors.Join(failed, err)
		}
		removed, err := retireLegacyCache(ctx, legacy, name, dev)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			failed = errors.Join(failed, fmt.Errorf("%s: %w", name, err))
			continue
		}
		receipt := contract.RetiredCache{Directory: "state/" + name, AllocatedBytes: removed, At: w.clock.Now().UTC()}
		log.Printf("worker: retired r6.77 cache %s (%d allocated bytes)", receipt.Directory, receipt.AllocatedBytes)
		w.mu.Lock()
		w.retiredCaches = append(w.retiredCaches, receipt)
		w.mu.Unlock()
		w.poke()
	}
	return failed
}

// Reject a Linux bind mount even if it reports the same device. The walk
// below independently verifies the device on both supported platforms.
func refuseLegacyMounts(role, state string) error {
	if runtime.GOOS != "linux" {
		return nil
	}
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	for _, line := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 6 || !filepath.IsAbs(fields[4]) {
			return fmt.Errorf("invalid worker mount table")
		}
		mount := unescape.Replace(fields[4])
		if mount == role || mount == state || strings.HasPrefix(mount, state+"/") {
			return fmt.Errorf("mounted path in r6.77 worker state: %s", mount)
		}
	}
	return nil
}

func retireLegacyCache(ctx context.Context, root *os.Root, name string, dev uint64) (uint64, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return 0, err
	}
	if !info.IsDir() || int(info.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
		return 0, fmt.Errorf("expected a worker-owned cache directory")
	}
	var bytes uint64
	seen := map[uint64]bool{}
	err = fs.WalkDir(root.FS(), name, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		stat := info.Sys().(*syscall.Stat_t)
		if uint64(stat.Dev) != dev {
			return fmt.Errorf("mounted cache entry %q", path)
		}
		if !seen[stat.Ino] {
			bytes += uint64(stat.Blocks) * 512
			seen[stat.Ino] = true
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := makeDirsRemovable(root, name); err != nil {
		return 0, err
	}
	if err := root.RemoveAll(name); err != nil {
		return 0, err
	}
	return bytes, nil
}
