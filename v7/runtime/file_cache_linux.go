package runtime

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const (
	// reclaimStep bounds one request, so a cancelled launch stops waiting soon.
	reclaimStep = 1 << 30
	// shielded is the memory.low that keeps a group out of a request. No one
	// sets it by hand, so a worker that finds it knows an earlier one left it.
	shielded = 1 << 62
)

// cacheGroup is a cgroup whose file cache the worker can free, and the groups
// in it to leave alone.
type cacheGroup struct {
	path   string
	shield []string
}

// FileCache is how much file cache FreeCache can free: clean pages no program
// has mapped. It takes none from running attempts. more is what a person can
// do for the worker to free the cache it can't, or "".
func FileCache(slice string) (free uint64, more string) {
	leaf := workerGroup(slice)
	if leaf == "" {
		return 0, ""
	}
	if err := reclaim(leaf, 0); err != nil {
		if errors.Is(err, unix.EINVAL) || errors.Is(err, os.ErrNotExist) {
			return 0, contract.CacheNeedsKernel
		}
		return 0, ""
	}
	for _, g := range cacheGroups(cgroupRoot, slice, leaf) {
		free += g.freeable()
	}
	return free, CacheAdvice()
}

// CacheAdvice says how an administrator lets this user's worker free the cache
// that login sessions and system services leave behind, or "" where it can, or
// where no such permission exists.
func CacheAdvice() string {
	for _, path := range cachePermissions(os.Getuid()) {
		if err := unix.Access(path, unix.W_OK); errors.Is(err, unix.EACCES) {
			return contract.CacheNeedsPermission
		}
	}
	return ""
}

// cachePermissions are the files an administrator hands to user uid.
func cachePermissions(uid int) []string {
	user := filepath.Join(cgroupRoot, "user.slice", fmt.Sprintf("user-%d.slice", uid))
	return []string{
		filepath.Join(user, "memory.reclaim"),
		filepath.Join(user, fmt.Sprintf("user@%d.service", uid), "memory.low"),
		filepath.Join(cgroupRoot, "system.slice", "memory.reclaim"),
	}
}

// cacheGroups lists what the worker may free from, its own cache first. Each
// group around the worker adds what is outside the one before it.
func cacheGroups(root, slice, leaf string) []cacheGroup {
	groups := []cacheGroup{{path: leaf}}
	// Shielding a group covers those inside it only with this mount option.
	if mounts, err := os.ReadFile("/proc/self/mounts"); err != nil || !bytes.Contains(mounts, []byte("memory_recursiveprot")) {
		return groups
	}
	children, err := filepath.Glob(filepath.Join(slice, "*", "memory.low"))
	if err != nil {
		return groups
	}
	for i := range children {
		children[i] = filepath.Dir(children[i])
	}
	around := []cacheGroup{{slice, children}}
	for child := slice; within(root, filepath.Dir(child)) && filepath.Dir(child) != root; child = filepath.Dir(child) {
		around = append(around, cacheGroup{filepath.Dir(child), []string{child}})
	}
	if system := filepath.Join(root, "system.slice"); !within(system, slice) {
		around = append(around, cacheGroup{path: system})
	}
	for _, g := range around {
		if g.allowed() {
			groups = append(groups, g)
		}
	}
	return groups
}

func (g cacheGroup) allowed() bool {
	for _, s := range g.shield {
		if err := unix.Access(filepath.Join(s, "memory.low"), unix.W_OK); err != nil && !errors.Is(err, unix.ENOENT) {
			return false
		}
	}
	return unix.Access(filepath.Join(g.path, "memory.reclaim"), unix.W_OK) == nil
}

// freeable is the cache in g outside the groups it leaves alone.
func (g cacheGroup) freeable() uint64 {
	free := freeableCache(g.path)
	for _, s := range g.shield {
		free -= min(free, freeableCache(s))
	}
	return free
}

// oneFree keeps one launch from lifting a shield another still needs.
var oneFree sync.Mutex

// FreeCache frees up to n bytes of file cache. swappiness=0 leaves everything
// but file cache where it is, and the kernel takes the longest unused first.
func (r *Runner) FreeCache(ctx context.Context, n uint64) error {
	leaf := workerGroup(r.cfg.Slice)
	if leaf == "" {
		return errors.New("runtime: the worker has no cgroup of its own")
	}
	oneFree.Lock()
	defer oneFree.Unlock()
	var errs error
	for _, g := range cacheGroups(cgroupRoot, r.cfg.Slice, leaf) {
		if n == 0 || ctx.Err() != nil {
			break
		}
		freed, err := g.free(ctx, n)
		n -= min(n, freed)
		errs = errors.Join(errs, err)
	}
	if n == 0 {
		return nil
	}
	return errors.Join(ctx.Err(), errs, fmt.Errorf("runtime: %d bytes of file cache were not freed", n))
}

func (g cacheGroup) free(ctx context.Context, n uint64) (freed uint64, err error) {
	for _, s := range g.shield {
		was, err := os.ReadFile(filepath.Join(s, "memory.low"))
		if err == nil {
			err = setLow(s, strconv.FormatUint(shielded, 10))
		}
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENODEV) {
			continue // it ended
		}
		if err != nil {
			return 0, err
		}
		defer func() { _ = setLow(s, strings.TrimSpace(string(was))) }()
	}
	// The kernel breaks a shield once nothing else is left to take, so each
	// request asks only for what is there now.
	for freed < n && ctx.Err() == nil {
		before := g.freeable()
		step := min(n-freed, reclaimStep, before)
		if step == 0 {
			break
		}
		err := reclaim(g.path, step)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return freed + before - min(before, g.freeable()), err
		}
		freed += step
	}
	return freed, nil
}

// clearShields removes what a worker that died while freeing cache left set.
func clearShields(slice string) {
	groups, _ := filepath.Glob(filepath.Join(slice, "*"))
	for g := slice; within(cgroupRoot, g) && g != cgroupRoot; g = filepath.Dir(g) {
		groups = append(groups, g)
	}
	for _, g := range groups {
		if low, err := os.ReadFile(filepath.Join(g, "memory.low")); err == nil && strings.TrimSpace(string(low)) == strconv.FormatUint(shielded, 10) {
			_ = setLow(g, "0")
		}
	}
}

func setLow(group, value string) error {
	return (&cgroupGroup{path: group}).write("memory.low", value)
}

func workerGroup(slice string) string {
	self, err := ownCgroup()
	if err != nil || slice == "" || self != filepath.Join(slice, workerLeaf) {
		return ""
	}
	return self
}

// reclaim asks the kernel for n bytes. Zero bytes only checks that it takes
// the request. A plain write is not retried: os.File would repeat an
// interrupted request from the start.
func reclaim(group string, n uint64) error {
	path := filepath.Join(group, "memory.reclaim")
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("runtime: open %s: %w", path, err)
	}
	defer unix.Close(fd)
	if _, err := unix.Write(fd, []byte(strconv.FormatUint(n, 10)+" swappiness=0")); err != nil {
		return fmt.Errorf("runtime: reclaim %d bytes: %w", n, err)
	}
	return nil
}

func freeableCache(group string) uint64 {
	data, err := os.ReadFile(filepath.Join(group, "memory.stat"))
	if err != nil {
		return 0
	}
	stat := map[string]uint64{}
	for lines := bufio.NewScanner(bytes.NewReader(data)); lines.Scan(); {
		name, value, _ := strings.Cut(lines.Text(), " ")
		stat[name], _ = strconv.ParseUint(value, 10, 64)
	}
	cache, kept := stat["inactive_file"]+stat["active_file"], stat["file_mapped"]+stat["file_dirty"]+stat["file_writeback"]
	return cache - min(cache, kept)
}

// AllowCache hands user uid the files CacheAdvice asks for, now and each time
// the user's services start. It runs as root.
func AllowCache(ctx context.Context, uid int) error {
	files := cachePermissions(uid)
	for _, path := range files {
		if err := os.Chown(path, uid, -1); err != nil {
			return fmt.Errorf("this machine can't hand over its file cache: %w", err)
		}
	}
	dir := fmt.Sprintf("/etc/systemd/system/user@%d.service.d", uid)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	unit := fmt.Sprintf("# Lets this user's Mycelium worker free file cache.\n[Service]\nExecStartPost=-+/bin/chown %d %s\n", uid, strings.Join(files, " "))
	if err := os.WriteFile(filepath.Join(dir, "50-mycelium-cache.conf"), []byte(unit), 0o644); err != nil {
		return err
	}
	return exec.CommandContext(ctx, "systemctl", "daemon-reload").Run()
}
