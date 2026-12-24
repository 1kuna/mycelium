package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// reclaimStep bounds one request, so a cancelled launch stops waiting soon.
const reclaimStep = 1 << 30

// FileCache is how much file cache FreeCache can free: clean pages that no
// program has mapped and no running program is charged for, and the worker's
// own. more is what a person can do for the worker to free more, or "".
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
	for _, g := range cacheGroups(slice, leaf) {
		free += leftBehind(g)
	}
	return free, CacheAdvice()
}

// cacheGroups lists what the worker frees from: itself, its unit, where ended
// jobs leave their cache, and its user's slice, where login sessions do.
func cacheGroups(slice, leaf string) []string {
	return []string{leaf, slice, userSlice(os.Getuid())}
}

func userSlice(uid int) string {
	return filepath.Join(cgroupRoot, "user.slice", fmt.Sprintf("user-%d.slice", uid))
}

// CacheAdvice says how an administrator lets this user's worker free the cache
// that login sessions leave behind, or "" where it can, or can't be allowed to.
func CacheAdvice() string {
	slice := userSlice(os.Getuid())
	if errors.Is(unix.Access(filepath.Join(slice, "memory.reclaim"), unix.W_OK), unix.EACCES) && uncapped(slice) {
		return contract.CacheNeedsPermission
	}
	return ""
}

// leftBehind is the freeable cache in a group that belongs to none of the
// groups running in it. It is zero unless the kernel keeps every one of those
// out of a request to the group, which takes a memory.min of all they use.
// protect and AllowCache set it.
func leftBehind(group string) uint64 {
	if unix.Access(filepath.Join(group, "memory.reclaim"), unix.W_OK) != nil {
		return 0
	}
	// Protecting a group covers those inside it only with this mount option.
	if mounts, err := os.ReadFile("/proc/self/mounts"); err != nil || !bytes.Contains(mounts, []byte("memory_recursiveprot")) {
		return 0
	}
	events, _ := filepath.Glob(filepath.Join(group, "*", "cgroup.events"))
	var running []map[string]uint64
	for _, path := range events {
		child := &cgroupGroup{path: filepath.Dir(path)}
		state, err := child.keyed("cgroup.events")
		if err != nil || state["populated"] == 0 {
			continue // it ended, so what it left is free to take
		}
		stat, err := child.keyed("memory.stat")
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENODEV) {
			continue
		}
		if err != nil || !protected(child.path) {
			return 0
		}
		running = append(running, stat)
	}
	stat, err := (&cgroupGroup{path: group}).keyed("memory.stat")
	if err != nil {
		return 0
	}
	return freeable(stat, running)
}

// freeable is the clean, unmapped cache in stat beyond what its running
// groups are charged for, less an eighth. Pressed for the last of it, the kernel
// turns to files that ended programs left and running ones have mapped.
func freeable(stat map[string]uint64, running []map[string]uint64) uint64 {
	own := func(names ...string) (n uint64) {
		for _, name := range names {
			had := stat[name]
			for _, r := range running {
				had -= min(had, r[name])
			}
			n += had
		}
		return n
	}
	cache := own("inactive_file", "active_file")
	cache -= min(cache, own("file_mapped", "file_dirty", "file_writeback"))
	return cache - cache/8
}

func protected(group string) bool {
	floor, used := limit(group, "memory.min"), limit(group, "memory.current")
	return floor > 0 && used < math.MaxUint64 && floor >= used
}

// uncapped says that protecting what is inside a group can't cost it memory:
// at a limit of its own, the kernel would kill rather than take a file's cache.
func uncapped(group string) bool {
	return limit(group, "memory.max") == math.MaxUint64 && limit(group, "memory.high") == math.MaxUint64
}

// limit reads one of a group's sizes. "max" is MaxUint64, and so is one that
// can't be read.
func limit(group, file string) uint64 {
	data, _ := os.ReadFile(filepath.Join(group, file))
	n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return math.MaxUint64
	}
	return n
}

// protect keeps a new group in the worker's unit out of the requests the
// worker makes there. Only its creator may: when systemd restarts the unit, what
// a running job holds is charged to the unit from then on, and the job's group
// starts again from zero. The missing protection is how leftBehind can tell. It
// needs no undoing: the kernel applies it only to requests aimed at the unit
// and to a limit set on it, never when the machine itself runs short.
func protect(group string) {
	var info unix.Sysinfo_t
	if unix.Sysinfo(&info) == nil && uncapped(filepath.Dir(group)) {
		ram := uint64(info.Totalram) * uint64(info.Unit)
		_ = (&cgroupGroup{path: group}).write("memory.min", strconv.FormatUint(ram, 10)) // leftBehind reads whether it took
	}
}

// FreeCache frees up to n bytes of file cache. swappiness=0 leaves everything
// but file cache where it is, and the kernel takes the longest unused first.
func (r *Runner) FreeCache(ctx context.Context, n uint64) error {
	leaf := workerGroup(r.cfg.Slice)
	if leaf == "" {
		return errors.New("runtime: the worker has no cgroup of its own")
	}
	var errs error
	for _, g := range cacheGroups(r.cfg.Slice, leaf) {
		// No more than it has now: programs read some of it back meanwhile.
		for most := min(n, leftBehind(g)); most > 0 && ctx.Err() == nil; {
			had := leftBehind(g)
			step := min(most, reclaimStep, had)
			if step == 0 {
				break
			}
			err := reclaim(g, step)
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if err != nil { // it may have freed part
				n -= min(n, had-min(had, leftBehind(g)))
				errs = errors.Join(errs, err)
				break
			}
			most, n = most-step, n-step
		}
	}
	if n == 0 {
		return nil
	}
	return errors.Join(ctx.Err(), errs, fmt.Errorf("runtime: %d bytes of file cache were not freed", n))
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

// Protections an administrator gives a user's services and login sessions, so
// that the worker's requests to the slice around them take only what ended
// sessions left behind.
const cacheDropIn = "50-mycelium-cache.conf"

func cacheDropIns(uid int) map[string]string {
	const why = "# Lets a Mycelium worker free the file cache ended sessions leave behind.\n"
	return map[string]string{
		fmt.Sprintf("/etc/systemd/system/user@%d.service.d", uid): why + fmt.Sprintf(
			"[Service]\nMemoryMin=100%%\nExecStartPost=-+/bin/chown %d %s/memory.reclaim\n", uid, userSlice(uid)),
		"/etc/systemd/system/session-.scope.d": why + "[Scope]\nMemoryMin=100%\n",
	}
}

// AllowCache lets user uid's worker free the cache CacheAdvice is about, now
// and after a restart, or takes that back. It runs as root.
func AllowCache(ctx context.Context, uid int, allow bool) error {
	slice := userSlice(uid)
	if allow && !uncapped(slice) {
		return errors.New("this user's memory is limited, so the worker can't safely free file cache there")
	}
	groups, _ := filepath.Glob(filepath.Join(slice, "*", "cgroup.events"))
	for _, path := range groups {
		if allow && limit(filepath.Dir(path), "memory.current") == math.MaxUint64 {
			return errors.New("systemd doesn't account this user's memory (DefaultMemoryAccounting=no), so running programs can't be told from ended ones")
		}
	}
	for dir, text := range cacheDropIns(uid) {
		path := filepath.Join(dir, cacheDropIn)
		if !allow {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			os.Remove(dir) // unless it holds others
			continue
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			return err
		}
	}
	// Running services and sessions take the change here too.
	if out, err := exec.CommandContext(ctx, "systemctl", "daemon-reload").CombinedOutput(); err != nil {
		return fmt.Errorf("systemctl daemon-reload: %w: %s", err, out)
	}
	owner := 0
	if allow {
		owner = uid
	}
	return os.Chown(filepath.Join(slice, "memory.reclaim"), owner, -1)
}
