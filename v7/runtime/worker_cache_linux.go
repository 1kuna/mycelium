package runtime

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// reclaimStep bounds one request, so a cancelled launch stops waiting soon.
const reclaimStep = 1 << 30

// WorkerCache is how much file cache FreeCache can give back: clean pages no
// program has mapped, charged to the worker's own cgroup. It is zero where
// the worker shares its cgroup, or the kernel can't free cache alone.
func WorkerCache(slice string) uint64 {
	group := workerGroup(slice)
	if group == "" || reclaim(group, 0) != nil {
		return 0
	}
	return freeableCache(group)
}

// FreeCache gives back up to n bytes of the worker's own file cache. The
// request names the worker's leaf, so no attempt's memory is touched, and
// swappiness=0 leaves everything but file cache where it is.
func (r *Runner) FreeCache(ctx context.Context, n uint64) error {
	group := workerGroup(r.cfg.Slice)
	if group == "" {
		return errors.New("runtime: the worker has no cgroup of its own")
	}
	for n > 0 && ctx.Err() == nil {
		step := min(n, reclaimStep)
		if err := reclaim(group, step); errors.Is(err, unix.EINTR) {
			continue
		} else if err != nil {
			return err
		}
		n -= step
	}
	return ctx.Err()
}

func workerGroup(slice string) string {
	self, err := ownCgroup()
	if err != nil || slice == "" {
		return ""
	}
	if self == filepath.Join(slice, workerLeaf) {
		return self
	}
	if _, err := os.Stat(filepath.Join(self, "memory.stat")); err == nil && filepath.Base(self) == workerLeaf && workerUnit(slice, self) != "" {
		return self // jobs from before the jobs unit are beside it
	}
	return workerUnit(slice, self)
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
