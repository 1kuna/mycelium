package probe

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// A worker inside a container or a limited service has the machine its
// limits leave it, not the one /proc describes.

// bound is the control group nearest the worker that caps memory, or "".
func bound() string {
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return ""
	}
	const root = "/sys/fs/cgroup"
	for line := range strings.Lines(string(data)) {
		path, ok := strings.CutPrefix(strings.TrimSpace(line), "0::")
		if !ok {
			continue
		}
		best, dir := uint64(math.MaxUint64), ""
		for at := filepath.Join(root, path); strings.HasPrefix(at, root); at = filepath.Dir(at) {
			if limit, err := strconv.ParseUint(readTrim(filepath.Join(at, "memory.max")), 10, 64); err == nil && limit < best {
				best, dir = limit, at
			}
		}
		return dir
	}
	return ""
}

// boundMemory is the group's own capacity and what is available in it: its
// limit less what it holds, with file cache counted as available.
func boundMemory(dir string) (contract.Pool, bool) {
	limit, err := strconv.ParseUint(readTrim(filepath.Join(dir, "memory.max")), 10, 64)
	used, err2 := strconv.ParseUint(readTrim(filepath.Join(dir, "memory.current")), 10, 64)
	if err != nil || err2 != nil {
		return contract.Pool{}, false
	}
	stat := boundStat(dir)
	used -= min(used, stat["active_file"]+stat["inactive_file"])
	return contract.Pool{CapacityBytes: limit, FreeBytes: limit - min(limit, used)}, true
}

func boundStat(dir string) map[string]uint64 {
	out := map[string]uint64{}
	for line := range strings.Lines(readTrim(filepath.Join(dir, "memory.stat"))) {
		k, v, _ := strings.Cut(strings.TrimSpace(line), " ")
		out[k], _ = strconv.ParseUint(v, 10, 64)
	}
	return out
}

// ours reports whether the worker may run on a processor, named as in
// /proc/stat ("cpu3").
func ours() func(string) bool {
	var set unix.CPUSet
	if unix.SchedGetaffinity(0, &set) != nil {
		return func(string) bool { return true }
	}
	return func(name string) bool {
		n, err := strconv.Atoi(strings.TrimPrefix(name, "cpu"))
		return err == nil && set.IsSet(n)
	}
}
