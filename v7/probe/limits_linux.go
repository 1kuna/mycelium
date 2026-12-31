package probe

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

type resourceLimits struct {
	mu          sync.Mutex
	last        map[string]string
	missingUnit string
}

func (l *resourceLimits) read(slice string, ram contract.Pool, live bool) resources {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.measure(ram, goruntime.NumCPU(), runtime.JobCgroups(slice), live, runtime.JobUnitLimits)
}

func (l *resourceLimits) measure(ram contract.Pool, cores int, scope runtime.JobScope, live bool, configured func(string) map[string]string) resources {
	r := resources{ram: ram, cores: cores}
	hostRawFree := ram.FreeBytes - min(ram.FreeBytes, ram.ReclaimableBytes)
	rawFree := hostRawFree
	if l.last == nil {
		l.last = make(map[string]string)
	}
	var settings map[string]string
	if !scope.UnitMissing {
		l.missingUnit = ""
	} else if l.missingUnit != scope.Unit {
		l.missingUnit = scope.Unit
		settings = configured(scope.Unit)
	}
	var missing []string
	for i, group := range scope.Groups {
		key := group
		unitMissing := i == 0 && scope.UnitMissing
		if i == 0 && scope.Unit != "" {
			key = scope.Unit
		}
		read := func(name string, valid func(string) bool) (string, bool) {
			cacheKey := filepath.Join(key, name)
			if unitMissing {
				if value, exists := l.last[cacheKey]; exists {
					return value, true
				}
				value := settings[name]
				if valid(value) {
					l.last[cacheKey] = value
					return value, true
				}
				return "", false
			}
			path := filepath.Join(group, name)
			value, err := os.ReadFile(path)
			text := strings.TrimSpace(string(value))
			if err == nil && valid(text) {
				l.last[cacheKey] = text
				return text, true
			}
			last, known := l.last[cacheKey]
			if known || !errors.Is(err, os.ErrNotExist) {
				missing = append(missing, name)
			}
			return last, false
		}
		cpus, _ := read("cpuset.cpus.effective", func(value string) bool { return cpuCount(value) > 0 })
		if count := cpuCount(cpus); count > 0 {
			r.cores = min(r.cores, count)
		}
		quota, _ := read("cpu.max", func(value string) bool { return cpuQuota(value) >= 0 })
		if cap := cpuQuota(quota); cap > 0 && cap < float64(cores) && (r.quota == 0 || cap < r.quota) {
			r.quota = cap
			r.cores = min(r.cores, int(cap))
		}
		maximum, fresh := read("memory.max", func(value string) bool { return value == "max" || byteCount(value) })
		if maximum == "" || maximum == "max" {
			continue
		}
		limit, _ := strconv.ParseUint(maximum, 10, 64)
		r.ram.CapacityBytes = min(r.ram.CapacityBytes, limit)
		if !live {
			continue
		}
		if unitMissing {
			// No processes can be charged to a group that doesn't exist.
			r.ram.FreeBytes = min(r.ram.FreeBytes, limit)
			rawFree = min(rawFree, limit)
			continue
		}
		if !fresh {
			r.ram.FreeBytes, rawFree = 0, 0
			continue
		}
		current, fresh := read("memory.current", byteCount)
		if !fresh {
			missing = append(missing, "memory.current")
			r.ram.FreeBytes, rawFree = 0, 0
			continue
		}
		used, _ := strconv.ParseUint(current, 10, 64)
		minimum, _ := read("memory.min", byteCount)
		protected, _ := strconv.ParseUint(minimum, 10, 64)
		stats, err := runtime.CgroupCounters(group, "memory.stat")
		var clean uint64
		if err != nil {
			missing = append(missing, "memory.stat")
		} else {
			// File LRUs exclude shmem and unevictable pages. Dirty, writeback,
			// and protected pages cannot be counted as available for jobs.
			file := contract.AddBytes(stats["active_file"], stats["inactive_file"])
			unavailable := contract.AddBytes(protected, contract.AddBytes(stats["file_dirty"], stats["file_writeback"]))
			clean = file - min(file, unavailable)
		}
		usedWithoutCache := used - min(used, clean)
		r.ram.FreeBytes = min(r.ram.FreeBytes, limit-min(limit, usedWithoutCache))
		rawFree = min(rawFree, limit-min(limit, used))
	}
	if r.ram.FreeBytes != ram.FreeBytes || rawFree != hostRawFree {
		r.ram.ReclaimableBytes = r.ram.FreeBytes - min(r.ram.FreeBytes, rawFree)
		r.ram.ReleasableBytes = min(ram.ReleasableBytes, r.ram.ReclaimableBytes)
	}
	if live && (r.ram.CapacityBytes != ram.CapacityBytes || r.ram.FreeBytes != ram.FreeBytes || rawFree != hostRawFree) {
		r.ram.HostRAM = contract.HostRAM{CapacityBytes: ram.CapacityBytes, FreeBytes: ram.FreeBytes, RawFreeBytes: hostRawFree}
	}
	note := scope.Note
	if len(missing) != 0 {
		slices.Sort(missing)
		if note != "" {
			note += "; "
		}
		note += "could not read cgroup " + strings.Join(slices.Compact(missing), ", ")
	}
	if r.quota > 0 && r.quota < 1 {
		if note != "" {
			note += "; "
		}
		note += fmt.Sprintf("CPU quota %.3g cores is below the one-core scheduling minimum", r.quota)
	}
	r.warning = note
	return r
}

func byteCount(value string) bool {
	_, err := strconv.ParseUint(value, 10, 64)
	return err == nil
}

func cpuQuota(value string) float64 {
	q, period, ok := strings.Cut(value, " ")
	p, err := strconv.ParseUint(strings.TrimSpace(period), 10, 64)
	if !ok || err != nil || p == 0 {
		return -1
	}
	if q == "max" {
		return 0
	}
	quota, err := strconv.ParseUint(q, 10, 64)
	if err != nil || quota == 0 {
		return -1
	}
	return float64(quota) / float64(p)
}

func cpuCount(list string) int {
	count := 0
	for part := range strings.SplitSeq(list, ",") {
		first, last, rangeSet := strings.Cut(part, "-")
		a, err := strconv.Atoi(first)
		if err != nil || a < 0 {
			return 0
		}
		b := a
		if rangeSet {
			b, err = strconv.Atoi(last)
			if err != nil || b < a {
				return 0
			}
		}
		if b-a >= math.MaxInt-count {
			return 0
		}
		count += b - a + 1
	}
	return count
}
