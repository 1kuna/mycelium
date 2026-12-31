package probe

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func resourcesFor(slice string, ram contract.Pool, live bool) resources {
	groups, note := runtime.JobCgroups(slice)
	return limitResources(ram, goruntime.NumCPU(), groups, note, live)
}

// Start with the host readings. An unreadable controller can't prevent the
// worker from registering or reporting what it can still measure.
func limitResources(ram contract.Pool, cores int, groups []string, note string, live bool) resources {
	r := resources{ram: ram, cores: cores}
	hostRawFree := ram.FreeBytes - min(ram.FreeBytes, ram.ReclaimableBytes)
	rawFree := hostRawFree
	var missing []string
	read := func(group, name string) string {
		value, err := os.ReadFile(filepath.Join(group, name))
		text := strings.TrimSpace(string(value))
		if err == nil && text == "" || err != nil && !errors.Is(err, os.ErrNotExist) {
			missing = append(missing, name)
		}
		return text
	}
	for _, group := range groups {
		if value := read(group, "cpuset.cpus.effective"); value != "" {
			if count := cpuCount(value); count > 0 {
				r.cores = min(r.cores, count)
			}
		}
		if value := read(group, "cpu.max"); value != "" {
			q, period, ok := strings.Cut(value, " ")
			quota, qe := strconv.ParseUint(q, 10, 64)
			p, pe := strconv.ParseUint(strings.TrimSpace(period), 10, 64)
			switch {
			case ok && q == "max":
			case !ok || qe != nil || pe != nil || quota == 0 || p == 0:
				missing = append(missing, "cpu.max")
			default:
				cap := float64(quota) / float64(p)
				if cap < float64(cores) && (r.quota == 0 || cap < r.quota) {
					r.quota = cap
					r.cores = min(r.cores, int(cap))
				}
			}
		}
		value := read(group, "memory.max")
		if value == "" || value == "max" {
			continue
		}
		limit, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			missing = append(missing, "memory.max")
			continue
		}
		r.ram.CapacityBytes = min(r.ram.CapacityBytes, limit)
		if !live {
			continue
		}
		used, err := strconv.ParseUint(read(group, "memory.current"), 10, 64)
		if err != nil {
			missing = append(missing, "memory.current")
			continue
		}
		stats, err := runtime.CgroupCounters(group, "memory.stat")
		if err != nil {
			missing = append(missing, "memory.stat")
			continue
		}
		// File LRUs exclude shmem and unevictable pages. Dirty and writeback
		// pages cannot be reclaimed at once. Don't credit those as headroom.
		file := contract.AddBytes(stats["active_file"], stats["inactive_file"])
		clean := file - min(file, contract.AddBytes(stats["file_dirty"], stats["file_writeback"]))
		usedWithoutCache := used - min(used, clean)
		r.ram.FreeBytes = min(r.ram.FreeBytes, limit-min(limit, usedWithoutCache))
		rawFree = min(rawFree, limit-min(limit, used))
	}
	if r.ram.FreeBytes != ram.FreeBytes || rawFree != hostRawFree {
		r.ram.ReclaimableBytes = r.ram.FreeBytes - min(r.ram.FreeBytes, rawFree)
		r.ram.ReleasableBytes = min(ram.ReleasableBytes, r.ram.ReclaimableBytes)
	}
	if len(missing) != 0 {
		slices.Sort(missing)
		if note != "" {
			note += "; "
		}
		note += "could not read cgroup " + strings.Join(slices.Compact(missing), ", ") + "; using readable limits and host readings"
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
		count += b - a + 1
	}
	return count
}
