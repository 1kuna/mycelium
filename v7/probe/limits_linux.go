package probe

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func groupNumber(group, file string) (uint64, error) {
	raw, err := os.ReadFile(filepath.Join(group, file))
	if err != nil {
		return 0, err
	}
	if strings.TrimSpace(string(raw)) == "max" {
		return ^uint64(0), nil
	}
	return strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
}

func limitedRAM(total uint64, groups []string) uint64 {
	for _, group := range groups {
		if limit, err := groupNumber(group, "memory.max"); err == nil {
			total = min(total, limit)
		}
	}
	return total
}

// limitedMemory pairs every hard limit with the usage it actually contains.
// Even a looser parent can have less headroom if it contains other services.
func limitedMemory(total uint64, groups []string) (contract.Pool, string, error) {
	p := contract.Pool{CapacityBytes: total, FreeBytes: total}
	rawFree := total
	var scope string
	const unlimited = ^uint64(0)
	for _, group := range groups {
		limit, err := groupNumber(group, "memory.max")
		if err != nil || limit == unlimited || limit >= total {
			continue
		}
		p.CapacityBytes = min(p.CapacityBytes, limit)
		used, err := groupNumber(group, "memory.current")
		if err != nil {
			return contract.Pool{}, group, fmt.Errorf("probe: cgroup memory.current: %w", err)
		}
		stat, _ := runtime.CgroupCounters(group, "memory.stat")
		// Inactive file cache is reclaimable; shmem is on the anon lists.
		usedWithoutCache := used - min(used, stat["inactive_file"])
		if free := limit - min(limit, usedWithoutCache); free <= p.FreeBytes {
			p.FreeBytes, scope = free, group
		}
		rawFree = min(rawFree, limit-min(limit, used))
	}
	p.ReclaimableBytes = p.FreeBytes - rawFree
	// Host-wide cache drops give no evidence of what this cgroup can release.
	return p, scope, nil
}

func localCPU() cpuSource {
	cores := goruntime.NumCPU()
	var affinity unix.CPUSet
	if unix.SchedGetaffinity(0, &affinity) == nil && affinity.Count() > 0 {
		cores = affinity.Count()
	}
	return limitedCPU(cores, runtime.WorkerCgroups())
}

func limitedCPU(cores int, groups []string) cpuSource {
	source := cpuSource{cores: cores}
	bandwidth := float64(cores)
	for _, group := range groups {
		fields := strings.Fields(readTrim(filepath.Join(group, "cpu.max")))
		if len(fields) != 2 {
			continue
		}
		quota, qerr := strconv.ParseUint(fields[0], 10, 64)
		period, perr := strconv.ParseUint(fields[1], 10, 64)
		if qerr != nil || perr != nil || quota == 0 || period == 0 {
			continue // includes "max"
		}
		if have := float64(quota) / float64(period); have < bandwidth {
			source.group, bandwidth = group, have
		}
	}
	if source.group != "" {
		source.cores = max(1, int(bandwidth))
		source.bandwidth = bandwidth
	}
	return source
}

func (s cpuSource) ticks() (uint64, uint64, error) {
	if s.group == "" {
		return readCPU()
	}
	stat, err := runtime.CgroupCounters(s.group, "cpu.stat")
	busy, ok := stat["usage_usec"]
	if err != nil || !ok {
		return 0, 0, errors.New("probe: cgroup CPU usage unavailable")
	}
	awake, _ := clocks()
	return busy, uint64(float64(awake.Microseconds()) * s.bandwidth), nil
}
