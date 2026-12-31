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

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

const unlimited = ^uint64(0)

// readControl is a seam for exercising read failures on a running probe.
var readControl = os.ReadFile

func groupControl(group, file string) (string, error) {
	data, err := readControl(filepath.Join(group, file))
	if err == nil {
		value := strings.TrimSpace(string(data))
		if value == "" {
			return "", errors.New("probe: empty cgroup control " + file)
		}
		return value, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	// A controller not delegated here still constrains jobs at its parent.
	// Treat a missing expected control file as a failure rather than "max".
	controllers, listErr := os.ReadFile(filepath.Join(group, "cgroup.controllers"))
	if listErr != nil {
		return "", listErr
	}
	controller, _, _ := strings.Cut(file, ".")
	if !slices.Contains(strings.Fields(string(controllers)), controller) {
		return "", nil
	}
	if _, typeErr := os.Stat(filepath.Join(group, "cgroup.type")); errors.Is(typeErr, os.ErrNotExist) {
		return "", nil // controller files with limits do not exist at the real root
	}
	return "", err
}

func groupLimit(group, file string) (uint64, error) {
	value, err := groupControl(group, file)
	if err != nil {
		return 0, err
	}
	if value == "" || value == "max" {
		return unlimited, nil
	}
	return strconv.ParseUint(value, 10, 64)
}

// limitMemory bounds the host pool by the hard ceiling and headroom at each
// visible ancestor. The usage at a looser parent can include other services.
// A high limit throttles allocation and bounds live room, but isn't a hard cap.
func limitMemory(p contract.Pool, groups []string, live bool) (contract.Pool, string, error) {
	var scope string
	capacity := p.CapacityBytes
	if capacity == 0 {
		capacity = unlimited // missing MemTotal, still honor a known group limit
	}
	rawHost := p.FreeBytes - min(p.FreeBytes, p.ReclaimableBytes)
	for _, group := range groups {
		hard, err := groupLimit(group, "memory.max")
		if err != nil {
			return contract.Pool{}, group, fmt.Errorf("probe: memory.max: %w", err)
		}
		capacity = min(capacity, hard)
		if !live {
			continue
		}
		high, err := groupLimit(group, "memory.high")
		if err != nil {
			return contract.Pool{}, group, fmt.Errorf("probe: memory.high: %w", err)
		}
		limit := min(hard, high)
		if limit == unlimited {
			continue
		}
		data, err := os.ReadFile(filepath.Join(group, "memory.current"))
		if err != nil {
			return contract.Pool{}, group, fmt.Errorf("probe: memory.current: %w", err)
		}
		used, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
		if err != nil {
			return contract.Pool{}, group, fmt.Errorf("probe: memory.current: %w", err)
		}
		// File-cache counters don't say which bytes the kernel can reclaim
		// under this group, particularly with protected descendants.
		if free := limit - min(limit, used); free <= p.FreeBytes {
			p.FreeBytes, scope = free, group
			p.ReclaimableBytes = free - min(free, rawHost)
			p.ReleasableBytes = min(p.ReleasableBytes, p.ReclaimableBytes)
		}
	}
	if capacity != unlimited {
		p.CapacityBytes = capacity
	}
	return p, scope, nil
}

func localCPU(slice string) (cpuSource, error) {
	groups, err := runtime.JobCgroups(slice)
	if err != nil {
		return cpuSource{}, err
	}
	cores := goruntime.NumCPU()
	var selected string
	if slice != "" {
		for _, group := range groups {
			allowed, err := groupControl(group, "cpuset.cpus.effective")
			if err != nil {
				return cpuSource{}, err
			}
			if selected = allowed; selected != "" {
				break
			}
		}
	} else {
		var affinity unix.CPUSet
		if unix.SchedGetaffinity(0, &affinity) == nil && affinity.Count() > 0 {
			cores = affinity.Count()
			if all := readTrim("/sys/devices/system/cpu/online"); all == "" || countCPUList(all) != cores {
				var cpus []string
				for cpu := 0; cpu < len(affinity)*64; cpu++ {
					if affinity.IsSet(cpu) {
						cpus = append(cpus, strconv.Itoa(cpu))
					}
				}
				selected = strings.Join(cpus, ",")
			}
		}
	}
	if selected != "" {
		cores = countCPUList(selected)
		if cores == 0 {
			return cpuSource{}, errors.New("probe: invalid job CPU set")
		}
		if selected == readTrim("/sys/devices/system/cpu/online") {
			selected = ""
		}
	}
	source, err := limitedCPU(cores, groups)
	source.cpus = selected
	return source, err
}

func countCPUList(list string) int {
	count := 0
	for part := range strings.SplitSeq(list, ",") {
		first, last, ranged := strings.Cut(part, "-")
		a, err := strconv.Atoi(first)
		if err != nil || a < 0 {
			return 0
		}
		b := a
		if ranged {
			b, err = strconv.Atoi(last)
			if err != nil || b < a {
				return 0
			}
		}
		count += b - a + 1
	}
	return count
}

func limitedCPU(cores int, groups []string) (cpuSource, error) {
	source := cpuSource{cores: cores}
	bandwidth := float64(cores)
	for _, group := range groups {
		value, err := groupControl(group, "cpu.max")
		if err != nil {
			return cpuSource{}, err
		}
		if value == "" {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) != 2 {
			return cpuSource{}, errors.New("probe: malformed cpu.max")
		}
		if fields[0] == "max" {
			continue
		}
		quota, qerr := strconv.ParseUint(fields[0], 10, 64)
		period, perr := strconv.ParseUint(fields[1], 10, 64)
		if qerr != nil || perr != nil || quota == 0 || period == 0 {
			return cpuSource{}, errors.New("probe: malformed cpu.max")
		}
		if have := float64(quota) / float64(period); have <= bandwidth {
			source.group, bandwidth = group, have
		}
	}
	if source.group != "" {
		source.cores = max(1, int(bandwidth))
		source.bandwidth = bandwidth
	}
	return source, nil
}

func (s cpuSource) ticks() (uint64, uint64, error) {
	if s.group == "" {
		return readCPU(s.cpus)
	}
	stat, err := runtime.CgroupCounters(s.group, "cpu.stat")
	busy, ok := stat["usage_usec"]
	if err != nil || !ok {
		return 0, 0, errors.New("probe: cgroup CPU usage unavailable")
	}
	awake, _ := clocks()
	return busy, uint64(float64(awake.Microseconds()) * s.bandwidth), nil
}
