package probe

import (
	"errors"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync"

	"mycelium/v7/runtime"
)

type resourceLimits struct {
	mu    sync.Mutex
	cores int
	quota float64
}

func (l *resourceLimits) read(slice string) resources {
	l.mu.Lock()
	defer l.mu.Unlock()
	group, unit, err := runtime.JobCgroup(slice)
	r := resources{cores: goruntime.NumCPU()}
	if err != nil {
		r.warning = "new starts held: could not resolve launch cgroup"
	} else if group != "" {
		r = measureLimits(r.cores, group, unit, runtime.CgroupRoot, runtime.JobUnitLimits)
	}
	if r.warning == "" {
		l.cores, l.quota = r.cores, r.quota
	} else if l.cores > 0 || l.quota > 0 {
		r.cores, r.quota = l.cores, l.quota
	}
	return r
}

func measureLimits(cores int, group, unit, root string, configured func(string) map[string]string) resources {
	r := resources{cores: cores}
	for {
		_, err := os.Stat(group)
		missingUnit := unit != "" && errors.Is(err, os.ErrNotExist)
		var read func(string, string) (string, bool)
		if missingUnit {
			settings := configured(unit)
			read = func(name, _ string) (string, bool) {
				value, ok := settings[name]
				return value, ok || name == "cpuset.cpus.effective" && settings != nil
			}
		} else if err == nil {
			read = func(name, companion string) (string, bool) {
				value, err := os.ReadFile(filepath.Join(group, name))
				if errors.Is(err, os.ErrNotExist) && companion != "" {
					_, err = os.Stat(filepath.Join(group, companion))
					return "", errors.Is(err, os.ErrNotExist)
				}
				text := strings.TrimSpace(string(value))
				return text, err == nil && text != ""
			}
		} else {
			r.warning = "new starts held: could not read launch cgroup"
			return r
		}
		for _, name := range []string{"memory.max", "cpu.max", "cpuset.cpus.effective"} {
			if !r.measure(name, missingUnit, read) {
				r.warning = "new starts held: could not read cgroup " + name + " or its usage"
				return r
			}
		}
		if group == root {
			if r.quota >= float64(cores) {
				r.quota = 0
			}
			return r
		}
		group, unit = filepath.Dir(group), ""
	}
}

func (r *resources) measure(name string, missingUnit bool, read func(string, string) (string, bool)) bool {
	switch name {
	case "memory.max":
		value, ok := read(name, "memory.current")
		if !ok || value == "" || value == "max" {
			return ok
		}
		capacity, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return false
		}
		var used uint64
		if !missingUnit {
			current, ok := read("memory.current", "")
			used, err = strconv.ParseUint(current, 10, 64)
			if !ok || err != nil {
				return false
			}
		}
		free := capacity - min(capacity, used)
		if !r.limited {
			r.capacity, r.free, r.limited = capacity, free, true
		} else {
			r.capacity, r.free = min(r.capacity, capacity), min(r.free, free)
		}
	case "cpu.max":
		value, ok := read(name, "cpu.weight")
		if !ok || value == "" {
			return ok
		}
		quota, period, found := strings.Cut(value, " ")
		n, nerr := strconv.ParseUint(quota, 10, 64)
		p, perr := strconv.ParseUint(strings.TrimSpace(period), 10, 64)
		if !found || perr != nil || p == 0 || quota != "max" && (nerr != nil || n == 0) {
			return false
		}
		if cap := float64(n) / float64(p); cap > 0 && (r.quota == 0 || cap < r.quota) {
			r.quota = cap
			if cap < float64(r.cores) {
				r.cores = int(cap)
			}
		}
	case "cpuset.cpus.effective":
		value, ok := read(name, "cpuset.cpus")
		if !ok || value == "" {
			return ok
		}
		count := cpuCount(value)
		if count == 0 {
			return false
		}
		r.cores = min(r.cores, count)
	}
	return true
}

func cpuCount(list string) int {
	count := 0
	for part := range strings.SplitSeq(list, ",") {
		first, last, ranged := strings.Cut(part, "-")
		if !ranged {
			last = first
		}
		a, aerr := strconv.ParseUint(first, 10, 31)
		b, berr := strconv.ParseUint(last, 10, 31)
		if aerr != nil || berr != nil || b < a {
			return 0
		}
		count += int(b - a + 1)
	}
	return count
}
