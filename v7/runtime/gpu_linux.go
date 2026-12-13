package runtime

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Device.Identity on Linux is the card's PCI address in sysfs form
// (0000:01:00.0), set by package probe.

// deviceNodes are the /dev entries the attempt's cards need inside a
// sandbox. Only these exist there, so the job's ordinals start at 0.
func deviceNodes(devices []contract.Device) []string {
	var out []string
	cuda := false
	for _, d := range devices {
		pci := strings.ToLower(d.Identity)
		switch d.Platform {
		case "cuda":
			if d.Guest {
				out = append(out, "/dev/dxg")
				continue
			}
			cuda = true
			data, err := os.ReadFile(filepath.Join("/proc/driver/nvidia/gpus", pci, "information"))
			if err != nil {
				continue
			}
			for _, line := range strings.Split(string(data), "\n") {
				if v, ok := strings.CutPrefix(line, "Device Minor:"); ok {
					out = append(out, "/dev/nvidia"+strings.TrimSpace(v))
				}
			}
		case "xpu":
			nodes, _ := filepath.Glob(filepath.Join("/sys/bus/pci/devices", pci, "drm", "*"))
			for _, n := range nodes {
				if b := filepath.Base(n); strings.HasPrefix(b, "card") || strings.HasPrefix(b, "renderD") {
					out = append(out, "/dev/dri/"+b)
				}
			}
		}
	}
	if cuda {
		out = append(out, "/dev/nvidiactl", "/dev/nvidia-uvm", "/dev/nvidia-uvm-tools", "/dev/nvidia-modeset")
	}
	return out
}

// deviceMemory sums device memory belonging to the members of one attempt.
func deviceMemory(devices []contract.Device, pids []int, cuda computeMemory) (map[string]uint64, error) {
	out := map[string]uint64{}
	byPCI := map[string]string{}
	for _, d := range devices {
		pci := strings.ToLower(d.Identity)
		switch d.Platform {
		case "cuda":
			if d.Guest {
				continue
			}
			if cuda.err != nil {
				return nil, cuda.err
			}
			for _, pid := range pids {
				v := cuda.byPID[pid][pci]
				if v.err != nil {
					return nil, v.err
				}
				out[d.ID] += v.bytes
			}
		case "xpu":
			byPCI[pci] = d.ID
		}
	}
	if len(byPCI) != 0 {
		for _, pid := range pids {
			if err := drmMemory(fmt.Sprintf("/proc/%d", pid), byPCI, out); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

type gpuReading struct {
	bytes uint64
	err   error
}

type computeMemory struct {
	byPID map[int]map[string]gpuReading
	err   error
}

// readComputeMemory runs once per sample, including on unified CUDA hosts.
func readComputeMemory(ctx context.Context) computeMemory {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second) // a wedged driver must not hang the sampler
	defer cancel()
	raw, err := exec.CommandContext(ctx, "nvidia-smi", "--query-compute-apps=pid,gpu_bus_id,used_memory", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return computeMemory{err: fmt.Errorf("nvidia-smi: %w", err)}
	}
	out := computeMemory{byPID: map[int]map[string]gpuReading{}}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		f := strings.Split(line, ",")
		if len(f) != 3 {
			continue
		}
		pid, err := strconv.Atoi(strings.TrimSpace(f[0]))
		if err != nil {
			continue
		}
		mib, err := strconv.ParseUint(strings.TrimSpace(f[2]), 10, 64)
		if out.byPID[pid] == nil {
			out.byPID[pid] = map[string]gpuReading{}
		}
		pci := normalizePCI(f[1])
		r := out.byPID[pid][pci]
		r.bytes += mib << 20
		if err != nil {
			r.err = fmt.Errorf("nvidia-smi reports no memory for pid %d", pid)
		}
		out.byPID[pid][pci] = r
	}
	return out
}

// normalizePCI turns nvidia-smi's 00000000:01:00.0 into sysfs 0000:01:00.0.
func normalizePCI(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	if dom, rest, ok := strings.Cut(s, ":"); ok && len(dom) > 4 {
		s = dom[len(dom)-4:] + ":" + rest
	}
	return s
}

// drmMemory adds one process's resident VRAM per DRM client, counting each
// client once however many descriptors share it.
func drmMemory(proc string, byPCI map[string]string, out map[string]uint64) error {
	dir := filepath.Join(proc, "fdinfo")
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil // the process exited between the membership and fdinfo reads
	}
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, e := range entries {
		// A pipe, socket or anonymous inode cannot be a DRM device. Avoid
		// reading its fdinfo (potentially every watch on an epoll fd).
		// Keep checking all file paths, including renamed device nodes.
		target, _ := os.Readlink(filepath.Join(proc, "fd", e.Name()))
		if strings.HasPrefix(target, "pipe:[") || strings.HasPrefix(target, "socket:[") || strings.HasPrefix(target, "anon_inode:") {
			continue
		}
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if os.IsNotExist(err) {
			continue // the descriptor was closed
		}
		if err != nil {
			return err
		}
		var pdev, client string
		var vram uint64
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			k, v, ok := strings.Cut(sc.Text(), ":")
			if !ok {
				continue
			}
			v = strings.TrimSpace(v)
			switch {
			case k == "drm-pdev":
				pdev = strings.ToLower(v)
			case k == "drm-client-id":
				client = v
			case strings.HasPrefix(k, "drm-resident-vram"):
				vram += drmBytes(v)
			}
		}
		f.Close()
		if err := sc.Err(); err != nil && !os.IsNotExist(err) {
			return err
		}
		key := pdev + "/" + client
		if id, ok := byPCI[pdev]; ok && client != "" && !seen[key] {
			seen[key] = true
			out[id] += vram
		}
	}
	return nil
}

func drmBytes(v string) uint64 {
	num, unit, _ := strings.Cut(v, " ")
	n, _ := strconv.ParseUint(num, 10, 64)
	switch unit {
	case "KiB":
		return n << 10
	case "MiB":
		return n << 20
	case "GiB":
		return n << 30
	}
	return n
}
