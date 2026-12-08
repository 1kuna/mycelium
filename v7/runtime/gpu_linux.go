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

// deviceMemory is the counting rule's per-process device memory, summed per
// card: NVML through nvidia-smi for CUDA, DRM fdinfo resident VRAM for XPU.
func deviceMemory(devices []contract.Device, pids []int) (map[string]uint64, error) {
	byPCI := map[string]string{}
	var cuda, xpu bool
	for _, d := range devices {
		byPCI[strings.ToLower(d.Identity)] = d.ID
		cuda = cuda || d.Platform == "cuda"
		xpu = xpu || d.Platform == "xpu"
	}
	out := map[string]uint64{}
	member := map[int]bool{}
	for _, pid := range pids {
		member[pid] = true
	}
	if cuda {
		if err := nvidiaMemory(member, byPCI, out); err != nil {
			return out, err
		}
	}
	if xpu {
		for _, pid := range pids {
			drmMemory(pid, byPCI, out)
		}
	}
	return out, nil
}

func nvidiaMemory(member map[int]bool, byPCI map[string]string, out map[string]uint64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second) // a wedged driver must not hang the sampler
	defer cancel()
	raw, err := exec.CommandContext(ctx, "nvidia-smi", "--query-compute-apps=pid,gpu_bus_id,used_memory", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return fmt.Errorf("nvidia-smi: %w", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		f := strings.Split(line, ",")
		if len(f) != 3 {
			continue
		}
		pid, _ := strconv.Atoi(strings.TrimSpace(f[0]))
		if !member[pid] {
			continue
		}
		mib, err := strconv.ParseUint(strings.TrimSpace(f[2]), 10, 64)
		if err != nil {
			return fmt.Errorf("nvidia-smi reports no memory for pid %d", pid)
		}
		if id, ok := byPCI[normalizePCI(f[1])]; ok {
			out[id] += mib << 20
		}
	}
	return nil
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
func drmMemory(pid int, byPCI map[string]string, out map[string]uint64) {
	dir := fmt.Sprintf("/proc/%d/fdinfo", pid)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	seen := map[string]bool{}
	for _, e := range entries {
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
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
		key := pdev + "/" + client
		if id, ok := byPCI[pdev]; ok && client != "" && !seen[key] {
			seen[key] = true
			out[id] += vram
		}
	}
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
