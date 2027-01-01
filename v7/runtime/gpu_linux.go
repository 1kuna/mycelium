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
	"sync"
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

// deviceUse sums device memory belonging to the members of one attempt and
// reads whether its devices are computing. A CUDA card reports only its own
// use, so a neighbor's work there also counts as this attempt's.
func deviceUse(devices []contract.Device, pids []int, cuda computeMemory) (deviceUsage, error) {
	use := deviceUsage{memory: map[string]uint64{}, metered: true}
	out := use.memory
	byPCI := map[string]string{}
	for _, d := range devices {
		pci := strings.ToLower(d.Identity)
		switch d.Platform {
		case "cuda":
			if d.Guest {
				use.metered = false
				continue
			}
			if cuda.err != nil {
				return use, cuda.err
			}
			work, ok := cuda.work[pci]
			use.work += work
			use.metered = use.metered && ok
			for _, pid := range pids {
				v := cuda.byPID[pid][pci]
				if v.err != nil {
					return use, v.err
				}
				out[d.ID] += v.bytes
			}
		case "xpu":
			byPCI[pci] = d.ID
		default:
			use.metered = false
		}
	}
	if len(byPCI) != 0 {
		for _, pid := range pids {
			cycles, err := drmUse(fmt.Sprintf("/proc/%d", pid), byPCI, out)
			if err != nil {
				return use, err
			}
			use.work += cycles
		}
	}
	return use, nil
}

type gpuReading struct {
	bytes uint64
	err   error
}

type computeMemory struct {
	byPID map[int]map[string]gpuReading
	work  map[string]uint64 // PCI address -> cudaWork
	err   error
}

func (c computeMemory) omitsPID(pid int) bool {
	_, seen := c.byPID[pid]
	return c.err == nil && c.byPID != nil && !seen
}

// CUDASnapshot shares one driver observation across a local probe's processes.
type CUDASnapshot struct {
	memory computeMemory
	seen   map[*process]bool
}

func ObserveCUDA(ctx context.Context, attempts []contract.Process) CUDASnapshot {
	s := CUDASnapshot{seen: make(map[*process]bool)}
	for _, attempt := range attempts {
		if p, ok := attempt.(*process); ok && p.plan.readsCUDAProcesses() {
			s.seen[p] = true
		}
	}
	if len(s.seen) > 0 {
		s.memory = readComputeMemory(ctx)
	}
	return s
}

// HostReadings measures process memory now, even with no usable CUDA sample.
// Only trees present when the driver was asked can use its answer.
func (s CUDASnapshot) HostReadings(attempts []contract.Process) []contract.AttemptReading {
	return readings(attempts, func(p *process) (computeMemory, bool) {
		if !p.plan.readsCUDAProcesses() {
			return computeMemory{}, false
		}
		return s.memory, !s.seen[p] || s.memory.err != nil
	})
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
	out.work = cudaWork.read(ctx)
	return out
}

// cudaWork turns each card's utilization into a counter that moves while
// the card computes. Memory samples run several times a second, so it asks
// the driver again only once its last answer is seconds old.
var cudaWork cudaMeter

type cudaMeter struct {
	mu   sync.Mutex
	at   time.Time
	work map[string]uint64
}

func (m *cudaMeter) read(ctx context.Context) map[string]uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if time.Since(m.at) < 5*time.Second {
		return m.work
	}
	next := map[string]uint64{} // a card the driver does not answer for is unmetered
	raw, err := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=pci.bus_id,utilization.gpu", "--format=csv,noheader,nounits").Output()
	if err == nil {
		for line := range strings.Lines(string(raw)) {
			pci, busy, _ := strings.Cut(line, ",")
			if n, err := strconv.ParseUint(strings.TrimSpace(busy), 10, 64); err == nil {
				pci = normalizePCI(pci)
				next[pci] = m.work[pci] + n
			}
		}
	}
	m.at, m.work = time.Now(), next
	return next
}

// normalizePCI turns nvidia-smi's 00000000:01:00.0 into sysfs 0000:01:00.0.
func normalizePCI(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	if dom, rest, ok := strings.Cut(s, ":"); ok && len(dom) > 4 {
		s = dom[len(dom)-4:] + ":" + rest
	}
	return s
}

// drmUse adds one process's resident VRAM per DRM client, counting each
// client once however many descriptors share it, and returns the engine time
// its clients have used.
func drmUse(proc string, byPCI map[string]string, out map[string]uint64) (work uint64, err error) {
	dir := filepath.Join(proc, "fdinfo")
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return 0, nil // the process exited between the membership and fdinfo reads
	}
	if err != nil {
		return 0, err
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
			return 0, err
		}
		var pdev, client string
		var vram, cycles uint64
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
			case strings.HasPrefix(k, "drm-cycles-"), strings.HasPrefix(k, "drm-engine-") && !strings.HasPrefix(k, "drm-engine-capacity-"):
				n, _ := strconv.ParseUint(strings.TrimSuffix(v, " ns"), 10, 64)
				cycles += n
			}
		}
		f.Close()
		if err := sc.Err(); err != nil && !os.IsNotExist(err) {
			return 0, err
		}
		key := pdev + "/" + client
		if id, ok := byPCI[pdev]; ok && client != "" && !seen[key] {
			seen[key] = true
			out[id] += vram
			work += cycles
		}
	}
	return work, nil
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
