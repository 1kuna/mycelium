package runtime

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const cgroupRoot = "/sys/fs/cgroup"

// cgroupGroup is one attempt's cgroup under the worker slice: memory cap,
// CPU weight, freeze and exact kill by the kernel.
type cgroupGroup struct {
	path   string
	fd     *os.File // held until the supervisor is placed (CLONE_INTO_CGROUP)
	weight int
}

// setupSlice prepares the delegated slice: the worker moves itself into a
// leaf when it lives in the slice (cgroup v2 forbids processes beside
// enabled controllers), then enables the controllers attempts use.
func setupSlice(slice string) (string, error) {
	if strings.HasSuffix(slice, ".service") && !strings.Contains(slice, "/") {
		// The installed worker's own unit: systemd delegates its cgroup and
		// runs the worker in the "worker" subgroup (DelegateSubgroup).
		out, err := exec.Command("systemctl", "--user", "show", "--property=ControlGroup", "--value", slice).Output()
		group := strings.TrimSpace(string(out))
		if err != nil || group == "" {
			return "", fmt.Errorf("runtime: the cgroup of %s is unknown: %v", slice, err)
		}
		slice = group
	}
	if !filepath.IsAbs(slice) || !strings.HasPrefix(slice, cgroupRoot+"/") {
		slice = filepath.Join(cgroupRoot, slice)
	}
	if _, err := os.Stat(filepath.Join(slice, "cgroup.controllers")); err != nil {
		return "", fmt.Errorf("runtime: worker slice %s is not a cgroup v2 directory: %w", slice, err)
	}
	self, err := ownCgroup()
	if err != nil {
		return "", err
	}
	if self == slice {
		leaf := filepath.Join(slice, "worker")
		if err := os.MkdirAll(leaf, 0o755); err != nil {
			return "", err
		}
		if err := os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())), 0); err != nil {
			return "", fmt.Errorf("runtime: move worker into its leaf: %w", err)
		}
	}
	if err := os.WriteFile(filepath.Join(slice, "cgroup.subtree_control"), []byte("+cpu +memory"), 0); err != nil {
		return "", fmt.Errorf("runtime: enable cpu and memory controllers in %s: %w", slice, err)
	}
	return slice, nil
}

func ownCgroup() (string, error) {
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if rest, ok := strings.CutPrefix(line, "0::"); ok {
			return filepath.Join(cgroupRoot, rest), nil
		}
	}
	return "", fmt.Errorf("runtime: not on the cgroup v2 hierarchy")
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9._-]`)

func newCgroup(slice string, p *plan) (*cgroupGroup, error) {
	name := fmt.Sprintf("attempt-%s-%d", unsafeName.ReplaceAllString(p.Ref.Job, "_"), p.Ref.Attempt)
	g := &cgroupGroup{path: filepath.Join(slice, name), weight: cpuWeight(p.Cores)}
	if err := os.Mkdir(g.path, 0o755); err != nil {
		return nil, fmt.Errorf("runtime: attempt cgroup: %w", err)
	}
	weight := g.weight
	if p.Background {
		weight = 1
	}
	settings := [][2]string{{"cpu.weight", strconv.Itoa(weight)}, {"memory.oom.group", "1"}}
	if p.MemoryLimit > 0 {
		settings = append(settings, [2]string{"memory.max", strconv.FormatUint(p.MemoryLimit, 10)}, [2]string{"memory.swap.max", "0"})
	}
	for _, s := range settings {
		if err := g.write(s[0], s[1]); err != nil {
			os.Remove(g.path)
			return nil, err
		}
	}
	if len(p.DeviceMemoryLimits) != 0 {
		if err := g.limitDeviceMemory(p); err != nil {
			os.Remove(g.path)
			return nil, err
		}
	}
	fd, err := os.Open(g.path)
	if err != nil {
		os.Remove(g.path)
		return nil, err
	}
	g.fd = fd
	return g, nil
}

// DeviceMemoryRegions enables the delegated controller and returns PCI
// addresses with a single VRAM region. Multi-tile cards need an aggregate
// card budget, which several independent region limits cannot enforce.
func DeviceMemoryRegions(slice string) map[string]string {
	if !strings.HasPrefix(slice, cgroupRoot+"/") {
		return nil
	}
	data, err := os.ReadFile(filepath.Join(slice, "dmem.max"))
	if err != nil || os.WriteFile(filepath.Join(slice, "cgroup.subtree_control"), []byte("+dmem"), 0) != nil {
		return nil
	}
	return singleVRAMRegions(data)
}

func singleVRAMRegions(data []byte) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(string(data), "\n") {
		parts := strings.Split(strings.SplitN(line, " ", 2)[0], "/")
		if len(parts) != 3 || parts[0] != "drm" || !strings.HasPrefix(parts[2], "vram") {
			continue
		}
		if _, ok := out[parts[1]]; ok {
			out[parts[1]] = ""
		} else {
			out[parts[1]] = strings.Join(parts, "/")
		}
	}
	return out
}

func (g *cgroupGroup) limitDeviceMemory(p *plan) error {
	data, err := os.ReadFile(filepath.Join(g.path, "dmem.max"))
	if err != nil {
		return fmt.Errorf("runtime: cannot enforce device memory: %w", err)
	}
	regions := singleVRAMRegions(data)
	limits := map[string]uint64{}
	uncapped := map[string]bool{}
	for _, d := range p.Devices {
		bytes, ok := p.DeviceMemoryLimits[d.ID]
		if !ok {
			uncapped[d.Identity] = true
			continue
		}
		region := regions[d.Identity]
		if bytes == 0 || d.Platform != "xpu" || d.Guest || d.Unified || region == "" {
			return fmt.Errorf("runtime: no enforceable VRAM budget for %s", d.ID)
		}
		limits[region] = bytes
	}
	if len(limits) != len(p.DeviceMemoryLimits) {
		return fmt.Errorf("runtime: device memory budget does not match the assigned devices")
	}
	// Also contain usage on unassigned cards. Visibility masks only control
	// runtime enumeration, and native command trees can open other devices.
	for _, line := range strings.Split(string(data), "\n") {
		region, _, ok := strings.Cut(line, " ")
		parts := strings.SplitN(region, "/", 3)
		if !ok || len(parts) == 3 && parts[0] == "drm" && uncapped[parts[1]] {
			continue
		}
		if err := g.write("dmem.max", fmt.Sprintf("%s %d", region, limits[region])); err != nil {
			return err
		}
	}
	return nil
}

func cappedDeviceMemory(g group, p *plan) (map[string]uint64, error) {
	cg, ok := g.(*cgroupGroup)
	if !ok {
		return nil, fmt.Errorf("runtime: device memory cap has no cgroup")
	}
	data, err := os.ReadFile(filepath.Join(cg.path, "dmem.current"))
	if err != nil {
		return nil, err
	}
	regions := singleVRAMRegions(data)
	usage := map[string]uint64{}
	for _, line := range strings.Split(string(data), "\n") {
		region, bytes, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		if n, err := strconv.ParseUint(bytes, 10, 64); err == nil {
			usage[region] = n
		}
	}
	out := make(map[string]uint64, len(p.Devices))
	for _, d := range p.Devices {
		if _, capped := p.DeviceMemoryLimits[d.ID]; !capped {
			continue
		}
		bytes, ok := usage[regions[d.Identity]]
		if !ok {
			return nil, fmt.Errorf("runtime: missing dmem.current region for %s", d.ID)
		}
		out[d.ID] = bytes
	}
	return out, nil
}

// cpuWeight is proportional to the attempt's measured cores; the cgroup
// default of 100 is one core.
func cpuWeight(cores float64) int {
	return max(1, min(10000, int(cores*100+0.5)))
}

func (g *cgroupGroup) write(file, value string) error {
	if err := os.WriteFile(filepath.Join(g.path, file), []byte(value), 0); err != nil {
		return fmt.Errorf("runtime: %s: %w", file, err)
	}
	return nil
}

func (g *cgroupGroup) keyed(file string) (map[string]uint64, error) {
	f, err := os.Open(filepath.Join(g.path, file))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]uint64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if k, v, ok := strings.Cut(sc.Text(), " "); ok {
			out[k], _ = strconv.ParseUint(v, 10, 64)
		}
	}
	return out, sc.Err()
}

func (g *cgroupGroup) id() string { return "cgroup:" + g.path }

func (g *cgroupGroup) started(int) {
	if g.fd != nil {
		g.fd.Close()
		g.fd = nil
	}
}

func (g *cgroupGroup) contained() bool { return true }

func (g *cgroupGroup) members() ([]int, error) {
	data, err := os.ReadFile(filepath.Join(g.path, "cgroup.procs"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []int
	for _, f := range strings.Fields(string(data)) {
		if pid, err := strconv.Atoi(f); err == nil {
			out = append(out, pid)
		}
	}
	return out, nil
}

// waitEvent waits until cgroup.events shows key at want. The kernel updates
// it asynchronously after freeze and kill requests.
func (g *cgroupGroup) waitEvent(key string, want uint64) error {
	pause := time.Millisecond
	for {
		ev, err := g.keyed("cgroup.events")
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if ev[key] == want {
			return nil
		}
		time.Sleep(pause)
		pause = min(2*pause, 50*time.Millisecond)
	}
}

func (g *cgroupGroup) freeze() error {
	if err := g.write("cgroup.freeze", "1"); err != nil {
		return err
	}
	return g.waitEvent("frozen", 1)
}

func (g *cgroupGroup) thaw(background bool) error {
	weight := g.weight
	if background {
		weight = 1
	}
	if err := g.write("cpu.weight", strconv.Itoa(weight)); err != nil {
		return err
	}
	return g.write("cgroup.freeze", "0")
}

func (g *cgroupGroup) kill() error {
	if _, err := os.Stat(g.path); os.IsNotExist(err) {
		return nil
	}
	if err := g.write("cgroup.kill", "1"); err != nil {
		return err
	}
	return g.waitEvent("populated", 0)
}

// memory is the counting rule's anon + shmem + kernel, excluding page cache.
func (g *cgroupGroup) memory() (uint64, float64, error) {
	st, err := g.keyed("memory.stat")
	if err != nil {
		return 0, 0, err
	}
	cpu, err := g.keyed("cpu.stat")
	if err != nil {
		return 0, 0, err
	}
	used := st["anon"] + st["shmem"] + st["kernel"]
	seconds := float64(cpu["usage_usec"]) / 1e6
	if _, ok := st["kernel"]; !ok {
		return used, seconds, fmt.Errorf("runtime: memory.stat has no kernel counter")
	}
	return used, seconds, nil
}

// peak is memory.peak: every byte charged to the cgroup, page cache too, so
// at most the counting rule's own peak plus cache (Linux 5.19 and later).
func (g *cgroupGroup) peak() uint64 {
	data, err := os.ReadFile(filepath.Join(g.path, "memory.peak"))
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	return n
}

func (g *cgroupGroup) oomKilled() bool {
	ev, err := g.keyed("memory.events")
	return err == nil && (ev["oom_kill"] > 0 || ev["oom_group_kill"] > 0)
}

func (g *cgroupGroup) close() {
	g.started(0)
	os.Remove(g.path)
}
