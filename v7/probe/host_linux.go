package probe

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

var procMeminfo = "/proc/meminfo"

func meminfo() (map[string]uint64, error) {
	f, err := os.Open(procMeminfo)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readMeminfo(f)
}

func readMeminfo(r io.Reader) (map[string]uint64, error) {
	out := map[string]uint64{}
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if ok {
			value, inKB := strings.CutSuffix(strings.TrimSpace(v), " kB")
			if !inKB {
				continue // kernel counts such as HugePages_Total are not byte readings
			}
			kb, err := strconv.ParseUint(value, 10, 54)
			if err != nil {
				continue // each caller requires only the counters it uses
			}
			out[k] = kb << 10
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func jobRAM(slice string) (uint64, error) {
	m, err := meminfo()
	if err != nil {
		return 0, err
	}
	if total := m["MemTotal"]; total != 0 {
		groups, err := runtime.JobCgroups(slice)
		if err != nil {
			return 0, err
		}
		p, _, err := limitMemory(contract.Pool{CapacityBytes: total}, groups, false)
		return p.CapacityBytes, err
	}
	return 0, errors.New("probe: /proc/meminfo has no usable MemTotal")
}

func hostMemory() (contract.Pool, error) {
	p, _, err := scopedMemory("")
	return p, err
}

func scopedMemory(slice string) (contract.Pool, string, error) {
	m, err := meminfo()
	if err != nil {
		return contract.Pool{}, "", err
	}
	p, err := procMemory(m)
	if err != nil {
		return contract.Pool{}, "", err
	}
	groups, err := runtime.JobCgroups(slice)
	if err != nil {
		return contract.Pool{}, "", err
	}
	return limitMemory(p, groups, true)
}

func procMemory(m map[string]uint64) (contract.Pool, error) {
	avail, ok := m["MemAvailable"]
	if !ok {
		return contract.Pool{}, errors.New("probe: /proc/meminfo has no MemAvailable")
	}
	// MemAvailable includes cache the CUDA allocator may not be able
	// to reclaim. Keep both readings from the same /proc snapshot.
	pool := contract.Pool{CapacityBytes: m["MemTotal"], FreeBytes: avail,
		ReclaimableBytes: avail - min(avail, m["MemFree"])}
	if mayDrop() {
		if clean, ok := cleanCache(m); ok {
			pool.ReleasableBytes = min(pool.ReclaimableBytes, kept.outOf(clean, time.Now()))
		}
	} else {
		pool.CacheAdvice = contract.CacheNeedsPermission
	}
	return pool, nil
}

func readCPU(cpus string) (uint64, uint64, error) {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0, err
	}
	if cpus == "" {
		return readCPUTicks(data)
	}
	return readCPUList(data, cpus)
}

func readCPUList(data []byte, cpus string) (busy, total uint64, err error) {
	wanted := map[string]bool{}
	for part := range strings.SplitSeq(cpus, ",") {
		first, last, _ := strings.Cut(part, "-")
		a, _ := strconv.Atoi(first)
		b := a
		if last != "" {
			b, _ = strconv.Atoi(last)
		}
		for n := a; n <= b; n++ {
			wanted["cpu"+strconv.Itoa(n)] = true
		}
	}
	for line := range strings.Lines(string(data)) {
		key, _, _ := strings.Cut(line, " ")
		if wanted[key] {
			b, t, err := readCPUTicks([]byte("cpu" + line[len(key):]))
			if err != nil {
				return 0, 0, err
			}
			busy, total = busy+b, total+t
			delete(wanted, key)
		}
	}
	if len(wanted) > 0 {
		return 0, 0, errors.New("probe: missing CPU counters for the job CPU set")
	}
	return busy, total, nil
}

func readCPUTicks(data []byte) (uint64, uint64, error) {
	line, _, _ := strings.Cut(string(data), "\n")
	f := strings.Fields(line)
	if len(f) < 9 || f[0] != "cpu" {
		return 0, 0, errors.New("probe: malformed /proc/stat")
	}
	n := make([]uint64, 8)
	for i := range n {
		value, err := strconv.ParseUint(f[i+1], 10, 64)
		if err != nil {
			return 0, 0, errors.New("probe: malformed /proc/stat CPU counter")
		}
		n[i] = value
	}
	busy := n[0] + n[1] + n[2] + n[5] + n[6] + n[7] // user nice system irq softirq steal
	return busy, busy + n[3] + n[4], nil            // + idle iowait
}

func diskBytes() uint64 { return runtime.HostDiskBytes() }

func osVersion() string {
	var u unix.Utsname
	unix.Uname(&u)
	return unix.ByteSliceToString(u.Release[:]) + " " + unix.ByteSliceToString(u.Version[:])
}

func readTrim(path string) string {
	b, _ := os.ReadFile(path)
	return strings.TrimSpace(string(b))
}

func chassis() string {
	supplies, _ := filepath.Glob("/sys/class/power_supply/*/type")
	for _, s := range supplies {
		if readTrim(s) == "Battery" {
			return "laptop"
		}
	}
	switch readTrim("/sys/class/dmi/id/chassis_type") {
	case "8", "9", "10", "14", "31", "32":
		return "laptop"
	case "17", "23", "28", "29":
		return "server"
	}
	return "desktop"
}

// containment is cgroup-v2 when the worker has a delegated slice
// (NodeConfig.Slice) that can hand each attempt the memory controller: the
// runner then gives every attempt its own cgroup and memory limit.
func containment(slice string) string {
	if slice == "" {
		return "none"
	}
	if !filepath.IsAbs(slice) {
		slice = filepath.Join("/sys/fs/cgroup", slice)
	}
	if slices.Contains(strings.Fields(readTrim(filepath.Join(slice, "cgroup.controllers"))), "memory") {
		return "cgroup-v2"
	}
	return "none"
}

// OOMD names the systemd unit around this user's services that systemd-oomd
// watches, or "". Under memory pressure it kills whichever group below that
// unit reclaims most, whatever the worker and the kernel's scores say. Some
// distributions turn it on for every user.
func OOMD(ctx context.Context) string {
	if exec.CommandContext(ctx, "systemctl", "is-active", "--quiet", "systemd-oomd").Run() != nil {
		return ""
	}
	uid := strconv.Itoa(os.Getuid())
	for _, unit := range []string{"user@" + uid + ".service", "user-" + uid + ".slice", "user.slice", "-.slice"} {
		out, _ := exec.CommandContext(ctx, "systemctl", "show", "--value", "-p", "ManagedOOMMemoryPressure", "-p", "ManagedOOMSwap", "--", unit).Output()
		if slices.Contains(strings.Fields(string(out)), "kill") {
			return unit
		}
	}
	return ""
}

// allowSleep: Linux gives no sleep announcement to hold.
func allowSleep() {}

// pciGPU is one display or accelerator function in sysfs, the physical
// truth that runtimes are matched against.
type pciGPU struct{ addr, vendor, driver string }

func pciGPUs() []pciGPU {
	classes, _ := filepath.Glob("/sys/bus/pci/devices/*/class")
	var out []pciGPU
	for _, c := range classes {
		class, err := strconv.ParseUint(readTrim(c), 0, 32)
		if err != nil || class>>16 != 0x03 && class>>16 != 0x12 {
			continue
		}
		dir := filepath.Dir(c)
		driver, _ := os.Readlink(filepath.Join(dir, "driver"))
		out = append(out, pciGPU{filepath.Base(dir), readTrim(filepath.Join(dir, "vendor")), filepath.Base(driver)})
	}
	slices.SortFunc(out, func(a, b pciGPU) int { return strings.Compare(a.addr, b.addr) })
	return out
}

// devices lists CUDA cards (selectors in PCI order, as CUDA_DEVICE_ORDER=
// PCI_BUS_ID numbers them) and discrete Xe cards (Level Zero's PCI order).
// A card the driver can't describe is listed with its fault.
func devices(ctx context.Context, ram uint64) ([]contract.Device, error) {
	gpus := pciGPUs()
	var out []contract.Device
	var nvidia []pciGPU
	var intel []pciGPU
	for _, g := range gpus {
		switch g.vendor {
		case "0x10de":
			nvidia = append(nvidia, g)
		case "0x8086":
			if g.driver == "xe" || g.driver == "i915" {
				intel = append(intel, g)
			}
		}
	}
	private := (len(nvidia) > 0 || len(intel) > 0) && privateDevices()
	if len(nvidia) > 0 {
		info, err := nvidiaQuery(ctx, "pci.bus_id,uuid,name,memory.total,driver_version")
		mapped := map[string]bool{}
		visible := 0
		for i, g := range nvidia {
			row, ok := info[g.addr]
			node := runtime.NVIDIADeviceNode(g.addr)
			if !ok && !cudaDevicePresent(node, private) {
				continue
			}
			mapped[node] = true
			d := contract.Device{ID: "cuda:" + strconv.Itoa(i), Platform: "cuda", Selector: strconv.Itoa(visible), Identity: g.addr}
			visible++
			switch {
			case err != nil:
				d.Fault = "driver_unavailable"
			case !ok:
				d.Fault = "not_seen_by_driver"
			default:
				d.Fingerprint = row[2] + " " + row[1] + " driver " + row[4]
				if mib, err := strconv.ParseUint(row[3], 10, 64); err == nil {
					d.MemoryBytes = mib << 20
				} else {
					d.MemoryBytes, d.Unified = ram, true // no card memory of its own
				}
			}
			out = append(out, d)
		}
		// A broken driver can hide the PCI-to-minor mapping. Report the
		// exposed device nodes without guessing which PCI cards they are.
		if private && err != nil {
			nodes, _ := filepath.Glob("/dev/nvidia[0-9]*")
			for _, node := range nodes {
				name := filepath.Base(node)
				if _, err := strconv.ParseUint(strings.TrimPrefix(name, "nvidia"), 10, 32); err == nil && !mapped[node] && cudaDevicePresent(node, true) {
					out = append(out, contract.Device{ID: "cuda:" + name, Platform: "cuda", Fault: "driver_unavailable"})
				}
			}
		}
	}
	visible := 0
	for i, g := range intel {
		if g.driver != "xe" {
			visible++ // i915 cards can still have a Level Zero ordinal
			continue
		}
		total, _, err := xeMemory(g.addr)
		if private && errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.EPERM) {
			continue
		}
		selector := strconv.Itoa(visible)
		visible++
		if err == nil && total == 0 {
			continue // integrated: no VRAM, not an XPU card
		}
		d := contract.Device{ID: "xpu:" + strconv.Itoa(i), Platform: "xpu", Selector: selector, Identity: g.addr, MemoryBytes: total,
			Fingerprint: readTrim(filepath.Join("/sys/bus/pci/devices", g.addr, "device")) + " xe " + osVersion()}
		if err != nil {
			d.Fault = "memory_unreadable"
		}
		out = append(out, d)
	}
	return out, nil
}

// A PCI function can be visible in sysfs while its device nodes are
// withheld by the container or service. Keep other driver failures visible.
func cudaDevicePresent(path string, private bool) bool {
	if path == "" {
		return !private // PCI alone can describe a broken card on the host
	}
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err == nil {
		unix.Close(fd)
	}
	return !(private && errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.EPERM))
}

// devtmpfs is the kernel's device view. Docker and systemd PrivateDevices
// supply a separate tmpfs; an absent node there is evidence of isolation.
func privateDevices() bool {
	b, _ := os.ReadFile("/proc/self/mountinfo")
	for line := range strings.Lines(string(b)) {
		pre, post, _ := strings.Cut(line, " - ")
		f := strings.Fields(pre)
		if len(f) > 4 && f[4] == "/dev" {
			return strings.HasPrefix(post, "tmpfs ")
		}
	}
	return false
}

// nvidiaQuery returns nvidia-smi --query-gpu rows keyed by sysfs PCI address.
func nvidiaQuery(ctx context.Context, fields string) (map[string][]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second) // a wedged driver must not hang the worker
	defer cancel()
	raw, err := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu="+fields, "--format=csv,noheader,nounits").Output()
	if err != nil {
		return nil, fmt.Errorf("probe: nvidia-smi: %w", err)
	}
	out := map[string][]string{}
	columns := strings.Count(fields, ",") + 1
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		f := strings.Split(line, ",")
		if len(f) < columns {
			continue
		}
		for i := range f {
			f[i] = strings.TrimSpace(f[i])
		}
		out[normalizePCI(f[0])] = f
	}
	return out, nil
}

func normalizePCI(s string) string {
	s = strings.ToLower(s)
	if dom, rest, ok := strings.Cut(s, ":"); ok && len(dom) > 4 {
		s = dom[len(dom)-4:] + ":" + rest
	}
	return s
}

func deviceFree(ctx context.Context, devs []contract.Device) (map[string]uint64, error) {
	out := map[string]uint64{}
	var cuda bool
	var readErr error
	for _, d := range devs {
		cuda = cuda || d.Platform == "cuda" && !d.Unified && d.Fault == ""
		if d.Platform == "xpu" && d.Fault == "" {
			total, used, err := xeMemory(d.Identity)
			if err != nil {
				readErr = err
				continue
			}
			out[d.ID] = total - min(total, used)
		}
	}
	if cuda {
		info, err := nvidiaQuery(ctx, "pci.bus_id,memory.free")
		if err != nil {
			return out, err
		}
		for _, d := range devs {
			if d.Platform != "cuda" || d.Unified || d.Fault != "" {
				continue
			}
			row := info[strings.ToLower(d.Identity)]
			if len(row) < 2 {
				readErr = errors.New("probe: missing CUDA free memory")
				continue
			}
			mib, err := strconv.ParseUint(row[1], 10, 64)
			if err != nil {
				readErr = err
				continue
			}
			out[d.ID] = mib << 20
		}
	}
	return out, readErr
}

// xeMemory asks the xe driver for its VRAM regions (DRM_XE_DEVICE_QUERY,
// DRM_XE_DEVICE_QUERY_MEM_REGIONS) through the card's render node.
func xeMemory(pci string) (total, used uint64, err error) {
	nodes, _ := filepath.Glob(filepath.Join("/sys/bus/pci/devices", pci, "drm", "renderD*"))
	if len(nodes) == 0 {
		return 0, 0, fmt.Errorf("probe: xe render node unavailable: %w", os.ErrNotExist)
	}
	if len(nodes) > 1 {
		return 0, 0, errors.New("probe: multiple xe render nodes")
	}
	fd, err := unix.Open("/dev/dri/"+filepath.Base(nodes[0]), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return 0, 0, err
	}
	defer unix.Close(fd)
	type query struct {
		Extensions uint64
		Query      uint32
		Size       uint32
		Data       uint64
		Reserved   [2]uint64
	}
	const ioctlQuery, memRegions, regionSize = 0xc0286440, 1, 88
	q := query{Query: memRegions}
	ioctl := func() error {
		if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), ioctlQuery, uintptr(unsafe.Pointer(&q))); errno != 0 {
			return errno
		}
		return nil
	}
	if err := ioctl(); err != nil {
		return 0, 0, err
	}
	if q.Size < 8 || q.Size > 8+64*regionSize {
		return 0, 0, errors.New("probe: xe memory query size")
	}
	buf := make([]byte, q.Size)
	q.Data = uint64(uintptr(unsafe.Pointer(&buf[0])))
	err = ioctl()
	goruntime.KeepAlive(buf)
	if err != nil {
		return 0, 0, err
	}
	n := binary.LittleEndian.Uint32(buf)
	for i := uint32(0); i < n && int(8+(i+1)*regionSize) <= len(buf); i++ {
		r := buf[8+i*regionSize:]
		if binary.LittleEndian.Uint16(r) == 1 { // DRM_XE_MEM_REGION_CLASS_VRAM
			total += binary.LittleEndian.Uint64(r[8:])
			used += binary.LittleEndian.Uint64(r[16:])
		}
	}
	return total, used, nil
}

type owner struct {
	idle     time.Duration // -1 unknown
	ac, cool bool
}

func ownerSignals(ctx context.Context) owner {
	return owner{idle: loginIdle(ctx), ac: onMains(), cool: cool()}
}

type pressureReading struct {
	file  *os.File
	until time.Time
	scope string
}

func (p *pressureReading) close() {
	if p.file != nil {
		p.file.Close()
		p.file = nil
	}
}

// The kernel notifies at most once per window, so a stall counts as current
// until the window after its last notification has passed.
const (
	pressureStall  = 50 * time.Millisecond
	pressureWindow = 2 * time.Second
)

// Use the kernel's PSI notification for 50 ms of full memory stalls, the
// full-stall threshold illustrated in the PSI documentation, in its shortest
// unprivileged window (2 s). The average and total also count brief stalls
// that occur with ample RAM.
func openPressure() pressureReading { return openPressureAt("") }

func openPressureAt(scope string) pressureReading {
	path := "/proc/pressure/memory"
	if scope != "" {
		path = filepath.Join(scope, "memory.pressure")
	}
	p := pressureReading{scope: scope}
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NONBLOCK, 0)
	if err != nil {
		return p
	}
	if _, err := fmt.Fprintf(f, "full %d %d\n", pressureStall.Microseconds(), pressureWindow.Microseconds()); err != nil {
		f.Close()
		return p
	}
	p.file = f
	return p
}

func (p *pressureReading) use(scope string) {
	if scope != p.scope {
		p.close()
		*p = openPressureAt(scope)
	}
}

func (p *pressureReading) read(now time.Time) bool {
	if p.file == nil {
		return false
	}
	fds := []unix.PollFd{{Fd: int32(p.file.Fd()), Events: unix.POLLPRI}}
	if _, err := unix.Poll(fds, 0); err == nil && fds[0].Revents&unix.POLLPRI != 0 {
		p.until = now.Add(pressureWindow)
	}
	return now.Before(p.until)
}

// loginIdle is the shortest idle time of an active graphical or terminal
// session (logind's idle hint), or -1 when logind reports none.
func loginIdle(ctx context.Context) time.Duration {
	out, err := exec.CommandContext(ctx, "loginctl", "list-sessions", "--no-legend").Output()
	if err != nil {
		return -1
	}
	awake, _ := clocks()
	best := time.Duration(-1)
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if ctx.Err() != nil {
			break
		}
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		raw, err := exec.CommandContext(ctx, "loginctl", "show-session", f[0], "-p", "Active", "-p", "Class", "-p", "IdleHint", "-p", "IdleSinceHintMonotonic").Output()
		if err != nil {
			continue
		}
		props := map[string]string{}
		for _, kv := range strings.Split(string(raw), "\n") {
			if k, v, ok := strings.Cut(kv, "="); ok {
				props[k] = v
			}
		}
		if props["Active"] != "yes" || props["Class"] != "user" {
			continue
		}
		idle := time.Duration(0)
		if props["IdleHint"] == "yes" {
			since, _ := strconv.ParseInt(props["IdleSinceHintMonotonic"], 10, 64)
			idle = max(0, awake-time.Duration(since)*time.Microsecond)
		}
		if best < 0 || idle < best {
			best = idle
		}
	}
	return best
}

// onMains: a machine with no battery runs on mains; one with a battery is on
// mains while a Mains supply is online.
func onMains() bool {
	types, _ := filepath.Glob("/sys/class/power_supply/*/type")
	battery := false
	for _, t := range types {
		switch readTrim(t) {
		case "Mains":
			if readTrim(filepath.Join(filepath.Dir(t), "online")) == "1" {
				return true
			}
		case "Battery":
			battery = true
		}
	}
	return !battery
}

// cool: no thermal zone is at or above its lowest passive or hot trip point.
func cool() bool {
	zones, _ := filepath.Glob("/sys/class/thermal/thermal_zone*")
	for _, z := range zones {
		temp, err := strconv.ParseInt(readTrim(filepath.Join(z, "temp")), 10, 64)
		if err != nil {
			continue
		}
		types, _ := filepath.Glob(filepath.Join(z, "trip_point_*_type"))
		for _, t := range types {
			if kind := readTrim(t); kind == "passive" || kind == "hot" {
				trip, err := strconv.ParseInt(readTrim(strings.TrimSuffix(t, "_type")+"_temp"), 10, 64)
				if err == nil && trip > 0 && temp >= trip {
					return false
				}
			}
		}
	}
	return true
}

// clocks returns time awake and time including suspend since boot.
func clocks() (time.Duration, time.Duration) {
	var awake, all unix.Timespec
	unix.ClockGettime(unix.CLOCK_MONOTONIC, &awake)
	unix.ClockGettime(unix.CLOCK_BOOTTIME, &all)
	return time.Duration(awake.Nano()), time.Duration(all.Nano())
}

// sleepNotices: Linux announces suspend only over D-Bus (logind
// PrepareForSleep); the worker learns of a suspend on wake.
func sleepNotices() <-chan struct{} { return nil }
