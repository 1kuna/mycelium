package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// linuxHost groups attempts in cgroups under the worker slice (or by
// session where the host has none) and confines them with bubblewrap, or
// with Landlock and seccomp where namespaces are refused.
type linuxHost struct {
	probePidfd func() error
	slice      string // "" = no containment
	enforcer   string // bwrap | landlock | ""
	tool       string
}

func grantLaunchPlan(*plan) error { return nil }

func prepareDarwinJobLaunch(*plan, *time.Duration) error {
	return fmt.Errorf("Darwin job identities require macOS")
}

func armDarwinJobLease(*plan) error { return fmt.Errorf("Darwin job accounts require macOS") }

func darwinJobProcesses(string, string, []string) error {
	return fmt.Errorf("Darwin job identities require macOS")
}

func darwinRemoveAttempt(string) error {
	return fmt.Errorf("Darwin attempt removal requires macOS")
}

func protectWorker() error {
	// A same-user job must not read the token from this process's memory
	// or environment through /proc. Exec makes children dumpable again.
	return unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0)
}

func newHost(ctx context.Context, cfg Config) (host, error) {
	if err := protectWorker(); err != nil {
		return nil, err
	}
	h := linuxHost{probePidfd: checkPidfd}
	if cfg.Slice != "" {
		slice, err := setupSlice(ctx, cfg.Slice)
		if err != nil {
			return nil, err
		}
		h.slice = slice
	}
	select {
	case <-detectSandbox():
		h.enforcer, h.tool = hostSandbox.enforcer, hostSandbox.tool
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return h, nil
}

func custodyHost(cfg Config) host { return linuxHost{slice: WorkerSlice(cfg.Slice)} }

// WorkerSlice finds the jobs cgroup from the running worker's own unit.
// Reading it needs no service manager and creates no new cgroups.
func WorkerSlice(configured string) string {
	if isUnit(configured) {
		self, err := ownCgroup()
		if err != nil {
			return ""
		}
		for ; self != cgroupRoot && within(cgroupRoot, self); self = filepath.Dir(self) {
			if filepath.Base(self) == configured {
				return filepath.Join(filepath.Dir(self), contract.JobsUnit(configured))
			}
		}
		return ""
	}
	if configured != "" && !strings.HasPrefix(configured, cgroupRoot+"/") {
		configured = filepath.Join(cgroupRoot, configured)
	}
	return configured
}

type mode struct{ enforcer, tool string }

// sandboxMode is decided once per worker process: bubblewrap when it can
// create namespaces here, else Landlock when the kernel has it, else none.
var hostSandbox mode
var detectSandbox = sync.OnceValue(func() <-chan struct{} {
	done := make(chan struct{})
	go func() {
		hostSandbox = probeSandbox()
		close(done)
	}()
	return done
})

func sandboxMode() mode {
	<-detectSandbox()
	return hostSandbox
}

// knownSandbox is for the worker's description of itself, which its first
// check-in needs. A slow check leaves the sandbox out until the launcher is
// ready, when the worker reads its inventory again.
func knownSandbox() mode {
	select {
	case <-detectSandbox():
		return hostSandbox
	case <-time.After(2 * time.Second):
		return mode{}
	}
}

// AwaitSandbox waits for the check, for a process that has no custody to report
// and reads its sandbox only once.
func AwaitSandbox() { <-detectSandbox() }

func probeSandbox() mode {
	if bwrap, err := exec.LookPath("bwrap"); err == nil && probeBubblewrap(bwrap) == nil {
		return mode{"bwrap", bwrap}
	}
	if landlockABI() >= 1 {
		if _, err := unix.PrctlRetInt(unix.PR_GET_SECCOMP, 0, 0, 0, 0); err == nil {
			return mode{enforcer: "landlock"}
		}
	}
	return mode{}
}

func probeBubblewrap(bwrap string) error {
	// The answer holds for the life of the worker, so a busy machine gets
	// the time it needs. knownSandbox keeps custody from waiting for it.
	cmd := exec.Command(bwrap, "--unshare-user", "--unshare-pid", "--unshare-net", "--die-with-parent", "--ro-bind", "/", "/", "--dev", "/dev", "--proc", "/proc", "--", "/bin/true")
	cmd.Env = []string{}
	return cmd.Run()
}

const shm = "/dev/shm"

// ownShm is what gives a plain job its own /dev/shm. Files there are RAM, and
// in the machine's they would outlive the job, charged to nobody (#4001). This
// one ends with the last process that sees it. A new tmpfs may hold half the
// RAM, which is also the usual size of the machine's. The job gets more where
// that has more, which needs bubblewrap 0.7.
//
// It is nil where the job has to use the machine's: this bubblewrap can't do
// it, or the job needs something that the worker keeps there. Both can change
// while the worker runs, so each launch tries it, in a few milliseconds.
func (h linuxHost) ownShm(p *plan) []string {
	uses := slices.Concat([]string{p.Exe, p.Dirs.Root}, p.Policy.Write, p.Policy.Read, p.Policy.ReadOnly, p.Policy.InputPaths, p.Policy.ImageCopies)
	for _, view := range p.launchOverlays() {
		uses = append(uses, view.Image, view.Root)
	}
	if slices.ContainsFunc(canonicalAll(uses), func(path string) bool { return within(canonical(shm), path) }) {
		return nil
	}
	view := []string{"--tmpfs", shm}
	var fs unix.Statfs_t
	var ram unix.Sysinfo_t
	if unix.Statfs(shm, &fs) == nil && unix.Sysinfo(&ram) == nil {
		if size := fs.Blocks * uint64(fs.Bsize); size > uint64(ram.Totalram)*uint64(ram.Unit)/2 {
			view = append([]string{"--size", strconv.FormatUint(size, 10)}, view...)
		}
	}
	cmd := exec.Command(h.tool, slices.Concat([]string{"--unshare-user", "--die-with-parent", "--dev-bind", "/", "/"}, view, []string{"--", "/bin/sh", "-c", "test -w " + shm})...)
	cmd.Env = []string{}
	if cmd.Run() != nil {
		return nil
	}
	return view
}

func detectSandboxes() []string {
	if m := knownSandbox(); m.enforcer != "" {
		return []string{m.enforcer}
	}
	return nil
}

func (h linuxHost) checkControl() error {
	probe := h.probePidfd
	if probe == nil {
		probe = checkPidfd
	}
	return probe()
}

func (h linuxHost) admit(p *plan) error {
	if err := h.checkControl(); err != nil {
		return fmt.Errorf("runtime: pidfd process control: %w. If a container blocks it, allow pidfd_open and pidfd_send_signal in its seccomp profile", err)
	}
	switch {
	case p.Policy.IsolatedBuild && h.enforcer != "bwrap":
		return fmt.Errorf("runtime: isolated environment builds require bubblewrap")
	case len(p.Policy.ImageCopies) > 0 && (h.enforcer != "bwrap" || p.Policy.PrivateWheelCache == ""):
		return fmt.Errorf("%w: runtime requires bubblewrap to protect the copy", contract.ErrImageCopyUnavailable)
	case h.enforcer == "":
		return fmt.Errorf("runtime: this host has no kernel boundary for the token file: install bubblewrap or enable Landlock")
	case p.Overlay != nil && h.enforcer != "bwrap":
		return fmt.Errorf("runtime: environment overlay requires bubblewrap")
	case h.enforcer != "bwrap" && len(p.Policy.ReadOnly) > 0:
		return fmt.Errorf("runtime: a read-only worker cache requires bubblewrap")
	case h.enforcer == "landlock" && p.Policy.Sandbox && !p.Policy.Network && len(p.Policy.Ports) > 0:
		return fmt.Errorf("runtime: offline sidecars need a network namespace, which this host refuses")
	}
	p.Policy.Enforcer, p.Policy.Tool = h.enforcer, h.tool
	if p.Policy.Sandbox {
		p.Policy.Nodes = deviceNodes(p.Devices)
		if !p.Policy.IsolatedBuild {
			// Both enforcers consume Read. Private inputs already live in
			// scratch. Shared inputs need only their individual file or tree.
			for _, path := range p.Policy.InputPaths {
				if !containedIn(p.Policy.Write, path) {
					p.Policy.Read = append(p.Policy.Read, path)
				}
			}
			// A mask inside a bind is applied later. Never bind a child
			// of a hidden directory through the mask in the first place.
			p.Policy.Read = slices.DeleteFunc(compact(p.Policy.Read), func(path string) bool {
				return containedIn(p.Policy.Hide, path)
			})
		}
	} else {
		if h.enforcer == "bwrap" {
			p.Policy.Shm = h.ownShm(p)
		}
		// Only work with an XPU gets cooperative cleanup. Sandbox device
		// grants above already exclude unassigned cards.
		if !p.hasDevice("xpu") {
			p.Policy.Hide = append(p.Policy.Hide, xpuNodes()...)
		}
	}
	return nil
}

func (h linuxHost) renumbers(sandbox bool) bool { return sandbox && h.enforcer == "bwrap" }

func (h linuxHost) protectsPublicImages() bool { return h.enforcer == "bwrap" }

// SupportsRAMProbe is advertised only by runners that can require a Linux cgroup
// before launch and have no Intel graphics or compute device on this host.
func (r *Runner) SupportsRAMProbe() bool {
	return r.cfg.Slice != "" && knownSandbox().enforcer == "bwrap" && ramProbeHardware()
}

func ramProbeHardware() bool {
	const root = "/sys/bus/pci/devices"
	entries, err := os.ReadDir(root)
	if err != nil {
		return false
	}
	for _, e := range entries {
		class, err := os.ReadFile(filepath.Join(root, e.Name(), "class"))
		if err != nil {
			return false
		}
		code, err := strconv.ParseUint(strings.TrimSpace(string(class)), 0, 32)
		if err != nil {
			return false
		}
		if code>>16 != 0x03 && code>>16 != 0x12 {
			continue
		}
		vendor, err := os.ReadFile(filepath.Join(root, e.Name(), "vendor"))
		if err != nil || strings.TrimSpace(string(vendor)) == "0x8086" {
			return false
		}
	}
	return true
}

func (h linuxHost) newGroup(p *plan) (group, *syscall.SysProcAttr, error) {
	if p.RAMProbe && (h.slice == "" || h.enforcer != "bwrap" || p.MemoryLimit == 0 || len(p.Devices) != 0 || !ramProbeHardware()) {
		return nil, nil, errors.New("runtime: the CPU payload RAM limit is unavailable")
	}
	if p.RAMProbe {
		page := uint64(os.Getpagesize())
		p.MemoryLimit -= p.MemoryLimit % page // the kernel rounds up
		if p.MemoryLimit == 0 {
			return nil, nil, errors.New("runtime: the trial RAM limit is below one page")
		}
	}
	if h.slice == "" {
		return newSessionGroup(0, nil), &syscall.SysProcAttr{Setsid: true}, nil
	}
	g, err := h.newCgroup(p)
	if err != nil {
		return nil, nil, err
	}
	return g, &syscall.SysProcAttr{Setsid: true, UseCgroupFD: true, CgroupFD: int(g.fd.Fd())}, nil
}

func (h linuxHost) openGroup(c contract.Custody, p *plan) (group, error) {
	if err := h.checkControl(); err != nil {
		return nil, custodyError(err)
	}
	if path, ok := strings.CutPrefix(c.Group, "cgroup:"); ok {
		inside := func(group string) bool { return group != "" && group != path && within(group, path) }
		if !inside(h.slice) && !inside(besideUnit(h.slice)) {
			return nil, fmt.Errorf("runtime: custody cgroup %q is outside the worker slice", path)
		}
		return &cgroupGroup{path: path, probe: p.RAMProbe}, nil
	}
	sid, ok := strings.CutPrefix(c.Group, "session:")
	n, err := strconv.Atoi(sid)
	if !ok || err != nil || n != c.Leader {
		return nil, fmt.Errorf("runtime: custody group %q is not this attempt's session", c.Group)
	}
	g := newSessionGroup(n, nil)
	g.birth = c.Birth
	return g, nil
}

func (linuxHost) devices(p *plan, pids []int, cuda computeMemory) (deviceUsage, error) {
	return deviceUse(p.Devices, pids, cuda)
}

// Set the supervisor's cookie after exec, before it forks the launcher.
// Using its own thread group avoids a ptrace permission check during exec.
func preferWholeCores(ref contract.AttemptRef) {
	if data, err := os.ReadFile("/sys/devices/system/cpu/smt/active"); err == nil && strings.TrimSpace(string(data)) != "1" {
		return
	}
	if err := unix.Prctl(unix.PR_SCHED_CORE, unix.PR_SCHED_CORE_CREATE, 0, unix.PR_SCHED_CORE_SCOPE_THREAD_GROUP, 0); err != nil {
		fmt.Fprintf(os.Stderr, "worker: %v: core scheduling unavailable (%v), keeping CPU weights alone\n", ref, err)
	}
}

// setOOMScore gives this process and what it starts their place when memory
// runs out. With 0 they keep the worker's, unless that is below 0: a login over
// ssh can have -1000, which the kernel never takes. A tree of such processes at
// its own memory limit has nobody to give, and the kernel tries without end.
func setOOMScore(score int) error {
	const file = "/proc/self/oom_score_adj"
	if score == 0 {
		data, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		if now, err := strconv.Atoi(strings.TrimSpace(string(data))); err != nil || now >= 0 {
			return err
		}
	}
	return os.WriteFile(file, []byte(strconv.Itoa(score)), 0)
}

// systemRoots is what sandboxed work reads and executes besides its grants.
func systemRoots(network bool) []string {
	roots := []string{"/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/etc", "/opt", "/sys"}
	if network {
		roots = append(roots, "/run/systemd/resolve")
	}
	return roots
}

func buildSystemRoots() []string {
	return []string{"/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64",
		"/etc/ssl", "/etc/ca-certificates", "/etc/pki", "/etc/alternatives",
		"/opt/intel/oneapi", "/opt/rocm",
		"/etc/ld.so.cache", "/etc/localtime", "/etc/passwd", "/etc/group",
		"/etc/hosts", "/etc/nsswitch.conf", "/etc/resolv.conf", "/etc/protocols", "/etc/services"}
}

func confineArgv(p *plan, launcher []string) ([]string, error) {
	pol := p.Policy
	switch pol.Enforcer {
	case "landlock":
		return append([]string{p.Exe, childArg, "confine", planPath(p.Dirs.Root)}, launcher...), nil
	case "bwrap":
	default:
		return nil, fmt.Errorf("runtime: no confiner %q on Linux", pol.Enforcer)
	}
	// Parent death stops a whole PID namespace. In the host namespace
	// it can kill just the launcher, stranding its payload. Let the
	// launcher drain its own groups on control-pipe EOF there, and on
	// cooperative devices where termination must allow a save.
	base := []string{pol.Tool, "--unshare-user"}
	if pol.Sandbox && !p.hasDevice("xpu") {
		base = append(base, "--die-with-parent")
	}
	a := slices.Clone(base)
	bound := []string{"/"}
	if pol.Sandbox {
		a = append(a, "--unshare-pid", "--unshare-ipc", "--unshare-uts", "--cap-drop", "ALL")
		if p.RAMProbe {
			a = append(a, "--unshare-cgroup")
		} else {
			a = append(a, "--unshare-cgroup-try")
		}
		if !pol.Network {
			a = append(a, "--unshare-net")
		}
		a = append(a, "--dev", "/dev", "--proc", "/proc")
		for _, r := range pol.Read {
			a = append(a, "--ro-bind-try", r, r)
		}
		for _, w := range pol.Write {
			a = append(a, "--bind", w, w)
		}
		for _, n := range pol.Nodes {
			a = append(a, "--dev-bind-try", n, n)
		}
		bound = append(append([]string{}, pol.Read...), pol.Write...)
		a = append(a, rootLinks("/", bound)...)
		if pol.IsolatedBuild {
			// On fuse2fs uv publishes a new Git lock by hard link. The
			// original fd and a second open can then both hold LOCK_EX.
			// Give only the pinned uv's lock directory a private tmpfs.
			// Repository data stays on the reserved build volume.
			locks := filepath.Join(p.Dirs.Work, "downloads", "uv", "git-v0", "locks")
			a = append(a, "--size", "1048576", "--tmpfs", locks)

			// systemd-resolved commonly puts the resolver file behind a
			// symlink in /etc. Only bind its canonical, read-only target.
			if target := canonical("/etc/resolv.conf"); target != "/etc/resolv.conf" && slices.Contains(pol.Read, target) {
				a = append(a, "--symlink", target, "/etc/resolv.conf")
			}
		}
		for _, view := range p.overlays() {
			a = append(a, "--bind", view.Image, view.Image)
		}
	} else {
		a = append(a, "--dev-bind", "/", "/")
		a = append(a, pol.Shm...)
		if p.RAMProbe {
			// The payload gets its own subtree. Its parent enforces the cap.
			leaf, err := ownCgroup()
			if err != nil || filepath.Base(leaf) != limitLeaf || filepath.Base(filepath.Dir(leaf)) != attemptCgroup(p.Ref) {
				return nil, errors.New("runtime: the trial payload cgroup is unavailable")
			}
			a = append(a, "--unshare-cgroup", "--bind", leaf, cgroupRoot)
		}
		for _, root := range pol.ReadOnly {
			a = append(a, "--ro-bind", root, root)
		}
	}
	if pol.Sandbox {
		for _, view := range p.VolatileOverlays {
			if view.MemoryUpper {
				a = append(a, "--bind", view.Image, view.Image)
			}
		}
	}
	for _, h := range pol.Hide {
		info, err := os.Stat(h)
		if err != nil || !containedIn(bound, h) {
			continue
		}
		if info.IsDir() {
			a = append(a, "--tmpfs", h)
		} else {
			a = append(a, "--ro-bind", "/dev/null", h)
		}
	}
	var copyBinds []string
	for _, dir := range pol.ImageCopies {
		copyBinds = append(copyBinds, "--bind", dir, dir)
	}
	if p.Overlay == nil && pol.PrivateWheelCache != "" {
		a = append(a, "--tmpfs", pol.PrivateWheelCache)
	}
	if !p.PreparedOverlays && len(p.launchOverlays()) > 0 {
		return nil, errors.New("runtime: environment overlays require prepared attachments")
	}
	if !p.PreparedOverlays || pol.Sandbox {
		a = append(a, copyBinds...)
	}
	if p.PreparedOverlays {
		if pol.Sandbox {
			// Mount before the PID sandbox enters its descendant user
			// namespace. Its regular launcher then binds the merged view.
			launcher = append(append(a, "--"), launcher...)
			a = append(base, "--dev-bind", "/", "/")
		}
		if pol.PrivateWheelCache != "" {
			a = append(a, "--tmpfs", pol.PrivateWheelCache)
		}
		a = append(a, copyBinds...)
		overlay := []string{p.Exe, childArg, "overlay-attach"}
		for _, view := range p.overlays() {
			a = append(a, "--ro-bind", view.Image, view.Image)
			overlay = append(overlay, view.Image)
		}
		if len(p.VolatileOverlays) > 0 {
			// The underlying job directories must stay writable on fallback.
			overlay = append(overlay, "--temporary")
			for _, view := range p.VolatileOverlays {
				if view.MemoryUpper {
					// The inner sandbox binds this path as is, including
					// when optional attachments fail and leave this bind.
					a = append(a, "--ro-bind", view.Image, view.Image)
				}
				overlay = append(overlay, view.Image)
			}
		}
		a = appendOverlayCaps(a)
		launcher = append(append(overlay, "--"), launcher...)
	}
	return append(append(a, "--"), launcher...), nil
}

func appendOverlayCaps(argv []string) []string {
	return append(argv, "--cap-add", "CAP_SYS_ADMIN", "--cap-add", "CAP_DAC_OVERRIDE",
		"--cap-add", "CAP_FOWNER", "--cap-add", "CAP_SETPCAP")
}

// rootLinks recreates root's top-level symlinks inside the sandbox when
// their targets are bound. Policies name canonical paths, so on a merged-/usr
// host /bin and /lib64 resolve into /usr and would otherwise be missing,
// taking the program loader with them.
func rootLinks(root string, bound []string) []string {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil
	}
	var a []string
	for _, e := range entries {
		if e.Type()&os.ModeSymlink == 0 {
			continue
		}
		link := filepath.Join(root, e.Name())
		target, err := os.Readlink(link)
		if err != nil || !containedIn(bound, canonical(link)) {
			continue
		}
		a = append(a, "--symlink", target, filepath.Join("/", e.Name()))
	}
	return a
}

func containedIn(roots []string, path string) bool {
	for _, r := range roots {
		if within(r, path) {
			return true
		}
	}
	return false
}

// confine is the Landlock path: restrict this process, then exec the
// launcher, which inherits the restrictions.
func confine(path string, argv []string) error {
	p, err := readPlan(path)
	if err != nil {
		return err
	}
	if len(argv) == 0 {
		return fmt.Errorf("runtime: confine needs a command")
	}
	if err := restrictSelf(p.Policy); err != nil {
		return fmt.Errorf("runtime: landlock: %w", err)
	}
	return unix.Exec(argv[0], argv, []string{})
}
