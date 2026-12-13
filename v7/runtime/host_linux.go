package runtime

import (
	"context"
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
	setupIO    []string
	budget     []byte
	roots      map[string]os.FileInfo
	slice      string // "" = no containment
	enforcer   string // bwrap | landlock | ""
	tool       string
}

func grantLaunchPlan(*plan) error { return nil }

func checkDarwinJobIdentity(*plan) error { return fmt.Errorf("Darwin job identities require macOS") }

func armDarwinJobLease(*plan) error { return fmt.Errorf("Darwin job accounts require macOS") }

func darwinJobProcesses(string, string) error {
	return fmt.Errorf("Darwin job identities require macOS")
}

func darwinRemoveAttempt(string) error {
	return fmt.Errorf("Darwin attempt removal requires macOS")
}

func newHost(cfg Config) (host, error) {
	// A same-user job must not read the token from this process's memory
	// or environment through /proc (MY-23). Exec makes children dumpable again.
	if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
		return nil, err
	}
	m := sandboxMode()
	h := linuxHost{enforcer: m.enforcer, tool: m.tool, probePidfd: checkPidfd}
	if cfg.Slice != "" {
		slice, err := setupSlice(cfg.Slice)
		if err != nil {
			return nil, err
		}
		h.slice = slice
		h.budget, err = bandwidth(slice)
		if err != nil {
			return nil, err
		}
		h.setupIO, err = setupBandwidth(slice, h.budget, cfg.SetupPermits)
		if err != nil {
			return nil, fmt.Errorf("runtime: setup bandwidth: %w", err)
		}
		if len(h.setupIO) > 0 {
			h.roots = map[string]os.FileInfo{}
			for _, path := range []string{cfg.StateRoot, cfg.BuildDataRoot, cfg.EnvironmentCache} {
				if path == "" {
					continue
				}
				h.roots[path], err = os.Stat(path)
				if err != nil {
					return nil, err
				}
			}
		}
	}
	return h, nil
}

// WorkerSlice resolves the configured slice once, so the runner and the
// probe see the same cgroup: the installed unit's name becomes the cgroup
// systemd delegated to it, and a path systemd prints becomes one under
// /sys/fs/cgroup. Left unresolved, the probe read the unit name as a path
// and reported the worker's memory as uncontained.
func WorkerSlice(configured string) string {
	if strings.HasSuffix(configured, ".service") && !strings.Contains(configured, "/") {
		out, err := exec.Command("systemctl", "--user", "show", "--property=ControlGroup", "--value", configured).Output()
		group := strings.TrimSpace(string(out))
		if err != nil || group == "" {
			return configured // the runner reports why it can't use it
		}
		configured = group
	}
	if configured != "" && !strings.HasPrefix(configured, cgroupRoot+"/") {
		configured = filepath.Join(cgroupRoot, configured)
	}
	return configured
}

type mode struct{ enforcer, tool string }

// sandboxMode is decided once per worker process: bubblewrap when it can
// create namespaces here, else Landlock when the kernel has it, else none.
var sandboxMode = sync.OnceValue(func() mode {
	if bwrap, err := exec.LookPath("bwrap"); err == nil {
		// A hung tool must not stall the worker; /bin/true needs milliseconds.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bwrap, "--unshare-user", "--unshare-pid", "--unshare-net", "--die-with-parent", "--ro-bind", "/", "/", "--dev", "/dev", "--proc", "/proc", "--", "/bin/true")
		cmd.Env = []string{}
		if cmd.Run() == nil {
			return mode{"bwrap", bwrap}
		}
	}
	if landlockABI() >= 1 {
		if _, err := unix.PrctlRetInt(unix.PR_GET_SECCOMP, 0, 0, 0, 0); err == nil {
			return mode{enforcer: "landlock"}
		}
	}
	return mode{}
})

func detectSandboxes() []string {
	if m := sandboxMode(); m.enforcer != "" {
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
	if h.setupBlocked() {
		return &contract.CauseError{Cause: contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseSetupBusy}, Err: fmt.Errorf("runtime: worker I/O controls unavailable")}
	}
	if err := h.checkControl(); err != nil {
		return fmt.Errorf("runtime: pidfd process control: %w", err)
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
	}
	return nil
}

func (h linuxHost) renumbers(sandbox bool) bool { return sandbox && h.enforcer == "bwrap" }

func (h linuxHost) protectsPublicImages() bool { return h.enforcer == "bwrap" }

func (h linuxHost) newGroup(p *plan) (group, *syscall.SysProcAttr, error) {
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
		if h.slice == "" || !within(h.slice, path) || path == h.slice {
			return nil, fmt.Errorf("runtime: custody cgroup %q is outside the worker slice", path)
		}
		return &cgroupGroup{path: path, weight: cpuWeight(p.Cores)}, nil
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

func (linuxHost) devices(p *plan, pids []int, cuda computeMemory) (map[string]uint64, error) {
	return deviceMemory(p.Devices, pids, cuda)
}

func setOOMScore(score int) error {
	if score == 0 {
		return nil
	}
	return os.WriteFile("/proc/self/oom_score_adj", []byte(strconv.Itoa(score)), 0)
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
		a = append(a, "--unshare-pid", "--unshare-ipc", "--unshare-uts", "--unshare-cgroup-try", "--cap-drop", "ALL")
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
		for _, root := range pol.ReadOnly {
			a = append(a, "--ro-bind", root, root)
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
	if p.Overlay == nil || pol.Sandbox {
		a = append(a, copyBinds...)
	}
	if p.Overlay != nil {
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
		entry := "overlay-set"
		if p.PreparedOverlays {
			entry = "overlay-attach"
		}
		overlay := []string{p.Exe, childArg, entry}
		for _, view := range p.overlays() {
			a = append(a, "--ro-bind", view.Image, view.Image)
			overlay = append(overlay, view.Image)
			if !p.PreparedOverlays {
				overlay = append(overlay, view.Root)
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
