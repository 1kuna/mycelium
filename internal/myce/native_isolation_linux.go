package myce

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

type nativeLinuxPolicy struct {
	Ephemeral                      bool
	MetricCgroups                  []string // Trusted attempt member leaves, never payload env.
	Read, ReadOnly, Write, Devices []string
	Env                            []string
	Ports                          []uint16
	Namespace                      bool
	WarmPieceFD                    bool // Trusted allowlist entry for the main member.
	// Mount visibility only. Landlock still grants exact acquired paths above.
	InputMountRoots []string
	// Plain withholds only Deny from an unsandboxed job; Read lists the
	// allowed paths inside it (#1309).
	Plain bool
	Deny  []string
}

type nativeLinuxSupport struct{ mode, reason, bwrap, nsenter string }

var nativeLinuxDetection = sync.OnceValue(detectNativeLinuxSupport)

// Capability evidence belongs to this service process: a login shell can have
// different AppArmor/seccomp policy. Neither supported mode currently provides
// a qualified outbound transport, so neither advertises native_network.
func (w Worker) nativeIsolationCapabilities() []string {
	s := nativeLinuxDetection()
	caps := []string{"native_isolation_" + s.mode}
	if s.mode != "unavailable" {
		// Landlock already limits content reads to explicit grants; ci adds
		// the private HOME and withholds shared data roots.
		caps = append(caps, "native_sidecars", nativeCICapability)
	}
	if s.mode == "landlock" {
		caps = append(caps, "native_network_partial")
	}
	return caps
}

func detectNativeLinuxSupport() nativeLinuxSupport {
	s := nativeLinuxSupport{mode: "unavailable"}
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 || abi < 6 {
		s.reason = "landlock_abi6_required"
		return s
	}
	// ABI availability alone is not proof that this service can install the
	// complete confinement stack. Exercise Landlock + seccomp + exec together.
	probePolicy := nativeLinuxPolicy{Read: []string{"/usr", "/bin", "/lib", "/lib64"}}
	args, err := nativePolicyArgs(probePolicy, []string{"/bin/true"})
	if err != nil {
		s.reason = "confinement_probe_failed"
		return s
	}
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer probeCancel()
	probe := exec.CommandContext(probeCtx, args[0], args[1:]...)
	probe.Env = environmentList(jobBaseEnvironment())
	if _, err := probe.CombinedOutput(); err != nil {
		s.reason = "confinement_probe_failed"
		return s
	}
	s.bwrap, _ = exec.LookPath("bwrap")
	s.nsenter, _ = exec.LookPath("nsenter")
	if s.bwrap == "" || s.nsenter == "" {
		s.reason = "namespace_tools_missing"
		return s
	}
	// A hung utility must not stall admission. This tiny /bin/true probe gets
	// two seconds; it does no workload computation or network access.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, s.bwrap, append(nativeBwrapBase(), "--", "/bin/true")...)
	cmd.Env = environmentList(jobBaseEnvironment())
	out, err := cmd.CombinedOutput()
	if err == nil {
		s.mode = "namespace"
		return s
	}
	if ctx.Err() != nil {
		s.reason = "namespace_probe_timeout"
		return s
	}
	// Only a policy refusal authorizes the weaker fallback. Missing tools,
	// broken mounts and other packaging failures must not downgrade silently.
	message := strings.ToLower(string(out))
	if strings.Contains(message, "operation not permitted") || strings.Contains(message, "permission denied") || strings.Contains(message, "no permissions to create") {
		s.mode, s.reason = "landlock", "namespace_policy_denied"
		return s
	}
	s.reason = "namespace_probe_failed"
	return s
}

func nativeBwrapBase() []string {
	return []string{"--unshare-user", "--unshare-pid", "--unshare-ipc", "--unshare-net", "--die-with-parent", "--cap-drop", "ALL", "--ro-bind", "/", "/", "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"}
}

func nativeIsolationSupport(network bool) (nativeLinuxSupport, error) {
	s := nativeLinuxDetection()
	log.Printf("native isolation: mode=%s reason=%s network=%t", s.mode, s.reason, network)
	if network {
		return s, nativeIsolationRefusal("native_network_unavailable", nil)
	}
	if s.mode == "unavailable" {
		return s, nativeIsolationRefusal("native_isolation_"+s.reason, nil)
	}
	return s, nil
}

func nativeCanonical(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(path)
}

func nativeMainHasWarmFD(cmd *exec.Cmd) bool {
	index := warmBootstrapFD - 3
	return len(cmd.Args) > 3 && cmd.Args[3] == "myce-member-main" &&
		len(cmd.ExtraFiles) > index && cmd.ExtraFiles[index] != nil
}

func (w Worker) nativeLinuxPolicy(cmd *exec.Cmd, spool, work string, env map[string]string, ports []string) (nativeLinuxPolicy, error) {
	p := nativeLinuxPolicy{Ephemeral: w.nativeEphemeral, Env: environmentList(env), MetricCgroups: slices.Clone(w.nativeMetricCgroups), WarmPieceFD: nativeMainHasWarmFD(cmd)}
	work, err := nativeCanonical(work)
	if err != nil {
		return p, nativeIsolationRefusal("native_isolation_work_root", err)
	}
	dir, err := nativeCanonical(cmd.Dir)
	if err != nil {
		return p, nativeIsolationRefusal("native_isolation_workdir", err)
	}
	if rel, err := filepath.Rel(work, dir); err != nil || rel != "." && !filepath.IsLocal(rel) {
		return p, reject("native_workdir_containment", nil)
	}
	p.Write = []string{work}
	if path := env["MYCE_CHECKPOINT_DIR"]; path != "" {
		canonical, err := nativeCanonical(path)
		if err != nil {
			return p, nativeIsolationRefusal("native_isolation_checkpoint_path", err)
		}
		p.Write = append(p.Write, canonical)
	}
	if path := env["MYCE_USAGE_FILE"]; path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
		if err != nil {
			return p, nativeIsolationRefusal("native_isolation_usage_file", err)
		}
		f.Close()
		canonical, err := nativeCanonical(path)
		if err != nil {
			return p, nativeIsolationRefusal("native_isolation_usage_file", err)
		}
		p.Write = append(p.Write, canonical)
	}
	// Do not grant /etc, /run, /proc, home or the worker spool recursively.
	// Landlock does not mediate stat/chmod and similar metadata operations;
	// fallback contents/socket protection is not a metadata-isolation claim.
	// CUDA/Level Zero discover PCI/DRM devices and CPU/NUMA topology here.
	// None of these sysfs trees includes /sys/fs/cgroup; grant metrics below
	// that mount only as exact files resolved by the attached exec helper.
	p.Read = []string{"/usr", "/bin", "/sbin", "/lib", "/lib64", "/opt/intel/oneapi", "/sys/bus/pci", "/sys/class/drm", "/sys/devices", "/sys/module/nvidia", "/sys/module/nvidia_uvm", "/sys/module/xe", "/sys/module/i915", "/etc/ld.so.cache", "/etc/ld.so.conf", "/etc/ld.so.conf.d", "/etc/ssl/certs", "/etc/ca-certificates", "/etc/hosts", "/etc/resolv.conf", "/etc/nsswitch.conf", "/etc/passwd", "/etc/group", "/etc/localtime", "/proc/cpuinfo", "/proc/meminfo", "/proc/stat", "/proc/loadavg", "/proc/uptime", "/proc/version", "/proc/sys/kernel/osrelease", "/proc/sys/kernel/ostype", "/proc/sys/vm/overcommit_memory", "/proc/driver/nvidia/version"}
	modelCache := w.CacheRoot
	if modelCache == "" {
		modelCache = filepath.Join(spool, "model-cache")
	}
	for _, path := range []string{filepath.Join(spool, "environment-cache"), w.EnvironmentRoot, w.ExtensionRoot} {
		if path != "" {
			p.Read = append(p.Read, path)
		}
	}
	for _, path := range []string{modelCache, w.ModelRoot} {
		// A ci job reads only its own declared model snapshots (#1298).
		if path != "" && !w.nativeCI {
			p.ReadOnly = append(p.ReadOnly, path)
		}
	}
	declaredRead, declaredExecute, err := w.nativeDeclaredRoots(spool)
	if err != nil {
		return p, err
	}
	if w.nativeCI {
		declaredRead, declaredExecute = w.nativeLocalRoots(declaredRead), w.nativeLocalRoots(declaredExecute)
	}
	p.ReadOnly = append(p.ReadOnly, declaredRead...)
	p.ReadOnly = append(p.ReadOnly, w.nativeModelInputs...)
	p.Read = append(p.Read, declaredExecute...)
	// Acquired archive members may execute, but receive no content-write grant.
	p.Read = append(p.Read, w.nativeSharedInputs...)
	for _, cache := range []*SharedInputCache{w.sharedInputs, w.modelSnapshots} {
		if cache != nil && cache.cache.Root != "" {
			if root, err := nativeCanonical(cache.cache.Root); err == nil {
				p.InputMountRoots = append(p.InputMountRoots, root)
			}
		}
	}
	if w.environmentCache != nil {
		p.Read = append(p.Read, w.environmentCache.Root)
	}
	// Only operator runtime roots, never authored run.env library/PATH values.
	for _, key := range []string{"LD_LIBRARY_PATH", "LIBRARY_PATH"} {
		for _, path := range filepath.SplitList(os.Getenv(key)) {
			if filepath.IsAbs(path) && (!w.nativeCI || len(w.nativeLocalRoots([]string{path})) == 1) {
				p.Read = append(p.Read, path)
			}
		}
	}
	// Prepared Python environments can symlink their interpreter into uv's
	// managed installation. Grant that exact installation (stdlib included),
	// never the operator's entire uv cache or home directory.
	prepared := []string{filepath.Join(spool, "environment-cache"), w.EnvironmentRoot}
	if w.environmentCache != nil {
		prepared = append(prepared, w.environmentCache.Root)
	}
	for _, root := range prepared {
		if root == "" {
			continue
		}
		for _, pattern := range []string{filepath.Join(root, "*", "venv", "bin", "python*"), filepath.Join(root, "*", "bin", "python*"), filepath.Join(root, "venv", "bin", "python*")} {
			paths, _ := filepath.Glob(pattern)
			for _, path := range paths {
				if resolved, err := filepath.EvalSymlinks(path); err == nil && filepath.Base(filepath.Dir(resolved)) == "bin" {
					p.Read = append(p.Read, filepath.Dir(filepath.Dir(resolved)))
				}
			}
		}
	}
	executable, err := os.Executable()
	if err != nil {
		return p, nativeIsolationRefusal("native_isolation_launcher", err)
	}
	p.Read = append(p.Read, executable)
	for _, port := range ports {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return p, nativeIsolationRefusal("native_isolation_port_invalid", err)
		}
		p.Ports = append(p.Ports, uint16(n))
	}
	for _, port := range w.nativeControlPorts() {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return p, nativeIsolationRefusal("native_isolation_control_port_invalid", err)
		}
		if slices.Contains(p.Ports, uint16(n)) {
			return p, nativeIsolationRefusal("native_isolation_control_port_conflict", nil)
		}
	}
	if err := w.validateNativeReadGrants(p.Read, spool); err != nil {
		return p, err
	}
	if err := w.validateNativeReadGrants(p.ReadOnly, spool); err != nil {
		return p, err
	}
	if err := nativeReadOnlyOverlap(p.ReadOnly, append(slices.Clone(p.Read), p.Write...)); err != nil {
		return p, err
	}
	p.Devices, err = w.nativeGPUDevices(env)
	cards := w.selectedDevices
	if len(cards) == 0 && w.selectedDevice != nil {
		cards = []MachineDevice{*w.selectedDevice}
	}
	for _, d := range cards {
		root := backendFor(d.Platform).nativeReadRoot
		if root == "" {
			continue
		}
		pci := d.pciAddress
		if d.pciFact != nil {
			pci = d.pciFact.address
		}
		if pci != "" {
			p.Read = append(p.Read, filepath.Join(root, normalizePCIAddress(pci)))
		}
	}
	return p, err
}

// Resolve exact nodes using the already selected physical device. An ordinal
// must never be guessed to be a DRM minor or NVIDIA kernel minor.
func (w Worker) nativeGPUDevices(env map[string]string) ([]string, error) {
	if w.nativeGPUDeviceProbe != nil {
		return w.nativeGPUDeviceProbe(w, env)
	}
	if len(w.selectedDevices) > 1 {
		// Grant exactly the nodes of every assigned card, resolved one by one.
		nodes := []string{}
		for _, d := range w.selectedDevices {
			card := w
			card.selectedDevices, card.selectedDevice, card.DeviceBinding, card.Machine.Device = nil, &d, d.Selector, d.ID
			found, err := card.nativeGPUDevices(env)
			if err != nil {
				return nil, err
			}
			for _, node := range found {
				if !slices.Contains(nodes, node) {
					nodes = append(nodes, node)
				}
			}
		}
		return nodes, nil
	}
	if env["CUDA_VISIBLE_DEVICES"] == "" && env["ONEAPI_DEVICE_SELECTOR"] == "!*:*" || w.Machine.GPU == "cpu" || w.Machine.GPU == "fake" || w.Machine.GPU == "" {
		return nil, nil
	}
	selector := w.DeviceBinding
	if selector == "" {
		selector = w.Machine.Device
	}
	var pci string
	if w.selectedDevice != nil {
		pci = w.selectedDevice.pciAddress
		if w.selectedDevice.pciFact != nil {
			pci = w.selectedDevice.pciFact.address
		}
	}
	for _, d := range w.Machine.Devices {
		if d.Platform == w.Machine.GPU && (d.Selector == selector || d.ID == w.Machine.Device) {
			pci = d.pciAddress
			if d.pciFact != nil {
				pci = d.pciFact.address
			}
			break
		}
	}
	if pci == "" {
		return nil, nativeIsolationRefusal("native_isolation_gpu_pci_mapping", nil)
	}
	pci = normalizePCIAddress(pci)
	if nodes := backendFor(w.Machine.GPU).nativeNodes; nodes != nil {
		return nodes(pci, acceleratorNodeProbe{readFile: os.ReadFile, glob: filepath.Glob, evalSymlinks: filepath.EvalSymlinks})
	}
	return nil, nativeIsolationRefusal("native_isolation_gpu_node_missing", nil)
}

func nativePolicyArgs(p nativeLinuxPolicy, payload []string) ([]string, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	return append([]string{executable, "_native-exec", "run", base64.RawStdEncoding.EncodeToString(data)}, payload...), nil
}

// The environment and exact read grants grow with managed inputs. A single
// base64 argv string hits Linux MAX_ARG_STRLEN well before aggregate ARG_MAX.
func nativePolicyFileArgs(p nativeLinuxPolicy, payload []string, work string) ([]string, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, nativeIsolationRefusal("native_isolation_launcher", err)
	}
	data, err := json.Marshal(p)
	if err != nil {
		return nil, nativeIsolationRefusal("native_isolation_policy", err)
	}
	path, digest, err := writeNativeLaunchFile(work, data)
	if err != nil {
		return nil, err
	}
	return append([]string{executable, "_native-exec", "run-file", path, digest}, payload...), nil
}

func nativeWrapPayload(cmd *exec.Cmd, wrapper []string) error {
	if err := nativeWrapPayloadCheck(cmd); err != nil {
		return err
	}
	cmd.Args = append(slices.Clone(cmd.Args[:4]), wrapper...)
	return nil
}

func nativeWrapPayloadCheck(cmd *exec.Cmd) error {
	if len(cmd.Args) < 5 || cmd.Args[1] != "-c" || !(strings.HasPrefix(cmd.Args[3], "myce-member-") || strings.HasPrefix(cmd.Args[3], "myce-supervisor-")) {
		return nativeIsolationRefusal("native_isolation_exec_gate", nil)
	}
	return nil
}

func nativeBwrapPolicyArgs(p nativeLinuxPolicy) []string {
	args := nativeBwrapBase()
	// Restoring cache roots once bounds mount options independently of binding
	// count (bubblewrap also caps --args expansion at 9000 arguments). These
	// read-only mounts supply visibility, never Landlock authority: sibling data
	// and cache bookkeeping remain outside the exact Read/ReadOnly grants.
	for _, root := range p.InputMountRoots {
		if strings.HasPrefix(root, "/tmp/") {
			args = append(args, "--ro-bind", root, root)
		}
	}
	// The private /tmp must not hide an exact helper binary or a configured
	// prepared environment beneath /tmp (including go test's build directory).
	// Restore only trusted read grants, then put private write overlays on top.
	for _, path := range append(slices.Clone(p.Read), p.ReadOnly...) {
		if slices.ContainsFunc(append(slices.Clone(p.InputMountRoots), p.Write...), func(root string) bool {
			return nativePathContains(root, path)
		}) {
			continue
		}
		canonical, err := nativeCanonical(path)
		if err == nil && strings.HasPrefix(canonical, "/tmp/") {
			args = append(args, "--ro-bind", canonical, canonical)
		}
	}
	for _, path := range p.Write {
		args = append(args, "--bind", path, path)
		// /tmp is private in the namespace; expose only this attempt's trusted
		// launch metadata beside its workdir, including later sidecar policies.
		root := nativeLaunchRoot(path)
		if info, err := os.Stat(root); err == nil && info.IsDir() {
			args = append(args, "--ro-bind", root, root)
		}
	}
	args = append(args, "--dir", "/dev/dri", "--tmpfs", "/dev/shm")
	for _, path := range p.Devices {
		if _, err := os.Stat(path); err == nil {
			args = append(args, "--dev-bind", path, path)
		}
	}
	return args
}

func (w Worker) isolateNativeCommand(cmd *exec.Cmd, spool, work string, env map[string]string, ports []string, network bool) error {
	if err := nativeWrapPayloadCheck(cmd); err != nil {
		return err
	}
	s, err := nativeIsolationSupport(network)
	if err != nil {
		return err
	}
	p, err := w.nativeLinuxPolicy(cmd, spool, work, env, ports)
	if err != nil {
		return err
	}
	p.Namespace = s.mode == "namespace"
	if p.Ephemeral && !p.Namespace {
		return nativeIsolationRefusal("native_isolation_ephemeral_namespace", nil)
	}
	if !p.Namespace && len(p.Ports) > 0 {
		log.Printf("native isolation: mode=landlock network=partial reserved_tcp_ports=%d", len(p.Ports))
	}
	args, err := nativePolicyFileArgs(p, cmd.Args[4:], work)
	if err != nil {
		return err
	}
	if p.Namespace {
		bwrap := nativeBwrapPolicyArgs(p)
		// bwrap 0.9 passes inherited descriptors to its executable by default;
		// --preserve-fds belongs to other launchers and is not a bwrap option.
		args, err = nativeNamespaceMonitorFileArgs(s.bwrap, bwrap, args, work)
		if err != nil {
			return err
		}
	}
	if err := nativeWrapPayload(cmd, args); err != nil {
		return err
	}
	// Dynamic loader and shell startup variables are payload authority. They
	// must not execute code in the gate, bwrap, nsenter or helper before entry.
	cmd.Env = environmentList(jobBaseEnvironment())
	return nil
}

// Network filesystem types (statfs(2)); sshfs and other FUSE shares are
// indistinguishable from local FUSE and rely on the NAS root and Landlock grants.
var nativeNetworkFilesystems = []uint32{unix.NFS_SUPER_MAGIC, unix.SMB_SUPER_MAGIC, unix.SMB2_SUPER_MAGIC, unix.CIFS_SUPER_MAGIC, unix.NCP_SUPER_MAGIC, unix.CEPH_SUPER_MAGIC, unix.AFS_SUPER_MAGIC, unix.CODA_SUPER_MAGIC}

// Operator roots on a network share or below the configured NAS root are
// withheld from ci jobs; their own inputs and checkpoint keep exact grants.
// An unreadable root is withheld rather than guessed local.
func (w Worker) nativeLocalRoots(paths []string) []string {
	var local []string
	for _, path := range paths {
		if w.ServiceConfig != nil && w.ServiceConfig.NAS != "" {
			if nas, err := nativeResolvedPath(w.ServiceConfig.NAS); err == nil {
				if resolved, err := nativeResolvedPath(path); err != nil || nativePathContains(nas, resolved) {
					continue
				}
			}
		}
		var st unix.Statfs_t
		if unix.Statfs(path, &st) != nil || slices.Contains(nativeNetworkFilesystems, uint32(st.Type)) {
			continue
		}
		local = append(local, path)
	}
	return local
}
