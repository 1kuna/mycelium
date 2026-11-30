package myce

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Seatbelt restrictions survive exec/fork and apply to same-UID jobs. The
// worker retains process custody, signaling and memory probes.
// sandbox-exec is deprecated: failure to install its profile fails the attempt.
func (w Worker) isolateNativeCommand(cmd *exec.Cmd, spool, work string, env map[string]string, ports []string, network bool) error {
	canonical := func(path string) string {
		if path == "" {
			return ""
		}
		path, _ = filepath.Abs(path)
		// Missing leaf paths still need their existing symlinked ancestors
		// resolved (/var is /private/var on macOS).
		ancestor, suffix := path, ""
		for {
			if resolved, err := filepath.EvalSymlinks(ancestor); err == nil {
				return filepath.Join(resolved, suffix)
			}
			parent := filepath.Dir(ancestor)
			if parent == ancestor {
				break
			}
			suffix = filepath.Join(filepath.Base(ancestor), suffix)
			ancestor = parent
		}
		return path
	}
	work = canonical(work)
	dir := canonical(cmd.Dir)
	if rel, err := filepath.Rel(work, dir); err != nil || rel != "." && !filepath.IsLocal(rel) {
		return reject("native_workdir_containment", nil)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nativeIsolationRefusal("native_isolation_home", err)
	}
	read := []string{work, canonical(env["MYCE_CHECKPOINT_DIR"])}
	write := slices.Clone(read)
	if path := env["MYCE_USAGE_FILE"]; path != "" {
		write = append(write, canonical(path))
		read = append(read, canonical(path))
	}
	// These roots are worker configuration, never paths supplied by run.env.
	modelCache := w.CacheRoot
	if modelCache == "" {
		modelCache = filepath.Join(spool, "model-cache")
	}
	if err := w.validateNativeReadGrants([]string{modelCache, w.ModelRoot}, spool); err != nil {
		return err
	}
	declaredRead, declaredExecute, err := w.nativeDeclaredRoots(spool)
	if err != nil {
		return err
	}
	read = append(read, declaredRead...)
	executableRead := append(declaredExecute, w.nativeSharedInputs...)
	read = append(read, executableRead...)
	if err := w.validateNativeReadGrants(w.nativeSharedInputs, spool); err != nil {
		return err
	}
	readOnly := append([]string{modelCache, w.ModelRoot}, declaredRead...)
	readOnly = append(readOnly, w.nativeModelInputs...)
	if err := w.validateNativeReadGrants(w.nativeModelInputs, spool); err != nil {
		return err
	}
	for _, path := range w.nativeModelInputs {
		read = append(read, canonical(path))
	}
	if err := nativeReadOnlyOverlap(readOnly, append(slices.Clone(write), executableRead...)); err != nil {
		return err
	}
	shared := []string{filepath.Join(spool, "environment-cache"), w.EnvironmentRoot, w.ExtensionRoot}
	if !w.nativeCI {
		// A ci job reads only its own declared model snapshots, never the
		// worker's shared model library.
		shared = append(shared, modelCache, w.ModelRoot)
	}
	for _, path := range shared {
		if path != "" {
			read = append(read, canonical(path))
		}
	}
	if w.environmentCache != nil {
		read = append(read, canonical(w.environmentCache.Root))
	}
	protected := []string{spool, w.CheckpointRoot, w.JobFileRoot, w.SecretRoot,
		filepath.Join(home, ".local/share/mycelium"), filepath.Join(home, ".config"), filepath.Join(home, ".ssh"), filepath.Join(home, "Library/Keychains")}
	if w.ServiceConfig != nil {
		c := w.ServiceConfig
		for _, path := range []string{c.Config, c.Credentials} {
			if path != "" {
				protected = append(protected, filepath.Dir(path))
			}
		}
		protected = append(protected, c.EnvironmentFile, c.JoiningFile, c.State)
	}
	var profile strings.Builder
	// CoreFoundation user lookup initializes notifyd and unified logging before
	// main. Denying these bootstrap lookups can stall a CGO payload in dyld.
	// System proxy discovery also needs configd's exact bootstrap service name.
	profile.WriteString(`(version 1)
(allow default)
(deny job-creation)
(deny mach-task-name)
(deny process-info* (require-not (target self)))
(deny signal (require-not (target same-sandbox)))
(deny mach-register)
(deny mach-lookup (require-not (require-any
  (global-name "com.apple.system.notification_center")
  (global-name "com.apple.logd")
  (global-name "com.apple.MTLCompilerService")
  (global-name-prefix "com.apple.MTLCompilerService.")
  (global-name "com.apple.cvmsServ")
  (global-name "com.apple.system.opendirectoryd.libinfo")
  (global-name "com.apple.SystemConfiguration.configd")
  (global-name "com.apple.mDNSResponder"))))
(deny network-outbound (remote unix-socket))
`)
	except := func(paths []string) string {
		var b strings.Builder
		b.WriteString("(require-not (require-any")
		for _, path := range paths {
			if path != "" {
				fmt.Fprintf(&b, " (subpath %s)", strconv.Quote(path))
			}
		}
		b.WriteString("))")
		return b.String()
	}
	for _, path := range protected {
		if path == "" {
			continue
		}
		path = canonical(path)
		fmt.Fprintf(&profile, "(deny file-read-data (require-all (subpath %s) %s))\n", strconv.Quote(path), except(read))
		fmt.Fprintf(&profile, "(deny file-write* (require-all (subpath %s) %s))\n", strconv.Quote(path), except(write))
	}
	if w.nativeCI {
		// Seatbelt's base profile is targeted, leaving the worker user's home,
		// other volumes and network shares readable. Hide them, keeping only
		// this attempt's grants (#1298). Metadata stays visible, as for the spool.
		hidden := []string{home, "/Users", "/Volumes", modelCache, w.ModelRoot}
		if w.ServiceConfig != nil {
			hidden = append(hidden, w.ServiceConfig.NAS)
		}
		mounts, err := nativeNonLocalMounts()
		if err != nil {
			return nativeIsolationRefusal("native_isolation_mount_table", err)
		}
		hidden = append(hidden, mounts...)
		for _, path := range hidden {
			if path == "" {
				continue
			}
			path = canonical(path)
			fmt.Fprintf(&profile, "(deny file-read-data (require-all (subpath %s) %s))\n", strconv.Quote(path), except(read))
			fmt.Fprintf(&profile, "(deny file-write* (require-all (subpath %s) %s))\n", strconv.Quote(path), except(write))
		}
	}
	// Prevent poisoning the worker's executables, startup files and shared tools.
	for _, path := range append([]string{home, "/System", "/usr", "/bin", "/sbin", "/Library", "/opt", "/Applications"}, read...) {
		if path != "" {
			fmt.Fprintf(&profile, "(deny file-write* (require-all (subpath %s) %s))\n", strconv.Quote(canonical(path)), except(write))
		}
	}
	// Model data remains readable by interpreters/loaders, but cannot become
	// a directly executed program through an overlapping default allow rule.
	for _, path := range readOnly {
		if path != "" {
			fmt.Fprintf(&profile, "(deny process-exec (subpath %s))\n", strconv.Quote(canonical(path)))
		}
	}
	// Protect an executable in a nonstandard installation outside the home too.
	if path, err := os.Executable(); err == nil {
		fmt.Fprintf(&profile, "(deny file-write* (literal %s))\n", strconv.Quote(canonical(path)))
	}
	// Offline jobs must not expose an inbound channel either. General egress
	// does not authorize a server; only reserved sidecar loopback may listen.
	if len(ports) == 0 {
		profile.WriteString("(deny network-inbound)\n")
	} else {
		for _, operation := range []string{"network-inbound"} {
			fmt.Fprintf(&profile, "(deny %s (require-not (require-any", operation)
			for _, port := range ports {
				fmt.Fprintf(&profile, " (local tcp %s)", strconv.Quote("localhost:"+port))
			}
			profile.WriteString(")))\n")
		}
	}
	// Seatbelt's public address filter accepts only * or localhost. Withhold
	// outbound access except this attempt's sidecars rather than leaving a
	// non-loopback alias of a local control listener reachable.
	if network {
		profile.WriteString("(deny network-outbound (require-all (remote ip \"localhost:*\")")
		if len(ports) > 0 {
			profile.WriteString(" (require-not (require-any")
			for _, port := range ports {
				fmt.Fprintf(&profile, " (remote tcp %s)", strconv.Quote("localhost:"+port))
			}
			profile.WriteString("))")
		}
		profile.WriteString("))\n")
	} else if len(ports) == 0 {
		profile.WriteString("(deny network-outbound)\n")
	} else {
		profile.WriteString("(deny network-outbound (require-not (require-any")
		// Only the worker's reserved sidecar ports are exceptions. Authored env
		// cannot add a port, and Unix sockets have no exception.
		for _, port := range ports {
			fmt.Fprintf(&profile, " (remote tcp %s)", strconv.Quote("localhost:"+port))
		}
		profile.WriteString(")))\n")
	}
	for _, port := range w.nativeControlPorts() {
		if slices.Contains(ports, port) {
			return nativeIsolationRefusal("native_isolation_control_port_conflict", nil)
		}
		// A port-wide deny also covers DNS changes and alternative queue IPs.
		// This intentionally withholds unrelated services on the same port.
		fmt.Fprintf(&profile, "(deny network-outbound (remote tcp %s))\n", strconv.Quote("*:"+port))
	}
	// Apply authored loader/shell variables only after Seatbelt is active.
	profilePath, _, err := writeNativeLaunchFile(work, []byte(profile.String()))
	if err != nil {
		return err
	}
	args := append([]string{"/usr/bin/sandbox-exec", "-f", profilePath, "/usr/bin/env", "-i"}, environmentList(env)...)
	cmd.Args = append(args, cmd.Args...)
	cmd.Path = "/usr/bin/sandbox-exec"
	cmd.Env = environmentList(jobBaseEnvironment())
	return nil
}

// Network shares and other non-local filesystems, wherever they are mounted.
// An unknown mount table fails the launch rather than hiding nothing.
func nativeNonLocalMounts() ([]string, error) {
	n, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil {
		return nil, err
	}
	stats := make([]unix.Statfs_t, n+8) // Room for a mount added in between.
	if n, err = unix.Getfsstat(stats, unix.MNT_NOWAIT); err != nil {
		return nil, err
	}
	var mounts []string
	for _, s := range stats[:n] {
		if s.Flags&unix.MNT_LOCAL == 0 {
			mounts = append(mounts, unix.ByteSliceToString(s.Mntonname[:]))
		}
	}
	return mounts, nil
}

func (w Worker) nativeIsolationCapabilities() []string {
	if info, err := os.Stat("/usr/bin/sandbox-exec"); err == nil && info.Mode()&0111 != 0 {
		return []string{"native_isolation_seatbelt", nativeCICapability, "native_network", "native_sidecars"}
	}
	return []string{"native_isolation_unavailable"}
}
