package runtime

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// PrepareOverlay probes the actual lower and upper filesystems. User
// namespaces alone do not imply that either supports an unprivileged overlay.
func (r *Runner) PrepareOverlay(ctx context.Context, view contract.EnvironmentOverlay, isolation string) (ok bool) {
	if err := r.init(); err != nil {
		return false
	}
	view.Image, view.Root = canonical(view.Image), canonical(view.Root)
	h := r.host.(linuxHost)
	if h.enforcer != "bwrap" || strings.ContainsAny(view.Image+view.Root, `\,:`) {
		return false
	}
	for _, dir := range []string{"upper", "work"} {
		if err := os.MkdirAll(filepath.Join(view.Root, dir), 0700); err != nil {
			return false
		}
	}
	// Proving a mount must not flush the entire upper filesystem on unmount.
	// A volatile mount leaves a marker that prevents reusing its workdir,
	// so keep the proof on the same filesystem with disposable directories.
	probe, err := os.MkdirTemp(view.Root, ".overlay-probe-")
	if err != nil {
		return false
	}
	defer func() {
		// The kernel may leave mode-000 directories for its work and
		// volatile marker. Open them for removal without following links.
		_ = filepath.WalkDir(filepath.Join(probe, "work"), func(path string, entry fs.DirEntry, err error) error {
			if err == nil && entry.IsDir() {
				return os.Chmod(path, 0700)
			}
			return err
		})
		ok = os.RemoveAll(probe) == nil && ok
	}()
	for _, dir := range []string{"upper", "work"} {
		if err := os.Mkdir(filepath.Join(probe, dir), 0700); err != nil {
			return false
		}
	}
	probeView := view
	probeView.Root = probe
	sandbox := isolation == "sandboxed" || isolation == "ci"
	p := &plan{Exe: r.exe, Overlay: &probeView, overlayProbe: true, Policy: policy{
		Tool: h.tool, Enforcer: h.enforcer, Sandbox: sandbox,
		Read:  canonicalAll(append(systemRoots(false), view.Image, r.exe)),
		Write: []string{view.Root},
	}}
	if root := r.cfg.PrivateWheelCache; root != "" && within(canonical(root), view.Image) {
		p.Policy.PrivateWheelCache = canonical(root)
	}
	argv, err := confineArgv(p, []string{"/bin/true"})
	if err != nil {
		return false
	}
	// Match the runtime's namespace probe budget. This runs no job code.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env, cmd.Dir = []string{}, view.Root
	return cmd.Run() == nil
}

// Executed only inside bubblewrap. Preserve the published path so absolute
// venv launchers and package paths reach the same overlay for every member.
func mountEnvironment(args []string, probe bool) error {
	if len(args) < 3 {
		return errors.New("runtime: overlay needs an image, an attempt directory and a command")
	}
	// Capabilities are per thread. Exec from the same thread that drops them.
	goruntime.LockOSThread()
	for len(args) > 2 && args[0] != "--" {
		image, root := args[0], args[1]
		if strings.ContainsAny(image+root, `\,:`) {
			return errors.New("runtime: unsupported overlay path")
		}
		data := "userxattr,lowerdir=" + image + ",upperdir=" + filepath.Join(root, "upper") + ",workdir=" + filepath.Join(root, "work")
		if probe {
			data += ",volatile"
		}
		if err := unix.Mount("overlay", image, "overlay", unix.MS_NOSUID|unix.MS_NODEV, data); err != nil {
			return fmt.Errorf("mount environment overlay: %w", err)
		}
		args = args[2:]
	}
	if len(args) < 2 || args[0] != "--" {
		return errors.New("runtime: missing command after environment overlays")
	}
	argv := args[1:]
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return err
	}
	for cap := 0; ; cap++ {
		err := unix.Prctl(unix.PR_CAPBSET_DROP, uintptr(cap), 0, 0, 0)
		if errors.Is(err, unix.EINVAL) {
			break // the kernel's last valid capability
		}
		if err != nil {
			return err
		}
	}
	if err := unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0); err != nil {
		return err
	}
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var caps [2]unix.CapUserData
	if err := unix.Capset(&header, &caps[0]); err != nil {
		return err
	}
	return unix.Exec(argv[0], argv, []string{})
}
