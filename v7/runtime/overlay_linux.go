package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
)

// PrepareOverlay creates one mount and keeps detached attachments for setup,
// qualification and execution. A failed mount still carries its diagnostic.
func (r *Runner) PrepareOverlay(ctx context.Context, view *contract.EnvironmentOverlay, leaseRoot, isolation string) error {
	return r.prepareOverlay(ctx, view, leaseRoot, isolation, int(contract.OverlayStageCount), "overlay-open")
}

const npmOverlayHelper = "overlay-open-npm"

func (r *Runner) prepareNPMOverlay(ctx context.Context, p *plan, path, isolation string) string {
	if path == "" {
		return ""
	}
	const readOnly = "node_modules stays read-only: "
	h, ok := r.host.(linuxHost)
	if !ok || h.slice == "" {
		return readOnly + "the worker has no per-job memory accounting"
	}
	image := canonical(path)
	if !filepath.IsAbs(path) || filepath.Base(image) != "node_modules" ||
		!containedIn(p.Policy.ReadOnly, image) || slices.ContainsFunc(p.Policy.Hide, func(hide string) bool {
		return within(hide, image) || within(image, hide)
	}) {
		return readOnly + "the package directory cannot be mounted in this job"
	}
	base := filepath.Join(p.Dirs.Root, ".myce-volatile")
	if err := os.MkdirAll(base, 0700); err != nil {
		return readOnly + "the worker could not create a writable package view"
	}
	root, err := os.MkdirTemp(base, "view-")
	if err != nil {
		return readOnly + "the worker could not create a writable package view"
	}
	view := contract.EnvironmentOverlay{Image: image, Root: root}
	if err := r.prepareOverlay(ctx, &view, p.Dirs.Root, isolation, 1, npmOverlayHelper); err != nil {
		cleanupVolatileOverlays(&plan{Dirs: p.Dirs, VolatileOverlays: []contract.EnvironmentOverlay{view}})
		return readOnly + "OverlayFS is unavailable on this worker"
	}
	p.VolatileOverlays = append(p.VolatileOverlays, view)
	p.NPMModules = image
	return ""
}

func (r *Runner) prepareVolatileOverlays(ctx context.Context, dirs contract.AttemptDirs, preserveScratch bool) ([]contract.EnvironmentOverlay, error) {
	base := filepath.Join(dirs.Root, ".myce-volatile")
	paths := []string{dirs.Tmp}
	if !preserveScratch && dirs.Scratch != dirs.Tmp {
		paths = append(paths, dirs.Scratch)
	}
	if err := os.MkdirAll(base, 0700); err != nil {
		return nil, err
	}
	var views []contract.EnvironmentOverlay
	for _, path := range paths {
		image := canonical(path)
		if image == canonical(dirs.Work) {
			continue
		}
		// A previous launch's watcher may still be draining in this attempt.
		// Never reuse its upper, or let its cleanup delete the next one.
		root, err := os.MkdirTemp(base, "view-")
		if err == nil {
			view := contract.EnvironmentOverlay{Image: image, Root: root}
			err = r.prepareOverlay(ctx, &view, dirs.Root, "unsandboxed", 1, "overlay-open-volatile")
			views = append(views, view)
		}
		if err != nil {
			for _, view := range views {
				view.Close()
			}
			cleanupVolatileOverlays(&plan{Dirs: dirs, VolatileOverlays: views})
			return nil, err
		}
	}
	return views, nil
}

func cleanupVolatileOverlays(p *plan) {
	// A private command loses its mounts on exit, but the worker must
	// keep its bytes until the queue confirms acceptance or release.
	// Its verified attempt-tree deletion covers both upper and work.
	if p.PrivateData || len(p.VolatileOverlays) == 0 {
		return
	}
	base := filepath.Join(p.Dirs.Root, ".myce-volatile")
	for _, view := range p.VolatileOverlays {
		if filepath.Dir(view.Root) != base {
			continue
		}
		if err := localfs.RemoveTree(view.Root); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("runtime: discard temporary view: %v", err)
		}
	}
	// Other launches in this attempt own their own subdirectories.
	if err := os.Remove(base); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, unix.ENOTEMPTY) {
		log.Printf("runtime: discard temporary view directory: %v", err)
	}
}

func (r *Runner) prepareOverlay(ctx context.Context, view *contract.EnvironmentOverlay, leaseRoot, isolation string, stages int, helper string) (err error) {
	if err := r.init(); err != nil {
		return err
	}
	h, ok := r.host.(linuxHost)
	if !ok || h.enforcer != "bwrap" {
		return errors.New("runtime: environment overlay requires bubblewrap")
	}
	var kernel unix.Utsname
	if err := unix.Uname(&kernel); err != nil {
		return err
	}
	if release := unix.ByteSliceToString(kernel.Release[:]); !supportsRootlessVolatileOverlay(release) {
		return fmt.Errorf("runtime: volatile overlay with userxattr requires Linux 5.11 or later (found %s)", release)
	}
	image, root := canonical(view.Image), canonical(view.Root)
	if strings.ContainsAny(image+root, `\,:`) {
		return errors.New("runtime: unsupported overlay path")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return err
	}
	if leaseRoot == "" {
		leaseRoot = root
	}
	lease, err := os.Open(leaseRoot)
	if err != nil {
		return err
	}
	prepared := contract.EnvironmentOverlay{Image: image, Root: root, Lease: lease}
	defer func() {
		if err != nil {
			prepared.Close()
		}
	}()
	if err := unix.Flock(int(lease.Fd()), unix.LOCK_SH|unix.LOCK_NB); err != nil {
		return fmt.Errorf("lease environment view: %w", err)
	}
	if helper != npmOverlayHelper {
		for _, dir := range []string{"upper", "work"} {
			// A volatile workdir cannot be reused. Recovery must settle the
			// previous attempt and remove its view, including both directories.
			if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
				return err
			}
		}
	}

	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fds[0])
	sender := os.NewFile(uintptr(fds[1]), "environment overlay sender")
	argv := []string{h.tool, "--die-with-parent", "--unshare-user", "--dev-bind", "/", "/", "--ro-bind", image, image}
	argv = appendOverlayCaps(argv)
	cmd := procenv.CommandContext(ctx, argv[0], append(argv[1:], "--", r.exe, childArg, helper, image, root)...)
	cmd.Env, cmd.Dir = []string{}, "/"
	// The helper's copy of the lease survives a worker crash until the
	// helper closes its mounts and socket. A replay can then remove the view.
	cmd.ExtraFiles = []*os.File{sender, lease}
	err = runOverlayCommand(ctx, cmd)
	sender.Close()
	if err != nil {
		return err
	}

	// The extra attachment tests the actual sandbox and attach path with
	// no job code. Every attachment refers to the same superblock.
	fdsReceived, err := receiveOverlays(fds[0], stages+1)
	if err != nil {
		return err
	}
	for i := 0; i < stages; i++ {
		prepared.Mounts[i] = os.NewFile(uintptr(fdsReceived[i]), "environment mount")
	}
	proof := os.NewFile(uintptr(fdsReceived[stages]), "environment mount proof")
	defer proof.Close()
	probeView := contract.EnvironmentOverlay{Image: image, Root: root}
	p := &plan{Exe: r.exe, Overlay: &probeView, PreparedOverlays: true, Policy: policy{
		Tool: h.tool, Enforcer: h.enforcer, Sandbox: isolation == "sandboxed" || isolation == "ci",
		Read:  canonicalAll(append(systemRoots(false), image, r.exe)),
		Write: []string{root},
	}}
	if cache := r.cfg.PrivateWheelCache; cache != "" && within(canonical(cache), image) {
		p.Policy.PrivateWheelCache = canonical(cache)
	}
	argv, err = confineArgv(p, []string{"/bin/true"})
	if err != nil {
		return err
	}
	cmd = procenv.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env, cmd.Dir = []string{}, "/"
	// The proof runs only /bin/true. It may hold the lease until it exits
	// even if the worker dies during the probe.
	cmd.ExtraFiles = []*os.File{nil, proof, lease}
	if err := runOverlayCommand(ctx, cmd); err != nil {
		return err
	}
	view.Mounts, view.Lease = prepared.Mounts, prepared.Lease
	return nil
}

// Bubblewrap's child waits for its parent before it asks to die with it.
// Killing only the parent in between leaves the child waiting for good, with
// our output pipe and the view's lease open. So a cancel kills both.
func runOverlayCommand(ctx context.Context, cmd *exec.Cmd) error {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("runtime: environment overlay: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func supportsRootlessVolatileOverlay(release string) bool {
	parts := strings.SplitN(release, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	minor, err := strconv.Atoi(parts[1])
	return err == nil && (major > 5 || major == 5 && minor >= 11)
}

func receiveOverlays(socket, attachments int) ([]int, error) {
	var payload [1]byte
	control := make([]byte, unix.CmsgSpace(4*attachments))
	n, size, flags, _, err := unix.Recvmsg(socket, payload[:], control, unix.MSG_CMSG_CLOEXEC)
	if err != nil {
		return nil, err
	}
	header, data, _, err := unix.ParseOneSocketControlMessage(control[:size])
	if err != nil {
		return nil, fmt.Errorf("runtime: receive environment mount: %w", err)
	}
	mounts, err := unix.ParseUnixRights(&unix.SocketControlMessage{Header: header, Data: data})
	if err != nil {
		return nil, err
	}
	if n != 1 || payload[0] != 1 || flags&unix.MSG_CTRUNC != 0 || len(mounts) != attachments {
		for _, fd := range mounts {
			unix.Close(fd)
		}
		return nil, errors.New("runtime: invalid environment mount attachment")
	}
	return mounts, nil
}

// openEnvironmentOverlay runs only inside the privileged, rootless mount
// helper. Moving each detached attachment into a launch namespace consumes
// that attachment. All attachments share one volatile overlay superblock.
func openEnvironmentOverlay(args []string, stages int, volatile bool) error {
	return openOverlay(args, stages, volatile, false)
}

func openNPMOverlay(args []string) error {
	return openOverlay(args, 1, false, true)
}

func openOverlay(args []string, stages int, volatile, npm bool) error {
	if len(args) != 2 {
		return errors.New("runtime: overlay open needs an image and an attempt directory")
	}
	image, root := args[0], args[1]
	goruntime.LockOSThread()
	if npm {
		// Only the job writes these pages, so the job's cgroup pays for
		// copy-up. Let the job's memory policy bound the data, with no
		// second tmpfs size or inode limit.
		if err := unix.Mount("tmpfs", root, "tmpfs", unix.MS_NODEV|unix.MS_NOSUID, "mode=0700,size=0,nr_inodes=0"); err != nil {
			return fmt.Errorf("mount npm overlay upper: %w", err)
		}
		for _, dir := range []string{"upper", "work"} {
			if err := os.Mkdir(filepath.Join(root, dir), 0700); err != nil {
				return err
			}
		}
	}
	if err := mountOverlay(image, root, volatile); err != nil {
		return err
	}
	var mounts []int
	defer func() {
		for _, fd := range mounts {
			unix.Close(fd)
		}
	}()
	for range stages + 1 {
		fd, err := unix.OpenTree(unix.AT_FDCWD, image, unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
		if err != nil {
			return fmt.Errorf("open environment mount: %w", err)
		}
		mounts = append(mounts, fd)
	}
	if err := unix.Sendmsg(3, []byte{1}, unix.UnixRights(mounts...), nil, 0); err != nil {
		return fmt.Errorf("send environment mounts: %w", err)
	}
	return nil
}

func mountOverlay(image, root string, volatile bool) error {
	if strings.ContainsAny(image+root, `\,:`) {
		return errors.New("runtime: unsupported overlay path")
	}
	data := "userxattr,lowerdir=" + image + ",upperdir=" + filepath.Join(root, "upper") + ",workdir=" + filepath.Join(root, "work")
	if volatile {
		data += ",volatile"
	}
	if err := unix.Mount("overlay", image, "overlay", unix.MS_NOSUID|unix.MS_NODEV, data); err != nil {
		return fmt.Errorf("mount environment overlay: %w", err)
	}
	return nil
}

// The environment attachments are one-use. Retain them on a temporary
// mount failure and undo only this helper's optional mounts. The same
// launcher can then proceed on its ordinary directories before custody.
func attachTemporary(first int, paths []string) error {
	for i, path := range paths {
		fd := first + i
		err := unix.MoveMount(fd, "", unix.AT_FDCWD, path, unix.MOVE_MOUNT_F_EMPTY_PATH)
		unix.Close(fd)
		if err == nil {
			continue
		}
		for j := i + 1; j < len(paths); j++ {
			unix.Close(first + j)
		}
		for j := i - 1; j >= 0; j-- {
			if err := unix.Unmount(paths[j], unix.MNT_DETACH); err != nil {
				return fmt.Errorf("detach temporary view: %w", err)
			}
		}
		status, _ := json.Marshal(launchStatus{TemporaryFallback: true})
		_, err = unix.Write(3, append(status, '\n'))
		return err
	}
	return nil
}

// Executed only inside bubblewrap. Preserve the published path so absolute
// venv launchers and package paths reach the same overlay for every member.
func mountEnvironment(args []string, attach bool) error {
	if len(args) < 3 {
		return errors.New("runtime: overlay needs an image, an attempt directory and a command")
	}
	// Capabilities are per thread. Exec from the same thread that drops them.
	goruntime.LockOSThread()
	for fd := 4; len(args) > 1 && args[0] != "--"; fd++ {
		if attach && args[0] == "--temporary" {
			end := slices.Index(args, "--")
			if end < 2 {
				return errors.New("runtime: missing temporary overlay paths or command")
			}
			if err := attachTemporary(fd, args[1:end]); err != nil {
				return err
			}
			args = args[end:]
			break
		}
		image := args[0]
		if attach {
			if err := unix.MoveMount(fd, "", unix.AT_FDCWD, image, unix.MOVE_MOUNT_F_EMPTY_PATH); err != nil {
				err := fmt.Errorf("attach environment overlay: %w", err)
				status, _ := json.Marshal(launchStatus{Code: 125, Cause: err.Error(), Fault: faultOverlay, Resource: contract.HeadroomCode(err)})
				// Launches have a status pipe. The disposable proof instead
				// reads stderr and ignores status.
				_, _ = unix.Write(3, append(status, '\n'))
				return err
			}
			unix.Close(fd)
			args = args[1:]
		} else {
			if len(args) < 3 {
				break
			}
			if err := mountOverlay(image, args[1], false); err != nil {
				return err
			}
			args = args[2:]
		}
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
