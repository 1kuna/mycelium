package myce

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

type nativeContainerSocketIsolation struct {
	paths []string
	bwrap string
}

func hostNativeContainerSocketIsolation() (nativeContainerSocketIsolation, error) {
	paths, err := hostContainerSocketPaths()
	isolation := nativeContainerSocketIsolation{paths: paths}
	if len(paths) > 0 {
		isolation.bwrap = nativeContainerNamespaceLauncher()
	}
	return isolation, err
}

func (s nativeContainerSocketIsolation) reportCapability(caps []string) []string {
	if len(s.paths) > 0 && s.bwrap == "" {
		return append(caps, containerSocketIsolationUnavailable)
	}
	return caps
}

// Probe from the worker service, whose policy may differ from a login shell.
// Plain jobs keep host networking and need only this namespace configuration.
var nativeContainerNamespaceLauncher = sync.OnceValue(func() string {
	bwrap, err := exec.LookPath("bwrap")
	if err != nil || !probeNativeContainerNamespace(bwrap) {
		return ""
	}
	return bwrap
})

func probeNativeContainerNamespace(bwrap string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bwrap, append(nativeContainerNamespaceBase(), "--", "/bin/true")...)
	cmd.Env = environmentList(jobBaseEnvironment())
	return cmd.Run() == nil
}

func hostContainerSocketPaths() ([]string, error) {
	userRun := filepath.Join("/run/user", strconv.Itoa(os.Geteuid()))
	candidates := []string{
		"/run/docker.sock", "/var/run/docker.sock", "/run/containerd/containerd.sock",
		"/run/docker/containerd/containerd.sock", "/run/podman/podman.sock", "/run/crio/crio.sock",
		filepath.Join(userRun, "docker.sock"), filepath.Join(userRun, "podman/podman.sock"),
		filepath.Join(userRun, "containerd/containerd.sock"),
	}
	if home, err := os.UserHomeDir(); err == nil {
		candidates = append(candidates, filepath.Join(home, ".docker/desktop/docker.sock"))
	}
	return accessibleContainerSocketPaths(candidates)
}

func accessibleContainerSocketPaths(candidates []string) ([]string, error) {
	var paths []string
	for _, path := range candidates {
		info, err := os.Stat(path)
		if err != nil || info.Mode()&os.ModeSocket == 0 || unix.Faccessat(unix.AT_FDCWD, path, unix.W_OK, unix.AT_EACCESS) != nil {
			continue
		}
		parent, err := filepath.EvalSymlinks(filepath.Dir(path))
		if err != nil {
			return nil, err
		}
		target, err := filepath.EvalSymlinks(path)
		if err != nil {
			return nil, err
		}
		// Hide the endpoint and its standard entry, which may itself be a symlink.
		paths = append(paths, target, filepath.Join(parent, filepath.Base(path)))
	}
	slices.Sort(paths)
	return slices.Compact(paths), nil
}

// Keep the host network, device mounts and workspace. A private procfs keeps
// the host's mount view from being reachable through another process's root.
func nativeContainerNamespaceBase() []string {
	return []string{"--unshare-user", "--unshare-pid", "--die-with-parent", "--cap-drop", "ALL", "--dev-bind", "/", "/", "--proc", "/proc"}
}

func nativeContainerNamespaceOptions(paths []string) ([]string, error) {
	options := nativeContainerNamespaceBase()
	var parents []string
	for _, path := range paths {
		parent := filepath.Dir(path)
		if parent == "/" {
			return nil, errors.New("container socket parent is the filesystem root")
		}
		parents = append(parents, parent)
	}
	slices.Sort(parents)
	parents = slices.Compact(parents)
	for _, parent := range parents {
		if slices.ContainsFunc(parents, func(other string) bool {
			return other != parent && nativePathContains(other, parent)
		}) {
			continue
		}
		if err := appendContainerSocketMounts(&options, parent, paths); err != nil {
			return nil, err
		}
	}
	return options, nil
}

// Mount a private parent and restore its siblings. A bind mount placed over
// the socket itself would stop masking the name when the daemon replaces it.
func appendContainerSocketMounts(options *[]string, dir string, paths []string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	*options = append(*options, "--tmpfs", dir)
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		switch {
		case slices.Contains(paths, path):
		case slices.ContainsFunc(paths, func(socket string) bool { return nativePathContains(path, socket) }):
			if err := appendContainerSocketMounts(options, path, paths); err != nil {
				return err
			}
		case entry.Type()&os.ModeSymlink != 0:
			target, err := os.Readlink(path)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			*options = append(*options, "--symlink", target, path)
		default:
			*options = append(*options, "--dev-bind-try", path, path)
		}
	}
	return nil
}

func (s nativeContainerSocketIsolation) wrapPayload(args []string, work string) ([]string, error) {
	options, err := nativeContainerNamespaceOptions(s.paths)
	if err != nil {
		return nil, err
	}
	return nativeNamespaceMonitorFileArgs(s.bwrap, options, args, work)
}
