package myce

import (
	"os"
	"path/filepath"
	"strconv"

	"golang.org/x/sys/unix"
)

func hostContainerSocketAvailable() bool {
	userRun := filepath.Join("/run/user", strconv.Itoa(os.Geteuid()))
	paths := []string{
		"/run/docker.sock", "/var/run/docker.sock", "/run/containerd/containerd.sock",
		"/run/docker/containerd/containerd.sock", "/run/podman/podman.sock", "/run/crio/crio.sock",
		filepath.Join(userRun, "docker.sock"), filepath.Join(userRun, "podman/podman.sock"),
		filepath.Join(userRun, "containerd/containerd.sock"),
	}
	if home, err := os.UserHomeDir(); err == nil {
		paths = append(paths, filepath.Join(home, ".docker/desktop/docker.sock"))
	}
	for _, path := range paths {
		if accessibleRuntimeSocket(path) {
			return true
		}
	}
	return false
}

func accessibleRuntimeSocket(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode()&os.ModeSocket != 0 && unix.Access(path, unix.W_OK) == nil
}

// Docker and containerd's local APIs use AF_UNIX stream sockets. On kernels
// without pathname socket mediation, classic seccomp cannot distinguish the
// runtime's sockaddr from another pathname. On a worker with an accessible
// runtime socket, withhold new Unix streams from plain jobs and descendants.
// Existing sandboxed jobs already withhold them. Keep TCP, other native socket
// types and connected socketpairs available.
func nativeApplyContainerSocketGuard() error {
	filter, err := nativeSeccompHeader()
	if err != nil {
		return err
	}
	deny := unix.SockFilter{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)}
	socket := []unix.SockFilter{
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 16}, // domain
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: unix.AF_UNIX, Jf: 4},
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 24}, // type and flags
		{Code: unix.BPF_ALU | unix.BPF_AND | unix.BPF_K, K: ^uint32(unix.SOCK_CLOEXEC | unix.SOCK_NONBLOCK)},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: unix.SOCK_STREAM, Jf: 1}, deny,
	}
	filter = append(filter,
		// io_uring can make sockets outside the socket syscall filter.
		unix.SockFilter{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: unix.SYS_IO_URING_SETUP, Jf: 1}, deny,
		unix.SockFilter{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: unix.SYS_SOCKET, Jf: uint8(len(socket))},
	)
	filter = append(filter, socket...)
	filter = append(filter, unix.SockFilter{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ALLOW})
	return nativeInstallSeccomp(filter)
}
