//go:build darwin || linux

package main

import (
	"context"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/dev"
)

// reexec replaces this process with the newly approved binary, retaining its PID.
func reexec() error {
	return reexecWithListeners(nil)
}

func reexecWithListeners(listeners []*os.File) error {
	exe, err := executable()
	if err != nil {
		return err
	}
	env := os.Environ()
	if len(listeners) > 0 {
		// Only our replacement may inherit the sockets, never a child
		// process started concurrently by a hook.
		syscall.ForkLock.RLock()
		defer syscall.ForkLock.RUnlock()
		var fds []string
		for _, f := range listeners {
			fd := f.Fd()
			if _, err := unix.FcntlInt(fd, unix.F_SETFD, 0); err != nil {
				return err
			}
			defer syscall.CloseOnExec(int(fd))
			fds = append(fds, strconv.Itoa(int(fd)))
		}
		env = append(env, queueFDs+"="+strings.Join(fds, ","))
	}
	return syscall.Exec(exe, os.Args, env)
}

func runPlatformWorker(ctx context.Context, cfg dev.WorkerConfig) error {
	trim := make(chan os.Signal, 1)
	signal.Notify(trim, syscall.SIGUSR1)
	defer signal.Stop(trim)
	cfg.DiskTrim = trim
	return dev.RunWorker(ctx, cfg)
}
