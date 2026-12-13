//go:build darwin || linux

package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"mycelium/v7/dev"
)

func inheritedFile(fd int) *os.File {
	syscall.CloseOnExec(fd)
	return os.NewFile(uintptr(fd), "queue handoff")
}

// reexec replaces this process with the newly approved binary, retaining its PID.
func reexec() error {
	exe, err := executable()
	if err != nil {
		return err
	}
	return syscall.Exec(exe, os.Args, os.Environ())
}

func runPlatformWorker(ctx context.Context, cfg dev.WorkerConfig) error {
	trim := make(chan os.Signal, 1)
	signal.Notify(trim, syscall.SIGUSR1)
	defer signal.Stop(trim)
	cfg.DiskTrim = trim
	return dev.RunWorker(ctx, cfg)
}
