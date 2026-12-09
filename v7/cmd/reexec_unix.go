//go:build darwin || linux

package main

import (
	"context"
	"os"
	"syscall"

	"mycelium/v7/dev"
)

// reexec replaces this process with the newly approved binary, retaining its PID.
func reexec() error {
	exe, err := executable()
	if err != nil {
		return err
	}
	return syscall.Exec(exe, os.Args, os.Environ())
}

func runPlatformWorker(ctx context.Context, cfg dev.WorkerConfig) error {
	return dev.RunWorker(ctx, cfg)
}
