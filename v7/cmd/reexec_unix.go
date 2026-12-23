//go:build darwin || linux

package main

import (
	"context"
	"os"
	"os/signal"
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

// ownerSwitch delivers the menu-bar app's Off: launchctl kill SIGUSR2.
func ownerSwitch() <-chan os.Signal {
	off := make(chan os.Signal, 2) // Off, then Stop now
	signal.Notify(off, syscall.SIGUSR2)
	return off
}

func runPlatformWorker(ctx context.Context, cfg dev.WorkerConfig) error {
	trim := make(chan os.Signal, 1)
	signal.Notify(trim, syscall.SIGUSR1)
	defer signal.Stop(trim)
	cfg.DiskTrim = trim
	return dev.RunWorker(ctx, cfg)
}
