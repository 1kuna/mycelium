//go:build darwin || linux

package main

import (
	"os"
	"syscall"
)

// reexec replaces this process with the newly approved binary, retaining its PID.
func reexec() error {
	exe, err := executable()
	if err != nil {
		return err
	}
	return syscall.Exec(exe, os.Args, os.Environ())
}
