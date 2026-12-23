//go:build unix && !linux

package one

import "syscall"

const spreads = false

// Guest and Reexec belong to Linux, where children can run elsewhere.
func Guest()  {}
func Reexec() {}

func dup(from, to int) error { return syscall.Dup2(from, to) }
