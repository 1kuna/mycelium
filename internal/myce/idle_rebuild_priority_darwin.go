package myce

import "golang.org/x/sys/unix"

func lowerIdleRebuildIOPriority() error {
	const darwinThread, darwinBackground = 3, 0x1000
	return unix.Setpriority(darwinThread, 0, darwinBackground)
}
