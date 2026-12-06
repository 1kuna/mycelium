package myce

import "golang.org/x/sys/unix"

func lowerIdleRebuildIOPriority() error {
	const process, idleClass = 1, 3
	_, _, errno := unix.Syscall(unix.SYS_IOPRIO_SET, process, 0, idleClass<<13)
	if errno != 0 {
		return errno
	}
	return nil
}
