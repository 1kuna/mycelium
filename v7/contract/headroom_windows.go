package contract

import (
	"syscall"

	"golang.org/x/sys/windows"
)

var (
	diskExhausted = []error{syscall.ENOSPC, syscall.EDQUOT,
		windows.ERROR_DISK_FULL, windows.ERROR_HANDLE_DISK_FULL, windows.ERROR_DISK_QUOTA_EXCEEDED}
	memoryExhausted = []error{syscall.ENOMEM,
		windows.ERROR_NOT_ENOUGH_MEMORY, windows.ERROR_OUTOFMEMORY, windows.ERROR_COMMITMENT_LIMIT}
)
