//go:build !windows

package contract

import "syscall"

var (
	diskExhausted   = []error{syscall.ENOSPC, syscall.EDQUOT}
	memoryExhausted = []error{syscall.ENOMEM}
)
