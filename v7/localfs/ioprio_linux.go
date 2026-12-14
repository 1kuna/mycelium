package localfs

import (
	"runtime"
	"syscall"
)

// BackgroundIO puts the calling goroutine's I/O in the idle class until
// restore: it pins the goroutine to its thread and sets that thread's I/O
// priority, so only its own reads and direct writes yield to other work.
func BackgroundIO() (restore func()) {
	runtime.LockOSThread()
	const who, idle = 1, 3 << 13 // IOPRIO_WHO_PROCESS (0: this thread), IOPRIO_CLASS_IDLE
	old, _, errno := syscall.Syscall(syscall.SYS_IOPRIO_GET, who, 0, 0)
	if errno != 0 {
		return runtime.UnlockOSThread
	}
	if _, _, errno := syscall.Syscall(syscall.SYS_IOPRIO_SET, who, 0, idle); errno != 0 {
		return runtime.UnlockOSThread
	}
	return func() {
		syscall.Syscall(syscall.SYS_IOPRIO_SET, who, 0, old)
		runtime.UnlockOSThread()
	}
}
