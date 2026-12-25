//go:build darwin || linux

package probe

import (
	"context"
	"os"
	"os/exec"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

// Read only the worker user's process names and resident memory. PIDs and
// parent IDs are used locally to exclude Mycelium's own processes.
func ownerProcesses(ctx context.Context, attempts []contract.Process) []contract.ProcessMemory {
	excluded, ok := runtime.ManagedPIDs(attempts)
	if !ok {
		return nil
	}
	excluded[os.Getpid()] = true
	raw, err := exec.CommandContext(ctx, "/bin/ps", "-x", "-o", "pid=,ppid=,rss=,comm=").Output()
	if err != nil {
		return nil
	}
	return topProcesses(raw, excluded)
}

// ownCPUSeconds is what this process has used, with every thread it has.
func ownCPUSeconds() float64 {
	var u unix.Rusage
	if unix.Getrusage(unix.RUSAGE_SELF, &u) != nil {
		return 0
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano()).Seconds()
}
