//go:build darwin || linux

package probe

import (
	"context"
	"os"
	"os/exec"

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
