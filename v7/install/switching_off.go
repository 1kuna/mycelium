package install

import (
	"context"
	"os/exec"
	"runtime"
	"strings"
	"time"
)

// SwitchingOff reports that this process is stopping because the service
// manager is, which happens when the machine switches off or its user logs
// out. macOS gives a service no such word.
func SwitchingOff() bool {
	if runtime.GOOS != "linux" {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, _ := exec.CommandContext(ctx, "systemctl", "--user", "is-system-running").Output() // nonzero unless "running"
	return strings.TrimSpace(string(out)) == "stopping"
}
