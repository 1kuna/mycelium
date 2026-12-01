package myce

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// LocalHealthFindings reports what is wrong with this machine's installed
// services, for myce status. It runs only cheap read-only checks: the service
// manager, Linux lingering and the NAS mount. A healthy machine reports none.
func LocalHealthFindings(ctx context.Context, home string, probe MachineProbe) []string {
	configs, _ := filepath.Glob(filepath.Join(home, ".local", "share", "mycelium", "*", "config.json"))
	if len(configs) == 0 || probe.Command == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var findings []string
	linger := false
	for _, path := range configs {
		c, err := ReadServiceConfig(path)
		if err != nil {
			findings = append(findings, fmt.Sprintf("health: %s: unreadable installed config", filepath.Base(filepath.Dir(path))))
			continue
		}
		name := filepath.Base(filepath.Dir(path))
		if _, err := EnrollmentServiceHealth(ctx, c, probe.Command); err != nil {
			findings = append(findings, fmt.Sprintf("health: %s service: %v", name, err))
		}
		if c.NAS != "" && c.RequireMountedNAS {
			mounts, err := boundedNASInventory(ctx, c.Detection.OS, probe.Command)
			if err == nil && !slices.ContainsFunc(mounts, func(m nasMount) bool { return m.kind != "autofs" && withinNAS(m.root, c.NAS) }) {
				findings = append(findings, fmt.Sprintf("health: %s NAS %s is not mounted", name, c.NAS))
			}
		}
		linger = linger || c.Detection.OS == "linux"
	}
	if linger {
		uid := fmt.Sprint(os.Getuid())
		if b, err := probe.Command(ctx, "loginctl", "show-user", uid, "--property=Linger", "--value"); err == nil && strings.TrimSpace(string(b)) == "no" {
			findings = append(findings, "health: user lingering is off, so services start only at login; an administrator must run loginctl enable-linger "+uid)
		}
	}
	return findings
}
