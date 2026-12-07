package myce

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
)

type ServiceSessionReport struct{ Manager, Lingering, Limitation, MemoryEnforcement string }

// EnsureOnboardingServiceSession validates the session before the narrow user
// lingering action, never sudo. Callers with more preflights use the read-only
// PreflightOnboardingServiceSession first and defer this action until afterward.
func EnsureOnboardingServiceSession(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) (ServiceSessionReport, error) {
	report, err := PreflightOnboardingServiceSession(ctx, c, command)
	if err != nil || report.Lingering != "disabled" {
		return report, err
	}
	uid := strconv.Itoa(os.Getuid())
	if _, err = command(ctx, "loginctl", "enable-linger", uid); err != nil {
		return report, preflightError("lingering_permission_required", "service", "could not enable lingering; administrator must run loginctl enable-linger for this user")
	}
	b, err := command(ctx, "loginctl", "show-user", uid, "--property=Linger", "--value")
	if err != nil || strings.TrimSpace(string(b)) != "yes" {
		return report, preflightError("lingering_unavailable", "service", "lingering action did not verify; administrator must enable it for this user")
	}
	report.Lingering = "enabled and verified"
	return report, nil
}

// PreflightOnboardingServiceSession inspects manager access and lingering
// without changing the user's boot/logout service lifecycle.
func PreflightOnboardingServiceSession(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) (ServiceSessionReport, error) {
	report := ServiceSessionReport{MemoryEnforcement: "admission-only until Linux cgroup delegation is verified"}
	if command == nil {
		return report, preflightError("service_session_unavailable", "service", "service manager runner missing")
	}
	uid := strconv.Itoa(os.Getuid())
	if c.RequireMemoryCeilings && c.Detection.OS != "linux" {
		return report, preflightError("memory_ceilings_unsupported", "service", "required memory ceilings are unsupported on macOS; RAM and CPU budgets are admission-only")
	}
	switch c.Detection.OS {
	case "linux":
		report.Manager = "systemd user"
		// Verify manager access before the persistent lingering action too.
		if _, err := command(ctx, "systemctl", "--user", "show-environment"); err != nil {
			return report, preflightError("service_session_unavailable", "service", "systemd user manager is unavailable; log in as the service user")
		}
		b, err := command(ctx, "loginctl", "show-user", uid, "--property=Linger", "--value")
		if err != nil {
			return report, preflightError("lingering_unavailable", "service", "cannot inspect lingering; administrator must enable it for this user")
		}
		switch strings.TrimSpace(string(b)) {
		case "yes":
			report.Lingering = "already enabled"
		case "no":
			report.Lingering = "disabled"
		default:
			return report, preflightError("lingering_unavailable", "service", "unknown lingering state; administrator must inspect loginctl")
		}
	case "darwin":
		report.Manager = "launchd gui/" + uid
		report.Limitation = "LaunchAgent starts at GUI login and does not run before login or survive GUI logout; Local Network approval may require the user"
		report.MemoryEnforcement = "admission-only; macOS has no supported CPU-time or RAM ceiling"
		if _, err := command(ctx, "launchctl", "print", "gui/"+uid); err != nil {
			return report, preflightError("gui_session_required", "service", "log in to the macOS GUI as the service user; a LaunchAgent cannot provide pre-login service")
		}
	default:
		return report, preflightError("service_platform_unsupported", "service", "only Linux user systemd and macOS GUI launchd are supported")
	}
	return report, nil
}

func (r ServiceSessionReport) String() string {
	return fmt.Sprintf("%s; lingering: %s; %s; %s", r.Manager, r.Lingering, r.Limitation, r.MemoryEnforcement)
}

// boundedProbeOutput caps both stdout and stderr while still draining the
// subprocess pipes. Version/inventory output and private stderr never escape
// through operator-facing errors.
type boundedProbeOutput struct {
	buffer bytes.Buffer
	limit  int
}

func (b *boundedProbeOutput) Bytes() []byte { return b.buffer.Bytes() }

func (b *boundedProbeOutput) Write(p []byte) (int, error) {
	n := len(p)
	if remaining := b.limit - b.buffer.Len(); remaining > 0 {
		if len(p) > remaining {
			p = p[:remaining]
		}
		_, _ = b.buffer.Write(p)
	}
	return n, nil
}
