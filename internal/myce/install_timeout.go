package myce

import (
	"context"
	"path/filepath"
	"slices"
	"time"
)

// BoundSetupCommand bounds ordinary setup probes. Service-manager lifecycle
// jobs are bounded by the manager's own unit timeouts: killing the client
// early would leave a job still changing manager state during rollback, so
// they keep only the caller's cancellation.
func BoundSetupCommand(command func(context.Context, string, ...string) ([]byte, error)) func(context.Context, string, ...string) ([]byte, error) {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if setupLifecycle(ctx, filepath.Base(name), args) {
			return command(ctx, name, args...)
		}
		bounded, cancel := SetupTimeout(ctx)
		defer cancel()
		return command(bounded, name, args...)
	}
}

func setupLifecycle(ctx context.Context, name string, args []string) bool {
	switch name {
	case "launchctl":
		if ctx.Value(launchdLifecycleKey{}) == true {
			return true
		}
		return len(args) > 0 && slices.Contains([]string{"bootout", "bootstrap", "kickstart", "kill"}, args[0])
	case "systemctl":
		return slices.ContainsFunc(args, func(arg string) bool {
			return slices.Contains([]string{"stop", "start", "restart", "try-restart", "--now"}, arg)
		})
	}
	return false
}

// Lifecycle observations share caller cancellation with their manager operation;
// an ordinary setup-probe timeout must not interrupt label or activation proof.
type launchdLifecycleKey struct{}

const launchdStopPoll = 20 * time.Millisecond

// Storage validation has per-operation progress bounds. Keep cancellation across
// the install; service waits follow systemd and ordinary probes stay bounded.
func BoundSetupProbe(probe MachineProbe) MachineProbe {
	command, commandEnv := probe.Command, probe.CommandEnv
	if command != nil {
		probe.Command = BoundSetupCommand(command)
	}
	if commandEnv != nil {
		probe.CommandEnv = func(ctx context.Context, env map[string]string, name string, args ...string) ([]byte, error) {
			return BoundSetupCommand(func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return commandEnv(ctx, env, name, args...)
			})(ctx, name, args...)
		}
	}
	return probe
}

// SetupWithServiceSession prepares the service manager immediately before activation.
func SetupWithServiceSession(install SetupInstaller) SetupInstaller {
	return func(ctx context.Context, c ServiceConfig, executable, token string, command func(context.Context, string, ...string) ([]byte, error)) error {
		if err := EnsureSetupServiceSession(ctx, c, command); err != nil {
			return err
		}
		return install(ctx, c, executable, token, command)
	}
}
