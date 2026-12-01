package myce

import (
	"context"
	"errors"
	"log"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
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

// boundRecoveryLifecycle gives each systemd lifecycle job the unit's stop and
// start timeouts plus two measured manager round trips. An infinite or
// unreadable timeout leaves the job to systemd, as it is for the installer.
func boundRecoveryLifecycle(command func(context.Context, string, ...string) ([]byte, error)) func(context.Context, string, ...string) ([]byte, error) {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if !setupLifecycle(ctx, filepath.Base(name), args) {
			return command(ctx, name, args...)
		}
		unit := args[len(args)-1]
		if strings.HasSuffix(unit, ".timer") {
			// A timer owns no process: retiring its schedule is an ordinary
			// bounded manager transaction.
			bounded, cancel := SetupTimeout(ctx)
			defer cancel()
			return command(bounded, name, args...)
		}
		query, cancel := SetupTimeout(ctx)
		began := time.Now()
		data, err := command(query, name, "--user", "show", unit, "--property=TimeoutStopUSec", "--property=TimeoutStartUSec")
		elapsed := time.Since(began)
		cancel()
		var budget time.Duration
		for _, line := range strings.Split(string(data), "\n") {
			_, value, ok := strings.Cut(line, "=")
			if !ok {
				continue
			}
			d, parseErr := systemdTimeout(strings.TrimSpace(value))
			if parseErr != nil || d == 0 {
				err = errors.Join(err, errors.New("unbounded unit timeout"))
			}
			budget += d
		}
		if err != nil || budget == 0 {
			log.Print("warning: unit timeout unavailable or infinite; rollback waits for systemd completion")
			return command(ctx, name, args...)
		}
		bounded, cancel := context.WithTimeout(ctx, budget+2*elapsed)
		defer cancel()
		return command(bounded, name, args...)
	}
}

// systemdTimeout parses systemctl's formatted timespans, such as "1min 30s".
func systemdTimeout(value string) (time.Duration, error) {
	if value == "" || value == "infinity" {
		return 0, errors.New("no finite service timeout")
	}
	var total time.Duration
	for _, part := range strings.Fields(strings.ReplaceAll(value, "min", "m")) {
		for _, unit := range []struct {
			suffix string
			hours  float64
		}{{"month", 730.5}, {"y", 8766}, {"w", 168}, {"d", 24}} {
			if number, ok := strings.CutSuffix(part, unit.suffix); ok {
				n, err := strconv.ParseFloat(number, 64)
				if err != nil {
					return 0, err
				}
				part = strconv.FormatFloat(n*unit.hours, 'f', -1, 64) + "h"
				break
			}
		}
		d, err := time.ParseDuration(part)
		if err != nil || d < 0 {
			return 0, errors.New("invalid service timeout")
		}
		total += d
	}
	return total, nil
}
