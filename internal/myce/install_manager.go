package myce

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// installManager adapts the existing injected command runner. The transaction
// owns ordering; only manager operations differ between systemd and launchd.
type installManager struct {
	os      string
	command func(context.Context, string, ...string) ([]byte, error)
}
type installUnitState struct {
	enabled        string
	loaded, active bool
	exited         bool
}
type installUnit struct {
	path  string
	label string
	state installUnitState
}

func (u installUnit) name() string { return filepath.Base(u.path) }
func (u installUnit) target() string {
	label := u.label
	if label == "" {
		label = strings.TrimSuffix(u.name(), ".plist")
	}
	return "gui/" + strconv.Itoa(os.Getuid()) + "/" + label
}
func installExit(err error, codes ...int) bool {
	var status interface{ ExitCode() int }
	if !errors.As(err, &status) {
		return false
	}
	for _, code := range codes {
		if status.ExitCode() == code {
			return true
		}
	}
	return false
}
func (m installManager) inspect(ctx context.Context, u installUnit) (installUnitState, error) {
	var s installUnitState
	if m.os == "linux" {
		b, err := m.command(ctx, "systemctl", "--user", "show", u.name(), "--property=UnitFileState", "--value")
		if err != nil {
			return s, err
		}
		s.enabled = strings.TrimSpace(string(b))
		// UnitFileState is empty for a definition absent from the manager. Unlike
		// is-enabled's overloaded exit status, a failed show is never a disabled unit.
		if s.enabled == "" {
			s.enabled = "not-found"
		}

		switch s.enabled {
		case "enabled", "enabled-runtime", "disabled", "static", "indirect", "not-found":
		default:
			return s, errors.New("unit enablement state cannot be safely restored; no install changes made")
		}
		_, err = m.command(ctx, "systemctl", "--user", "is-active", "--quiet", u.name())
		if err != nil && !installExit(err, 3, 4) {
			return s, err
		}
		s.active = err == nil
		return s, nil
	}
	b, err := m.command(ctx, "launchctl", "print", u.target())
	if installExit(err, 113) {
		return s, nil
	} // launchctl's service-not-found status
	if err != nil {
		return s, err
	}
	s.loaded = true
	for _, line := range strings.Split(string(b), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), " = ")
		if ok && key == "state" && value == "exited" {
			s.exited = true
		}
		if ok && (key == "state" && value == "running" || key == "pid" && value != "0") {
			s.active = true
		}
	}
	return s, nil
}
func (m installManager) reload(ctx context.Context, units []installUnit) error {
	if m.os == "linux" {
		_, err := m.command(ctx, "systemctl", "--user", "daemon-reload")
		return err
	}
	// launchd has no global reload. Unload cached definitions after restoring
	// disk; the registration phase bootstraps exactly the previously loaded jobs.
	var result error
	for _, u := range units {
		s, err := m.inspect(ctx, u)
		if err == nil && s.loaded {
			err = m.stop(ctx, u)
		}
		if err != nil {
			result = errors.Join(result, fmt.Errorf("%s reload: %w", u.name(), err))
		}
	}
	return result
}
func (m installManager) registration(ctx context.Context, u installUnit, want installUnitState) error {
	if m.os == "darwin" {
		ctx = context.WithValue(ctx, launchdLifecycleKey{}, true)
	}
	current, err := m.inspect(ctx, u)
	if err != nil {
		return err
	}
	if m.os == "darwin" {
		if current.loaded == want.loaded {
			return nil
		}
		if want.loaded {
			_, err = m.command(ctx, "launchctl", "bootstrap", "gui/"+strconv.Itoa(os.Getuid()), u.path)
		} else {
			err = m.stop(ctx, u)
		}
		return err
	}
	if current.enabled == want.enabled {
		return nil
	}
	// Drop links from the failed install first, including runtime enablement.
	if current.enabled != "not-found" {
		if _, err = m.command(ctx, "systemctl", "--user", "disable", u.name()); err != nil {
			return err
		}
	}
	switch want.enabled {
	case "enabled", "enabled-runtime":
		args := []string{"--user", "enable"}
		if want.enabled == "enabled-runtime" {
			args = append(args, "--runtime")
		}
		_, err = m.command(ctx, "systemctl", append(args, u.name())...)

	}
	// Static/indirect/absent states come from the restored definition; final
	// inspection must prove the exact state, rather than assuming disable did it.
	return err
}
func (m installManager) activity(ctx context.Context, u installUnit, active bool, restart bool) error {
	if m.os == "darwin" {
		ctx = context.WithValue(ctx, launchdLifecycleKey{}, true)
	}
	current, err := m.inspect(ctx, u)
	if err != nil {
		return err
	}
	if current.active == active && !(restart && active) {
		return nil
	}
	if m.os == "linux" {
		action := "stop"
		if active {
			action = "restart"
		}
		_, err = m.command(ctx, "systemctl", "--user", action, u.name())
	} else if active {
		_, err = m.command(ctx, "launchctl", "kickstart", "-k", u.target())
	} else if current.loaded && current.active {
		_, err = m.command(ctx, "launchctl", "kill", "SIGTERM", u.target())
	}
	if err == nil && m.os == "darwin" {
		return m.waitActivity(ctx, u, active)
	}
	return err
}

// bootstrap/kickstart acknowledge a request, not a running process. Observe
// activation separately; only caller cancellation bounds a pending transition.
func (m installManager) waitActivity(ctx context.Context, u installUnit, active bool) error {
	ctx = context.WithValue(ctx, launchdLifecycleKey{}, true)
	ticker := time.NewTicker(launchdStopPoll)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		state, err := m.inspect(ctx, u)
		if err != nil {
			return err
		}
		if state.active == active {
			return nil
		}
		if active && (!state.loaded || state.exited) {
			return errors.New("launchd service exited or unloaded before activation")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func installUnitPaths(c ServiceConfig) []string {
	paths := []string{c.Service}
	if c.Detection.OS == "linux" && c.Role == "worker" {
		for _, name := range []string{"myce-host-reconcile.timer", "myce-host-reconcile.service"} {
			paths = append(paths, filepath.Join(filepath.Dir(c.Service), name))
		}
	}
	return paths
}

const interimKeepAwakeLabel = "com.mycelium.keepawake"

// Recovery must attempt exclusion even when state inspection itself failed.
func (m installManager) stop(ctx context.Context, u installUnit) error {
	if m.os == "linux" {
		_, err := m.command(ctx, "systemctl", "--user", "stop", u.name())
		if installExit(err, 5) {
			return nil
		}
		return err
	}
	wait := context.WithValue(ctx, launchdLifecycleKey{}, true)
	if err := wait.Err(); err != nil {
		return err
	}
	_, err := m.command(wait, "launchctl", "bootout", u.target())
	if installExit(err, 113) {
		return nil
	}
	if err != nil {
		return err
	}
	// bootout acknowledges the request before launchd necessarily removes the
	// label. Reusing it sooner races bootstrap (EIO), including during rollback.
	ticker := time.NewTicker(launchdStopPoll)
	defer ticker.Stop()
	for {
		state, err := m.inspect(wait, u)
		if err != nil {
			return err
		}
		if !state.loaded {
			return nil
		}
		select {
		case <-wait.Done():
			return wait.Err()
		case <-ticker.C:
		}
	}
}

func obsoleteStartDropIns(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) ([]string, error) {
	if c.Detection.OS != "linux" || c.Role != "worker" {
		return nil, nil
	}
	paths, err := filepath.Glob(filepath.Join(filepath.Dir(c.Service), "myce-*.service.d", "*.conf"))
	if err != nil {
		return nil, err
	}
	effective, err := command(ctx, "systemctl", "--user", "show", filepath.Base(c.Service), "--property=DropInPaths", "--value")
	if err != nil {
		return nil, errors.New("cannot inspect effective service drop-ins")
	}
	paths = append(paths, strings.Fields(string(effective))...)
	seen := map[string]bool{}
	var retired []string
	for _, path := range paths {
		if seen[path] {
			continue
		}
		seen[path] = true
		if !filepath.IsAbs(path) {
			return nil, errors.New("cannot inspect effective service drop-ins")
		}
		st, err := os.Lstat(path)
		if err != nil || !st.Mode().IsRegular() || st.Size() > 1<<20 {
			return nil, errors.New("cannot inspect effective service drop-ins")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if bytes.Contains(data, []byte("_host-start-check")) {
			retired = append(retired, path)
		}
	}
	return retired, nil
}

// launchctl can be interrupted after handing a request to the daemon.
// Re-enter through a lifecycle operation that inspects its current state.
func (m installManager) recoverOperation(operation func() error) error {
	err := operation()
	if m.os != "darwin" || !(installExit(err, -1) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return err
	}
	if retry := operation(); retry != nil {
		return errors.Join(err, retry)
	}
	return nil
}
