package myce

import (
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

func fileExists(path string) bool { _, err := os.Lstat(path); return err == nil }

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

// ErrWorkerUnitIdentity refuses a reinstall whose loaded worker unit is not the
// definition install writes: a shadowing FragmentPath, or legacy containment.
// Restarting it would keep that identity, so the operator resolves it first.
var ErrWorkerUnitIdentity = errors.New("worker_unit_identity_mismatch")

func checkWorkerUnitIdentity(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) error {
	if c.Detection.OS != "linux" || c.Role != "worker" || !fileExists(c.Service) {
		return nil
	}
	if command == nil {
		return errors.New("worker_unit_observation_unavailable")
	}
	b, err := command(ctx, "systemctl", "--user", "show", filepath.Base(c.Service))
	if err != nil {
		return fmt.Errorf("worker_unit_observation_unavailable: %w", err)
	}
	unit := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			unit[k] = v
		}
	}
	if unit["ActiveState"] == "" || unit["Slice"] == "" || unit["OOMScoreAdjust"] == "" || unit["ActiveState"] == "active" && unit["ControlGroup"] == "" {
		return errors.New("worker_unit_observation_unavailable: incomplete unit identity or containment properties")
	}
	var placement error
	if group := unit["ControlGroup"]; group != "" {
		_, placement = jointMemoryRoot(group, c.workerSlice())
	}
	if unit["FragmentPath"] != c.Service || unit["Slice"] != c.workerSlice() || unit["OOMScoreAdjust"] != "0" || placement != nil {
		return fmt.Errorf("%w: loaded unit definition or containment differs from the installed worker unit (generated Slice=%s OOMScoreAdjust=0); preserve it and resolve before reinstalling", ErrWorkerUnitIdentity, c.workerSlice())
	}
	return nil
}

// ServiceHealth returns a stable process/restart identity, never stdout from
// a service or its environment.
func ServiceHealth(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) (string, error) {
	if command == nil {
		return "", errors.New("service manager unavailable")
	}
	var b []byte
	var err error
	if c.Detection.OS == "linux" {
		b, err = command(ctx, "systemctl", "--user", "show", filepath.Base(c.Service), "--property=ActiveState,SubState,MainPID,NRestarts,Result", "--no-pager")
	} else {
		u := installUnit{path: c.Service, label: "local.mycelium." + c.Role}
		b, err = command(ctx, "launchctl", "print", u.target())
	}
	if err != nil {
		return "", errors.New("service manager unhealthy")
	}
	fields := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		// launchctl prints a service block whose direct children have one tab.
		// Nested resource/coalition states are unrelated to the service state.
		if c.Detection.OS != "linux" && (!strings.HasPrefix(line, "\t") || strings.HasPrefix(line, "\t\t")) {
			continue
		}
		k, v, ok := strings.Cut(strings.TrimSpace(line), "=")
		if ok {
			fields[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	if c.Detection.OS == "linux" {
		pid, _ := strconv.Atoi(fields["MainPID"])
		_, restartsErr := strconv.ParseUint(fields["NRestarts"], 10, 64)
		if fields["ActiveState"] != "active" || fields["SubState"] != "running" || pid <= 0 || restartsErr != nil || fields["Result"] != "success" {
			return "", errors.New("service is stopped, restarting or unhealthy")
		}
		return fields["MainPID"] + "/" + fields["NRestarts"], nil
	}
	pid, _ := strconv.Atoi(fields["pid"])
	_, runsErr := strconv.ParseUint(fields["runs"], 10, 64)
	if fields["state"] != "running" || pid <= 0 || runsErr != nil {
		return "", errors.New("LaunchAgent is not stably running in the GUI login session")
	}
	return fields["pid"] + "/" + fields["runs"], nil
}
