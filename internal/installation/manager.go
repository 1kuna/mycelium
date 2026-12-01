package installation

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type Command func(ctx context.Context, name string, args ...string) ([]byte, error)

// UserManager operates on a single systemd user unit or launchd user agent.
// CheckStop proves that changing an existing worker is safe under queue policy.
type UserManager struct {
	Command      Command
	UID          int
	CheckDropIns func(context.Context) error
	CheckStop    func(context.Context, Service) error
	Wait         func(context.Context) error
}

func (m UserManager) Observe(ctx context.Context, service Service) (ServiceState, error) {
	var state ServiceState
	if m.Command == nil {
		return state, errors.New("service manager unavailable")
	}
	if service.OS == "linux" {
		name := filepath.Base(service.Unit)
		data, err := m.Command(ctx, "systemctl", "--user", "show", name, "--property=UnitFileState", "--value")
		if err != nil {
			return state, err
		}
		state.Registration = strings.TrimSpace(string(data))
		switch state.Registration {
		case "":
			state.Registration = "not-found"
		case "not-found", "enabled", "enabled-runtime", "disabled", "static", "indirect":
		default:
			return state, errors.New("service registration cannot be restored safely")
		}
		_, err = m.Command(ctx, "systemctl", "--user", "is-active", "--quiet", name)
		if err != nil && !exitIs(err, 3) && !exitIs(err, 4) {
			return state, err
		}
		state.Active = err == nil
		return state, nil
	}
	data, err := m.Command(ctx, "launchctl", "print", m.target(service))
	if exitIs(err, 113) {
		return ServiceState{Registration: "not-found"}, nil
	}
	if err != nil {
		return state, err
	}
	state.Registration = "loaded"
	depth := 0
	for _, line := range strings.Split(string(data), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), " = ")
		if depth <= 1 && ok && key == "state" && value == "running" {
			state.Active = true
		}
		if depth <= 1 && ok && key == "pid" {
			pid, _ := strconv.Atoi(value)
			state.Active = state.Active || pid > 0
		}
		if strings.HasSuffix(line, "{") {
			depth++
		}
		if strings.TrimSpace(line) == "}" {
			depth--
		}
	}
	return state, nil
}

func (m UserManager) CanReplace(ctx context.Context, service Service, before ServiceState) error {
	if err := m.checkDropIns(ctx, service); err != nil {
		return err
	}
	return m.canStop(ctx, service, before)
}

func (m UserManager) checkDropIns(ctx context.Context, service Service) error {
	if service.OS != "linux" {
		return nil
	}
	if m.CheckDropIns == nil {
		return errors.New("systemd activation requires an effective definition check")
	}
	return m.CheckDropIns(ctx)
}

func (m UserManager) canStop(ctx context.Context, service Service, before ServiceState) error {
	if !before.Active || service.Role == "queue" {
		return nil
	}
	if m.CheckStop == nil {
		return errors.New("an active worker requires custody clearance before replacement")
	}
	return m.CheckStop(ctx, service)
}

func (m UserManager) Activate(ctx context.Context, service Service, before ServiceState) error {
	if err := m.canStop(ctx, service, before); err != nil {
		return err
	}
	if service.OS == "linux" {
		if _, err := m.Command(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
			return err
		}
		if err := m.checkDropIns(ctx, service); err != nil {
			return err
		}
		unit := filepath.Base(service.Unit)
		if _, err := m.Command(ctx, "systemctl", "--user", "enable", "--now", unit); err != nil {
			return err
		}
		if before.Active {
			_, err := m.Command(ctx, "systemctl", "--user", "restart", unit)
			return err
		}
		return nil
	}
	if before.Registration == "loaded" {
		if err := m.unload(ctx, service); err != nil {
			return err
		}
	}
	return m.bootstrap(ctx, service, true)
}

func (m UserManager) FenceRestore(ctx context.Context, service Service, previous ServiceState) error {
	current, err := m.Observe(ctx, service)
	if err != nil {
		return err
	}
	if err = m.canStop(ctx, service, current); err != nil {
		return err
	}
	if service.OS == "darwin" && current.Registration == "loaded" {
		return m.unload(ctx, service)
	}
	if service.OS == "linux" {
		unit := filepath.Base(service.Unit)
		if current.Active {
			if _, err := m.Command(ctx, "systemctl", "--user", "stop", unit); err != nil {
				return err
			}
		}
		if previous.Registration != current.Registration {
			switch current.Registration {
			case "enabled":
				_, err = m.Command(ctx, "systemctl", "--user", "disable", unit)
			case "enabled-runtime":
				_, err = m.Command(ctx, "systemctl", "--user", "disable", "--runtime", unit)
			}
		}
	}
	return err
}

func (m UserManager) Restore(ctx context.Context, service Service, before ServiceState) error {
	if service.OS == "darwin" {
		if before.Registration != "loaded" {
			return nil
		}
		return m.bootstrap(ctx, service, before.Active)
	}
	unit := filepath.Base(service.Unit)
	if _, err := m.Command(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
		return err
	}
	switch before.Registration {
	case "enabled":
		if _, err := m.Command(ctx, "systemctl", "--user", "enable", unit); err != nil {
			return err
		}
	case "enabled-runtime":
		if _, err := m.Command(ctx, "systemctl", "--user", "enable", "--runtime", unit); err != nil {
			return err
		}
	case "disabled":
		if _, err := m.Command(ctx, "systemctl", "--user", "disable", unit); err != nil {
			return err
		}
	}
	if before.Active {
		_, err := m.Command(ctx, "systemctl", "--user", "restart", unit)
		return err
	}
	return nil
}

func (m UserManager) domain() string {
	uid := m.UID
	if uid == 0 {
		uid = os.Getuid()
	}
	return "gui/" + strconv.Itoa(uid)
}

func (m UserManager) target(service Service) string {
	return m.domain() + "/local.mycelium." + service.Role
}

func (m UserManager) unload(ctx context.Context, service Service) error {
	if _, err := m.Command(ctx, "launchctl", "bootout", m.target(service)); err != nil && !exitIs(err, 113) {
		return err
	}
	return m.waitFor(ctx, service, func(s ServiceState) bool { return s.Registration == "not-found" })
}

func (m UserManager) bootstrap(ctx context.Context, service Service, active bool) error {
	if _, err := m.Command(ctx, "launchctl", "bootstrap", m.domain(), service.Unit); err != nil {
		return err
	}
	if !active {
		_, err := m.Command(ctx, "launchctl", "kill", "SIGTERM", m.target(service))
		return err
	}
	return m.waitFor(ctx, service, func(s ServiceState) bool { return s.Active })
}

func (m UserManager) waitFor(ctx context.Context, service Service, ready func(ServiceState) bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		state, err := m.Observe(ctx, service)
		if err != nil || ready(state) {
			return err
		}
		if m.Wait == nil {
			return errors.New("service manager did not reach the requested state")
		}
		if err := m.Wait(ctx); err != nil {
			return err
		}
	}
}

func exitIs(err error, code int) bool {
	var status interface{ ExitCode() int }
	return errors.As(err, &status) && status.ExitCode() == code
}
