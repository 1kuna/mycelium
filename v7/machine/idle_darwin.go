package machine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os/exec"
	"strconv"
	"strings"
)

const (
	workerSaverTime = "idleTime"
	autoLogoutDelay = "com.apple.autologout.AutoLogOutDelay"
)

type idlePreference struct {
	name, domain, key, valueType string
}

var idlePreferences = []idlePreference{
	{"worker screen saver", "com.apple.screensaver", workerSaverTime, "-int"},
	{"login window screen saver", "/Library/Preferences/com.apple.screensaver", "loginWindowIdleTime", "-int"},
	{"inactivity logout", "/Library/Preferences/.GlobalPreferences", autoLogoutDelay, "-float"},
}

func (p idlePreference) defaults(ctx context.Context, m *mac, action string, values ...string) (string, error) {
	args := append([]string{action, p.domain, p.key}, values...)
	if p.key == workerSaverTime {
		// Read and write the current host's preference in the user's Aqua
		// session. Writing as root targets a different preferences store.
		gui := []string{"asuser", m.uid, "/usr/bin/sudo", "-n", "-H", "-u", m.User, "/usr/bin/defaults", "-currentHost"}
		return run(ctx, "/bin/launchctl", append(gui, args...)...)
	}
	return run(ctx, "/usr/bin/defaults", args...)
}

func (p idlePreference) read(ctx context.Context, m *mac) (string, error) {
	value, err := p.defaults(ctx, m, "read")
	if err != nil && missingIdlePreference(value) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if p.valueType == "-int" {
		if _, err := strconv.ParseInt(value, 10, 64); err == nil {
			return value, nil
		}
	} else if seconds, err := strconv.ParseFloat(value, 64); err == nil && !math.IsNaN(seconds) && !math.IsInf(seconds, 0) {
		return value, nil
	}
	return "", errors.New("expected a numeric inactivity timer")
}

func (p idlePreference) set(ctx context.Context, m *mac, value string) error {
	var err error
	if value == "" {
		_, err = p.defaults(ctx, m, "delete")
	} else {
		_, err = p.defaults(ctx, m, "write", p.valueType, value)
	}
	if err != nil || p.key != workerSaverTime {
		return err
	}
	// Refresh the running session's preferences after the write.
	// launchd restarts this user's agent when it is next needed.
	_, err = run(ctx, "/usr/bin/pkill", "-u", m.uid, "-x", "cfprefsd")
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 {
		return nil // The user's agent was already stopped.
	}
	return err
}

func missingIdlePreference(message string) bool {
	return strings.HasPrefix(message, "Error: Could not find key '") ||
		strings.HasPrefix(message, "Error: Domain '") && strings.HasSuffix(message, "' not found.") ||
		strings.Contains(message, "domain/default pair") && strings.HasSuffix(message, "does not exist")
}

func (p idlePreference) disabled(value string) bool {
	if value == "" {
		// Automatic logout is off by default.
		return p.key == autoLogoutDelay
	}
	seconds, err := strconv.ParseFloat(value, 64)
	return err == nil && seconds == 0
}

type idleChange struct {
	preference idlePreference
	before     string
}

func (m *mac) idleChanges(ctx context.Context) ([]idleChange, error) {
	var changes []idleChange
	var readErrors []error
	for _, p := range idlePreferences {
		value, err := p.read(ctx, m)
		if err != nil {
			readErrors = append(readErrors, fmt.Errorf("%s: %w", p.name, err))
			continue
		}
		if !p.disabled(value) {
			changes = append(changes, idleChange{p, value})
		}
	}
	return changes, errors.Join(readErrors...)
}

func (m *mac) checkIdle(ctx context.Context) error {
	changes, err := m.idleChanges(ctx)
	if err != nil || len(changes) == 0 {
		return err
	}
	return fmt.Errorf("%s is not set to Never", changes[0].preference.name)
}

func (m *mac) repairIdle(ctx context.Context) error {
	changes, readErr := m.idleChanges(ctx)
	if len(changes) == 0 {
		return readErr
	}
	record := m.Record
	record.IdleBefore = rememberIdle(m.IdleBefore, changes)
	// Persist the original values before touching any preference.
	if err := record.save(); err != nil {
		return errors.Join(readErr, err)
	}
	m.Record = record
	writeErrors := []error{readErr}
	for _, change := range changes {
		p := change.preference
		if err := p.set(ctx, m, "0"); err != nil {
			writeErrors = append(writeErrors, fmt.Errorf("%s: %w", p.name, err))
		}
	}
	return errors.Join(writeErrors...)
}

func rememberIdle(saved map[string]string, changes []idleChange) map[string]string {
	before := make(map[string]string)
	maps.Copy(before, saved)
	for _, change := range changes {
		key := change.preference.key
		if _, saved := before[key]; !saved {
			before[key] = change.before
		}
	}
	return before
}

func (m *mac) restoreIdle(ctx context.Context) error {
	var errs []error
	for _, p := range idlePreferences {
		before, changed := m.IdleBefore[p.key]
		if !changed {
			continue
		}
		current, err := p.read(ctx, m)
		if err == nil && current != before {
			err = p.set(ctx, m, before)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", p.name, err))
		}
	}
	return errors.Join(errs...)
}
