package machine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/localfs"
)

const (
	undoAutoLogin  = "automatic login"
	undoScreenLock = "screen lock"
	undoPassword   = "saved login password"
	undoStartup    = "startup after power loss"
	undoSound      = "sound"
	undoNetwork    = "legacy Local Network exemptions"
	updatesKey     = "AutomaticallyInstallMacOSUpdates"
)

var undoCleanup = []string{statusPath, restartPath, daemonPlist, Helper, sudoRule}

// importUndo translates the old records once. Old releases did not record
// per-volume Spotlight settings, so their global setting cannot be restored.
func (r *Record) importUndo() {
	if r.Undo != nil {
		return
	}
	r.Undo = map[string]string{
		undoAutoLogin: "", undoScreenLock: "immediate", undoPassword: "",
		undoNetwork: "", undoSound: "",
	}
	for _, key := range []string{"sleep", "displaysleep", updatesKey} {
		if before, ok := r.SettingsBefore[key]; ok {
			r.Undo[key] = before
		}
	}
	for key, before := range r.IdleBefore {
		r.Undo[key] = before
	}
	if r.StartupBefore != "" {
		r.Undo[undoStartup] = r.StartupBefore
	}
	if r.Releasing {
		for _, path := range undoCleanup {
			r.Undo[filepath.Base(path)] = ""
		}
	}
	r.StartupBefore, r.IdleBefore, r.SettingsBefore = "", nil, nil
}

func (r *Record) change(key, before string, save func() error, apply func() error) error {
	if _, recorded := r.Undo[key]; !recorded {
		r.Undo[key] = before
		if err := save(); err != nil {
			delete(r.Undo, key)
			return err
		}
	}
	return apply()
}

func (m *mac) changeSetting(key, before string, apply func() error) error {
	return m.Record.change(key, before, func() error { return m.Record.save() }, apply)
}

func (r *Record) restore(key string, save func() error, apply func(string) error) error {
	before, pending := r.Undo[key]
	if !pending {
		return nil
	}
	if err := apply(before); err != nil {
		return err
	}
	delete(r.Undo, key)
	if err := save(); err != nil {
		r.Undo[key] = before
		return err
	}
	return nil
}

func readPreference(ctx context.Context, domain, key string) (string, error) {
	out, err := run(ctx, "/usr/bin/defaults", "read", domain, key)
	if err != nil && missingIdlePreference(out) {
		return "", nil
	}
	return out, err
}

func parseScreenLockStatus(output string) (string, error) {
	for _, marker := range []string{"screenLock is ", "screenLock delay is ", "screenLock is set to "} {
		_, rest, found := strings.Cut(output, marker)
		fields := strings.Fields(rest)
		if !found || len(fields) == 0 {
			continue
		}
		value := fields[0]
		if value == "0" {
			return "immediate", nil
		}
		if value == "immediate" || value == "off" {
			return value, nil
		}
		if _, err := strconv.ParseUint(value, 10, 32); err == nil {
			return value, nil
		}
	}
	return "", errors.New("macOS did not report the screen lock setting")
}

func (m *mac) screenLockStatus(ctx context.Context) (string, error) {
	out, err := run(ctx, "/bin/launchctl", "asuser", m.uid, "/usr/bin/sudo", "-n", "-u", m.User,
		"/usr/sbin/sysadminctl", "-screenLock", "status")
	if err != nil {
		return "", err
	}
	return parseScreenLockStatus(out)
}

func (m *mac) keepScreenUnlocked(ctx context.Context, password string) error {
	before, err := m.screenLockStatus(ctx)
	if err != nil {
		return err
	}
	if before == "off" {
		return m.screenLock(ctx, "off", password)
	}
	return m.changeSetting(undoScreenLock, before, func() error {
		return m.setScreenLock(ctx, "off", password)
	})
}

func (m *mac) setScreenLock(ctx context.Context, setting, password string) error {
	if err := m.screenLock(ctx, setting, password); err != nil {
		return err
	}
	got, err := m.screenLockStatus(ctx)
	if err == nil && got != setting {
		err = errors.New("macOS did not apply the requested screen lock setting")
	}
	return err
}

func (m *mac) restoreScreenLock(ctx context.Context, before string) error {
	current, err := m.screenLockStatus(ctx)
	if err != nil || current == before {
		return err
	}
	password, err := savedLogin()
	if err != nil {
		return errors.New("restore the screen lock in System Settings, then retry myce dedicate --undo")
	}
	return m.setScreenLock(ctx, before, password)
}

func (m *mac) requireDrained(ctx context.Context) error {
	if otherWork(ctx) {
		return errors.New("wait until the GitHub Actions job finishes before ending dedication")
	}
	if m.Host == "" {
		if err := m.readInstalledHost(); errors.Is(err, os.ErrNotExist) {
			return nil
		} else if err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	st, err := m.lending(ctx, "status")
	if err != nil {
		return err
	}
	if st.Off == "" || !st.Quiescent {
		return errors.New("turn this Mac off and wait for its jobs: myce host off --wait --reason \"Ending dedication\" " + m.Host)
	}
	return nil
}

func removeIfPresent(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return localfs.SyncParent(path)
}

func (m *mac) release(ctx context.Context, stdout io.Writer) error {
	if err := m.requireDrained(ctx); err != nil {
		return err
	}
	if err := stopHelper(ctx); err != nil {
		return err
	}
	current, err := load(ctx)
	if err != nil {
		return err
	}
	m.Record = current.Record
	if err := m.requireDrained(ctx); err != nil {
		return err
	}
	if !m.Releasing {
		for _, path := range undoCleanup {
			m.Undo[filepath.Base(path)] = ""
		}
		m.Releasing = true
	}
	if err := m.Record.save(); err != nil {
		return err
	}

	var errs []error
	restore := func(key string, apply func(string) error) {
		if err := m.Record.restore(key, func() error { return m.Record.save() }, apply); err != nil {
			errs = append(errs, fmt.Errorf("restore %s: %w", key, err))
		}
	}
	restore(undoAutoLogin, func(string) error {
		if err := deletePreference(ctx, loginWindow, "autoLoginUser"); err != nil {
			return err
		}
		got, err := readPreference(ctx, loginWindow, "autoLoginUser")
		if err == nil && got != "" {
			err = errors.New("macOS still reports an automatic login user")
		}
		return err
	})
	var uidErr error
	m.uid, uidErr = run(ctx, "/usr/bin/id", "-u", m.User)
	restore(undoScreenLock, func(before string) error {
		if uidErr != nil {
			return uidErr
		}
		return m.restoreScreenLock(ctx, before)
	})
	// The automatic login password is the only copy. Keep it until screen
	// lock restoration is durably recorded so power loss cannot strand undo.
	if _, pending := m.Undo[undoScreenLock]; !pending {
		restore(undoPassword, func(string) error { return removeIfPresent(loginSecret) })
	}
	restore(undoStartup, func(before string) error { return restoreStartupPower(ctx, before) })
	for _, p := range idlePreferences {
		restore(p.key, func(before string) error {
			if p.key == workerSaverTime && uidErr != nil {
				return uidErr
			}
			current, err := p.read(ctx, m)
			if err != nil || current == before {
				return err
			}
			if err := p.set(ctx, m, before); err != nil {
				return err
			}
			got, err := p.read(ctx, m)
			if err == nil && got != before {
				err = fmt.Errorf("macOS did not restore %s to %q", p.name, before)
			}
			return err
		})
	}
	restore(updatesKey, func(before string) error {
		var err error
		if before == "" {
			err = deletePreference(ctx, updates, updatesKey)
		} else {
			_, err = run(ctx, "/usr/bin/defaults", "write", updates, updatesKey, "-bool", before)
		}
		if err != nil {
			return err
		}
		got, err := readPreference(ctx, updates, updatesKey)
		if err == nil && got != before {
			err = errors.New("macOS did not restore the automatic update setting")
		}
		return err
	})
	for _, key := range []string{"sleep", "displaysleep", "womp"} {
		restore(key, func(before string) error {
			if err := (powerSetting{key, before}).apply(ctx); err != nil {
				return err
			}
			values, err := readPower(ctx)
			if err == nil && values[key] != before {
				err = fmt.Errorf("macOS did not restore %s to %s", key, before)
			}
			return err
		})
	}
	restore("restart after a freeze", func(before string) error {
		if _, err := run(ctx, "/usr/sbin/systemsetup", "-setrestartfreeze", before); err != nil {
			return err
		}
		return wantSuffix(ctx, "Off", "/usr/sbin/systemsetup", "-getrestartfreeze")
	})
	for key := range m.Undo {
		if uuid, ok := strings.CutPrefix(key, spotlightUndoPrefix); ok {
			restore(key, func(before string) error { return setSpotlight(ctx, uuid, before) })
		}
	}
	restore(undoNetwork, func(string) error {
		changed, err := removeLegacyNetworkExemptions(ctx, localNetwork)
		if changed {
			fmt.Fprintln(stdout, "Restart to apply the original Local Network privacy settings.")
		}
		return err
	})
	restore(undoSound, func(before string) error { return restoreSound(ctx, before) })
	for _, path := range undoCleanup {
		restore(filepath.Base(path), func(string) error { return removeIfPresent(path) })
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if len(m.Undo) != 0 {
		return errors.New("the Mac still has settings to restore")
	}
	if err := removeIfPresent(recordPath); err != nil {
		return err
	}
	fmt.Fprintln(stdout, "Automatic login is off. Remote Login and Screen Sharing stay on.")
	if m.Host != "" {
		fmt.Fprintln(stdout, "To take work again, run: myce host on "+m.Host)
	}
	return nil
}
