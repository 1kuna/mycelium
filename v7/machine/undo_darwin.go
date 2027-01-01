package machine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"

	"mycelium/v7/localfs"
)

const (
	undoAutoLogin  = "automatic login"
	undoScreenLock = "screen lock"
	undoPassword   = "saved login password"
	undoFreeze     = "restart after a freeze"
	undoNetwork    = "legacy Local Network exemptions"
	updatesKey     = "AutomaticallyInstallMacOSUpdates"
)

var undoCleanup = []string{statusPath, restartPath, daemonPlist, Helper, sudoRule}

type undoValue struct {
	Before   string `json:"before"`
	Applied  string `json:"applied"`
	Previous string `json:"previous_applied,omitempty"`
}

type undoSetting struct {
	key, name string
	read      func() (string, error)
	write     func(string) error
}

// The old helper recorded only inactivity timers and startup power.
func (r *Record) importUndo() {
	if r.Undo != nil {
		return
	}
	r.LegacyUndo = true
	r.Undo = map[string]undoValue{
		undoAutoLogin:  {Applied: r.User},
		undoScreenLock: {Applied: "off"},
		undoPassword:   {}, undoNetwork: {},
	}

	for key, before := range r.IdleBefore {
		r.Undo[key] = undoValue{Before: before, Applied: "0"}
	}

	r.IdleBefore = nil
}

// Convert only the flag the old helper intended to enable. Its original
// record did not describe the other flag separately.
func (r *Record) importStartup(ctx context.Context) error {
	if r.StartupBefore == "" {
		return nil
	}
	caps, err := run(ctx, "/usr/bin/pmset", "-g", "cap")
	if err != nil {
		return err
	}
	target := startupTarget(caps)
	// The old mode gave start-on-connect precedence. A saved start-on-connect
	// mode therefore says nothing about the other flag's original value.
	if r.StartupBefore == "never" || r.StartupBefore == startAfterLoss && target == startOnConnect {
		key := target + ":-c"
		if _, recorded := r.Undo[key]; !recorded {
			r.Undo[key] = undoValue{Before: "0", Applied: "1"}
		}
	}
	r.StartupBefore = ""
	return nil
}

func (m *mac) applySetting(setting undoSetting, applied string) error {
	before, err := setting.read()
	if err != nil || before == applied {
		return err
	}
	return m.changeSetting(setting.key, before, applied, func() error { return setting.write(applied) })
}

func (r *Record) change(key string, value undoValue, save, apply func() error) error {
	old, recorded := r.Undo[key]
	if recorded && old.Applied == value.Applied {
		return apply()
	}
	if recorded && (value.Before == old.Applied || value.Before == old.Previous && old.Previous != "") {
		value.Previous, value.Before = value.Before, old.Before
	}
	r.Undo[key] = value
	if err := save(); err != nil {
		if recorded {
			r.Undo[key] = old
		} else {
			delete(r.Undo, key)
		}
		return err
	}
	if err := apply(); err != nil || value.Previous == "" {
		return err
	}
	r.Undo[key] = undoValue{Before: value.Before, Applied: value.Applied}
	if err := save(); err != nil {
		r.Undo[key] = value
		return err
	}
	return nil
}

func (m *mac) changeSetting(key, before, applied string, apply func() error) error {
	return m.Record.change(key, undoValue{Before: before, Applied: applied}, m.Record.save, apply)
}

func (r *Record) finish(key string, save func() error, apply func(undoValue) error) error {
	value, pending := r.Undo[key]
	if !pending {
		return nil
	}
	if err := apply(value); err != nil {
		return err
	}
	delete(r.Undo, key)
	if err := save(); err != nil {
		r.Undo[key] = value
		return err
	}
	return nil
}

func compareRestore(setting undoSetting, value undoValue, out io.Writer) error {
	current, err := setting.read()
	if err != nil {
		return err
	}
	if current != value.Applied && (value.Previous == "" || current != value.Previous) {
		fmt.Fprintf(out, "Left %s as it is because it no longer has Mycelium's setting.\n", setting.name)
		return nil
	}
	if current == value.Before {
		return nil
	}
	if err := setting.write(value.Before); err != nil {
		return err
	}
	got, err := setting.read()
	if err == nil && got != value.Before {
		return errors.New("macOS did not restore the recorded value")
	}
	return err
}

func writeUpdates(ctx context.Context, value string) error {
	if value == "" {
		return deletePreference(ctx, updates, updatesKey)
	}
	_, err := run(ctx, "/usr/bin/defaults", "write", updates, updatesKey, "-bool", value)
	return err
}

func readFreeze(ctx context.Context) (string, error) {
	out, err := run(ctx, "/usr/sbin/systemsetup", "-getrestartfreeze")
	if err != nil {
		return "", err
	}
	_, value, _ := strings.Cut(out, ":")
	value = strings.ToLower(strings.TrimSpace(value))
	if value != "on" && value != "off" {
		return "", errors.New("macOS did not report whether it restarts after a freeze")
	}
	return value, nil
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
	return m.changeSetting(undoScreenLock, before, "off", func() error {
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
	password, err := savedLogin()
	if err != nil {
		return errors.New("the saved password could not be read")
	}
	return m.screenLock(ctx, before, password)
}

func undoRecordError(err error) error {
	return fmt.Errorf("cannot read the dedication record: %w; keep this Mac off for jobs, turn off automatic login and require a password in System Settings, then restore the dedication record from backup and retry undo", err)
}

func reportMissingUndoRecord(ctx context.Context, out io.Writer) error {
	return missingUndoRecord(func() (string, error) { return readPreference(ctx, loginWindow, "autoLoginUser") }, loginSecret, soundPath, out)
}

func missingUndoRecord(readLogin func() (string, error), password, backup string, out io.Writer) error {
	user, err := readLogin()
	if err != nil {
		return undoRecordError(fmt.Errorf("no dedication record and could not check automatic login: %w", err))
	}
	if user != "" {
		return undoRecordError(errors.New("no dedication record and automatic login is still on"))
	}
	if _, err := os.Lstat(password); err == nil {
		return undoRecordError(errors.New("no dedication record and the saved automatic login password file is still on disk"))
	} else if !errors.Is(err, os.ErrNotExist) {
		return undoRecordError(fmt.Errorf("no dedication record and could not check for the saved automatic login password: %w", err))
	}
	return discardSoundBackup(backup, out)
}

func removeIfPresent(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return localfs.SyncParent(path)
}

func checkUndoOtherWork(ctx context.Context) error {
	if otherWork(ctx) {
		return errors.New("wait until the GitHub Actions job finishes before ending dedication")
	}
	return nil
}

func (m *mac) release(ctx context.Context, stdout io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.Releasing = true
	startupErr := m.importStartup(ctx)
	if err := m.Record.save(); err != nil {
		return err
	}

	if m.LegacyUndo {
		fmt.Fprintln(stdout, "An older setup changed sleep and automatic macOS updates without recording their original values. Set sleep in System Settings > Energy and Lock Screen, and updates in General > Software Update.")
	}
	errs := []error{startupErr}
	finish := func(key string, apply func(undoValue) error) {
		if err := m.Record.finish(key, m.Record.save, apply); err != nil {
			errs = append(errs, fmt.Errorf("restore %s: %w", key, err))
		}
	}
	restore := func(setting undoSetting) {
		finish(setting.key, func(value undoValue) error {
			return compareRestore(setting, value, stdout)
		})
	}

	readLogin := func() (string, error) { return readPreference(ctx, loginWindow, "autoLoginUser") }
	restore(undoSetting{undoAutoLogin, undoAutoLogin, readLogin, func(string) error {
		return deletePreference(ctx, loginWindow, "autoLoginUser")
	}})
	uid, uidErr := run(ctx, "/usr/bin/id", "-u", m.User)
	m.uid = uid
	restore(undoSetting{undoScreenLock, undoScreenLock, func() (string, error) {
		if uidErr != nil {
			return "", uidErr
		}
		return m.screenLockStatus(ctx)
	}, func(before string) error {
		if before == "" {
			return errors.New("the older setup did not record the original screen lock")
		}
		user, err := readLogin()
		if err != nil {
			return err
		}
		if user != "" && user != m.User {
			return errors.New("automatic login belongs to another account")
		}
		return m.restoreScreenLock(ctx, before)
	}})
	_, lockPending := m.Undo[undoScreenLock]
	_, loginPending := m.Undo[undoAutoLogin]
	if lockPending || loginPending {
		if _, err := os.Lstat(loginSecret); err == nil {
			fmt.Fprintln(stdout, "The saved login password is still on disk. If automatic login is still enabled, restarting may sign in automatically.")
		}
		fmt.Fprintln(stdout, "In System Settings, turn off automatic login and restore the screen-lock password requirement, then retry undo before restarting.")
	} else {
		finish(undoPassword, func(undoValue) error {
			user, err := readLogin()
			if err != nil {
				return err
			}
			if user != "" {
				fmt.Fprintln(stdout, "Left the login password file because another automatic login setting is in use.")
				return nil
			}
			return removeIfPresent(loginSecret)
		})
	}

	for _, setting := range m.undoPreferences(ctx, uidErr) {
		restore(setting)
	}
	var pendingAudio bool
	for key := range m.Undo {
		if setting, ok := powerUndoSetting(ctx, key); ok {
			restore(setting)
		} else if uuid, ok := strings.CutPrefix(key, spotlightUndoPrefix); ok {
			finish(key, func(value undoValue) error { return restoreSpotlight(ctx, key, uuid, value, stdout) })
		} else if strings.HasPrefix(key, soundPrefix) {
			pendingAudio = true
		}
	}
	if pendingAudio {
		settings, err := audioSettings(ctx)
		errs = append(errs, err)
		if err == nil {
			for _, setting := range settings {
				restore(setting)
			}
			for key := range m.Undo {
				if strings.HasPrefix(key, soundPrefix) && !slices.ContainsFunc(settings, func(s undoSetting) bool { return s.key == key }) {
					finish(key, func(undoValue) error {
						fmt.Fprintf(stdout, "Audio control %s is unavailable. If it returns, check it in System Settings > Sound.\n", key)
						return nil
					})
				}
			}
		}
	}
	finish(undoNetwork, func(undoValue) error {
		changed, err := removeLegacyNetworkExemptions(ctx, localNetwork)
		if changed {
			fmt.Fprintln(stdout, "Restart to apply the original Local Network privacy settings.")
		}
		return err
	})
	errs = append(errs, discardSoundBackup(soundPath, stdout))
	for _, path := range undoCleanup {
		errs = append(errs, removeIfPresent(path))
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
	fmt.Fprintln(stdout, "Mac dedication ended. Remote Login and Screen Sharing stay on.")
	if m.Host != "" {
		fmt.Fprintf(stdout, "If you put this Mac on hold, lift it with: myce host on %s\n", m.Host)
	}
	return nil
}

func (m *mac) undoPreferences(ctx context.Context, uidErr error) []undoSetting {
	settings := []undoSetting{
		{updatesKey, "automatic macOS updates", func() (string, error) {
			return readPreference(ctx, updates, updatesKey)
		}, func(before string) error { return writeUpdates(ctx, before) }},
		{undoFreeze, undoFreeze, func() (string, error) { return readFreeze(ctx) },
			func(before string) error {
				_, err := run(ctx, "/usr/sbin/systemsetup", "-setrestartfreeze", before)
				return err
			}},
	}
	for _, p := range idlePreferences {
		settings = append(settings, undoSetting{p.key, p.name, func() (string, error) {
			if p.key == workerSaverTime && uidErr != nil {
				return "", uidErr
			}
			return p.read(ctx, m)
		}, func(before string) error { return p.set(ctx, m, before) }})
	}
	return settings
}
