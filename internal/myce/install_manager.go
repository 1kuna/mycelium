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

// October host units can survive a binary-only upgrade. Snapshot and retire
// them only when present; a clean host pays no extra manager probe.
var legacyHostUnits = []string{"myce-host-reconcile.timer", "myce-host-reconcile.service"}

func installUnitPaths(c ServiceConfig) []string {
	paths := []string{c.Service}
	if c.Detection.OS == "linux" && c.Role == "worker" {
		for _, name := range legacyHostUnits {
			if path := filepath.Join(filepath.Dir(c.Service), name); fileExists(path) {
				paths = append(paths, path)
			}
		}
	}
	return paths
}

func fileExists(path string) bool { _, err := os.Lstat(path); return err == nil }

// legacyStartDropIns finds the October start-check drop-ins Mycelium wrote
// beside its own units. Install retires them instead of refusing on them.
func legacyStartDropIns(c ServiceConfig) ([]string, error) {
	if c.Detection.OS != "linux" || c.Role != "worker" {
		return nil, nil
	}
	paths, err := filepath.Glob(filepath.Join(filepath.Dir(c.Service), "myce-*.service.d", "*.conf"))
	var legacy []string
	for _, path := range paths {
		if data, readErr := os.ReadFile(path); readErr == nil && bytes.Contains(data, []byte("_host-start-check")) {
			legacy = append(legacy, path)
		}
	}
	return legacy, err
}

// retireLegacyUnits stops, disables and retires the residue through the
// install journal, so a failed install restores it exactly.
func (tx *installTransaction) retireLegacyUnits(ctx context.Context) error {
	if tx.manager.os != "linux" {
		return nil
	}
	for _, u := range tx.units[1:] {
		if err := tx.manager.activity(ctx, u, false, false); err != nil {
			return err
		}
		if u.state.enabled != "not-found" {
			if _, err := tx.manager.command(ctx, "systemctl", "--user", "disable", u.name()); err != nil {
				return err
			}
		}
		if err := tx.retire(u.path); err != nil {
			return err
		}
	}
	for _, path := range tx.legacyDropIns {
		if err := tx.retire(path); err != nil {
			return err
		}
	}
	return nil
}

const interimKeepAwakeLabel = "com.mycelium.keepawake"

func snapshotInstall(ctx context.Context, c ServiceConfig, files installFiles, command func(context.Context, string, ...string) ([]byte, error), extraPaths ...string) (*installTransaction, error) {
	tx := &installTransaction{files: files, manager: installManager{c.Detection.OS, command}, originals: map[string]installedFile{}}
	paths := []string{c.Binary, c.Config, c.Credentials}
	if c.Role == "queue" {
		paths = append(paths, queueOutputDeliverySettings(c.Config))
	}
	paths = append(paths, extraPaths...)
	if c.Detection.OS == "linux" && c.Role == "worker" {
		paths = append(paths, c.GPUEnvironmentFile())
	}
	unitPaths := installUnitPaths(c)
	if c.Detection.OS == "darwin" && c.Role == "worker" {
		interim := filepath.Join(filepath.Dir(c.Service), interimKeepAwakeLabel+".plist")
		// Keep the old definition in the rollback snapshot until the new
		// worker service has started.
		if _, err := os.Lstat(interim); err == nil {
			unitPaths = append(unitPaths, interim)
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	for i, path := range unitPaths {
		u := installUnit{path: path}
		if c.Detection.OS == "darwin" && i == 0 {
			u.label = "local.mycelium." + c.Role
		} // ServiceText fixes the primary label independently of its filename.
		state, err := tx.manager.inspect(ctx, u)
		if err != nil {
			return nil, fmt.Errorf("snapshot %s: %w", u.name(), err)
		}
		u.state = state
		tx.units = append(tx.units, u)
		paths = append(paths, path)
	}
	legacy, err := legacyStartDropIns(c)
	if err != nil {
		return nil, err
	}
	tx.legacyDropIns = legacy
	paths = append(paths, legacy...)
	// Snapshot every possible destination before the first write, including
	// absent files. put cannot introduce a destination outside this snapshot.
	for _, path := range paths {
		if path == "" {
			continue
		}
		if _, ok := tx.originals[path]; ok {
			continue
		}
		f := installedFile{path: path}
		st, err := os.Lstat(path)
		if err == nil {
			if !st.Mode().IsRegular() {
				return nil, errors.New("refusing non-regular installed artifact")
			}
			f.data, err = os.ReadFile(path)
			f.existed, f.mode = true, st.Mode().Perm()
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		tx.originals[path] = f
	}
	return tx, nil
}

// restore is the one recovery path on both platforms: files, manager reload,
// registration, activity, then independent verification of the whole snapshot.
func (tx *installTransaction) restore(ctx context.Context) error {
	// Each command owns a fresh allowance, including systemd's effective
	// lifecycle budgets. A total probe deadline can expire mid-stop and then
	// poison every subsequent recovery operation and final inspection.
	recovery := context.WithoutCancel(ctx)
	if tx.manager.os == "darwin" {
		recovery = context.WithValue(recovery, launchdLifecycleKey{}, true)
	} else {
		// Recovery has no caller cancellation, so a stalled systemd client
		// must not hold it open: bound each lifecycle job by the unit's own timeouts.
		manager := tx.manager
		manager.command = boundRecoveryLifecycle(manager.command)
		defer func(previous installManager) { tx.manager = previous }(tx.manager)
		tx.manager = manager
	}
	result := tx.restoreFiles()
	reloadErr := tx.recoverManagerOperation(func() error { return tx.manager.reload(recovery, tx.units) })
	result = errors.Join(result, reloadErr)

	for _, u := range tx.units {
		if err := tx.recoverManagerOperation(func() error { return tx.manager.registration(recovery, u, u.state) }); err != nil {
			result = errors.Join(result, fmt.Errorf("%s registration: %w", u.name(), err))
		}
	}
	for _, u := range tx.units {
		if err := tx.recoverManagerOperation(func() error {
			// Darwin reload already removed the cached job, so bootstrap uses
			// restored bytes. Avoid restarting an activation that an interrupted
			// kickstart may already have completed.
			return tx.manager.activity(recovery, u, result == nil && u.state.active, tx.manager.os != "darwin")
		}); err != nil {
			result = errors.Join(result, fmt.Errorf("%s activity: %w", u.name(), err))
		}
	}
	differences := tx.differences(recovery)
	if result == nil && len(differences) == 0 {
		return nil
	}
	// A failed recovery never opens admission or leaves an attempted activation
	// running on uncertain artifacts. Queue policy controls admission independently.
	for _, u := range tx.units {
		if err := tx.manager.stop(recovery, u); err != nil {
			result = errors.Join(result, fmt.Errorf("%s keep stopped: %w", u.name(), err))
		}
	}

	differences = tx.differences(recovery)
	detail := "none (recovery operation failed)"
	if len(differences) > 0 {
		detail = strings.Join(differences, "; ")
	}
	return fmt.Errorf("install rollback incomplete; affected services requested stopped; snapshot differences: %s: %w", detail, errors.Join(result, errors.New("snapshot restoration failed")))
}

// An interrupted launchctl client leaves the manager outcome unknown. Re-enter
// the operation through its state inspection before deciding recovery failed:
// reload checks loaded state, registration checks the label, activity checks PID.
// A second interruption is an unresolved manager failure, not a reason to spin
// or to claim the old service is active.
func (tx *installTransaction) recoverManagerOperation(operation func() error) error {
	err := operation()
	if tx.manager.os == "darwin" && (installExit(err, -1) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		if retryErr := operation(); retryErr != nil {
			return errors.Join(err, retryErr)
		}
		return nil
	}
	return err
}

func (tx *installTransaction) differences(ctx context.Context) []string {
	var differences []string
	for _, u := range tx.units {
		fields := []string{}
		if !tx.fileMatches(u.path) {
			fields = append(fields, "file")
		}
		state, err := tx.manager.inspect(ctx, u)
		if err != nil {
			fields = append(fields, "manager state unknown")
		} else {
			if state.enabled != u.state.enabled {
				fields = append(fields, "enabled")
			}
			if state.loaded != u.state.loaded {
				fields = append(fields, "loaded")
			}
			if state.active != u.state.active {
				fields = append(fields, "active")
			}
		}
		if len(fields) > 0 {
			differences = append(differences, u.name()+": "+strings.Join(fields, ","))
		}
	}
	// Binary/config/credential restoration is also checked, with sanitized names.
	for _, p := range tx.published {
		isUnit := false
		for _, u := range tx.units {
			isUnit = isUnit || u.path == p.path
		}
		if !isUnit && !tx.fileMatches(p.path) {
			differences = append(differences, filepath.Base(p.path)+": file")
		}
	}
	return differences
}
func (tx *installTransaction) fileMatches(path string) bool {
	want := tx.originals[path]
	st, err := os.Lstat(path)
	if !want.existed {
		return errors.Is(err, os.ErrNotExist)
	}
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm() != want.mode {
		return false
	}
	data, err := os.ReadFile(path)
	return err == nil && bytes.Equal(data, want.data)
}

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

func (tx *installTransaction) retireInterimKeepAwake(ctx context.Context) error {
	for _, u := range tx.units[1:] {
		if u.state.loaded {
			if err := tx.manager.stop(ctx, u); err != nil {
				return err
			}
		}
		if err := tx.retire(u.path); err != nil {
			return err
		}
	}
	return nil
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
