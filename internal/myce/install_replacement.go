package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"mycelium/internal/installation"
)

// preparedHost binds the durable installer to the existing platform and
// queue probes. Saved unit state is sufficient to restore after process loss.
type preparedHost struct {
	request ServiceConfig
	command installation.Command
	retired []string
	slot    *slotReconciliation
	prior   ServiceConfig
	image   installImageProbe
}

func (h preparedHost) platform() installManager {
	return installManager{h.request.Detection.OS, h.command}
}

func (h preparedHost) primary() installUnit {
	return installUnit{path: h.request.Service, label: "local.mycelium." + h.request.Role}
}

func (h preparedHost) Observe(ctx context.Context, _ installation.Service) (installation.ServiceState, error) {
	m := h.platform()
	primary, err := m.inspect(ctx, h.primary())
	if err != nil {
		return installation.ServiceState{}, err
	}
	before := installation.ServiceState{Registration: savedRegistration(primary), Active: primary.active}
	paths, err := h.relatedPaths()
	if err != nil {
		return before, err
	}
	for _, path := range paths {
		state, err := m.inspect(ctx, installUnit{path: path})
		if err != nil {
			return before, err
		}
		before.Related = append(before.Related, installation.UnitState{
			Path: path, Registration: savedRegistration(state), Active: state.active,
		})
	}
	return before, nil
}

func (h preparedHost) relatedPaths() ([]string, error) {
	paths := installUnitPaths(h.request)[1:]
	if h.request.Detection.OS == "darwin" && h.request.Role == "worker" {
		path := filepath.Join(filepath.Dir(h.request.Service), interimKeepAwakeLabel+".plist")
		if _, err := os.Lstat(path); err == nil {
			paths = append(paths, path)
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}

	return paths, nil
}

func savedRegistration(state installUnitState) string {
	if state.loaded {
		return "loaded"
	}
	return state.enabled
}

func savedUnitState(registration string, active bool) installUnitState {
	if registration == "loaded" {
		return installUnitState{loaded: true, active: active}
	}
	return installUnitState{enabled: registration, active: active}
}

func (h preparedHost) CanReplace(ctx context.Context, service installation.Service, before installation.ServiceState) error {
	if service.OS == "linux" {
		if err := validateInstallDropIns(ctx, h.request, h.command, h.retired...); err != nil {
			return err
		}
	}
	return h.checkStop(ctx, before.Active)
}

func (h preparedHost) checkStop(ctx context.Context, active bool) error {
	c := h.request
	if !active || c.Role != "worker" || c.HostID == "" {
		return nil
	}
	if _, err := os.Lstat(filepath.Join(c.State, "fleet-publisher.pub")); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	saved, err := ReadServiceConfig(c.Config)
	if err != nil {
		return err
	}
	if saved.JoiningFile != "" && saved.JoiningFile == c.JoiningFile {
		// The saved pin authenticates a repaired address before it is published.
		saved.Queue = c.Queue
	}
	client, err := fleetClient(saved)
	if err != nil {
		return err
	}
	defer client.HTTP.CloseIdleConnections()
	probe, cancel := SetupTimeout(ctx)
	defer cancel()
	status, err := fleetNoRedirect(client).HostMaintenance(probe, saved.HostID, nil)
	if err != nil {
		return err
	}
	if !status.Quiescent || status.Policy.Mode != "drained" && status.Policy.Mode != "disabled" {
		return errFleetRecoveryNotQuiescent
	}
	return nil
}

func (h preparedHost) prepare(ctx context.Context, before installation.ServiceState, mark func() error) error {
	m := h.platform()
	if h.slot != nil {
		slot, err := readReleaseSlot(h.request.Binary)
		if err != nil || slot.SHA256 != h.slot.Slot.SHA256 || slot.Size != h.slot.Slot.Size {
			return errors.New("fleet_install_changed")
		}
	}
	if h.slot != nil && h.slot.Recovery != nil {
		current, err := preflightInstallSlot(ctx, h.prior, h.command, h.image)
		if err != nil {
			return err
		}
		if !before.Active || current == nil || current.Recovery == nil ||
			*current.Recovery != *h.slot.Recovery || current.Slot != h.slot.Slot {
			return errFleetRecoveryChanged
		}
		identity, err := EnrollmentServiceHealth(ctx, h.prior, h.command)
		if err != nil || identity != current.Recovery.ServiceIdentity {
			return errFleetRecoveryChanged
		}
		if err := mark(); err != nil {
			return err
		}
		if err := m.stop(ctx, h.primary()); err != nil {
			return fmt.Errorf("fleet_restart_failed: %w", err)
		}
	}
	if m.os == "darwin" {
		return nil
	}
	for _, old := range before.Related {
		u := installUnit{path: old.Path}
		if old.Registration == "not-found" || old.Registration == "" {
			continue
		}
		if err := mark(); err != nil {
			return err
		}
		if err := m.activity(ctx, u, false, false); err != nil {
			return err
		}
		if _, err := m.command(ctx, "systemctl", "--user", "disable", u.name()); err != nil {
			return err
		}
	}
	return nil
}

func (h preparedHost) Activate(ctx context.Context, s installation.Service, before installation.ServiceState) error {
	m := h.platform()
	var validate = func(ctx context.Context) error {
		return ValidateWorkerServiceEnvironment(ctx, h.request, RealClock{}, h.command)
	}
	recovered := h.slot != nil && h.slot.Recovery != nil
	if s.OS == "linux" {
		if err := m.reload(ctx, nil); err != nil {
			return err
		}
		if s.Role == "worker" {
			if err := validate(ctx); err != nil {
				return err
			}
		}
		if err := validateInstallDropIns(ctx, h.request, h.command); err != nil {
			return err
		}
		if err := h.checkStop(ctx, before.Active && !recovered); err != nil {
			return err
		}
		unit := filepath.Base(s.Unit)
		if _, err := h.command(ctx, "systemctl", "--user", "enable", "--now", unit); err != nil {
			return err
		}
		if before.Active && !recovered {
			_, err := h.command(ctx, "systemctl", "--user", "restart", unit)
			return err
		}
		return nil
	}
	if err := validate(ctx); err != nil {
		return err
	}
	if before.Registration == "loaded" && !recovered {
		if err := h.checkStop(ctx, before.Active); err != nil {
			return err
		}
		if err := m.stop(ctx, h.primary()); err != nil {
			return err
		}
	}
	if _, err := h.command(ctx, "launchctl", "bootstrap", "gui/"+strconv.Itoa(os.Getuid()), s.Unit); err != nil {
		return err
	}
	if err := m.waitActivity(ctx, h.primary(), true); err != nil {
		return err
	}
	for _, prior := range before.Related {
		if prior.Registration == "loaded" {
			if err := m.stop(ctx, installUnit{path: prior.Path}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (h preparedHost) FenceRestore(ctx context.Context, _ installation.Service, before installation.ServiceState) error {
	m := h.platform()
	u := h.primary()
	state, err := m.inspect(ctx, u)
	if err != nil {
		if guard := h.checkStop(ctx, true); guard != nil {
			return errors.Join(err, guard)
		}
		err = fmt.Errorf("%s manager state unknown: %w", u.name(), err)
		err = errors.Join(err, m.stop(ctx, u))
		for _, prior := range before.Related {
			unit := installUnit{path: prior.Path}
			err = errors.Join(err, fmt.Errorf("%s manager state unknown", unit.name()), m.stop(ctx, unit))
		}
		return err
	}
	if state.active || state.loaded {
		if err := h.checkStop(ctx, state.active); err != nil {
			return err
		}
		if m.os == "darwin" || !before.Active {
			if err := m.recoverOperation(func() error { return m.stop(ctx, u) }); err != nil {
				return fmt.Errorf("fence prior service: %w", err)
			}
		}
	}
	if m.os == "linux" && state.enabled != before.Registration &&
		(state.enabled == "enabled" || state.enabled == "enabled-runtime") {
		return m.registration(ctx, u, installUnitState{enabled: "disabled"})
	}
	return nil
}

func (h preparedHost) Restore(ctx context.Context, _ installation.Service, before installation.ServiceState) (result error) {
	m := h.platform()
	units := []installUnit{h.primary()}
	units[0].state = savedUnitState(before.Registration, before.Active)
	for _, prior := range before.Related {
		units = append(units, installUnit{path: prior.Path, state: savedUnitState(prior.Registration, prior.Active)})
	}
	defer func() {
		if result != nil {
			for _, u := range units {
				result = errors.Join(result, m.stop(ctx, u))
			}
		}
	}()
	if err := m.recoverOperation(func() error { return m.reload(ctx, units) }); err != nil {
		return err
	}
	for _, u := range units {
		if err := m.recoverOperation(func() error { return m.registration(ctx, u, u.state) }); err != nil {
			return err
		}
		if err := m.recoverOperation(func() error { return m.activity(ctx, u, u.state.active, m.os == "linux") }); err != nil {
			return err
		}
	}
	return nil
}

// beginHostInstall prepares artifacts after taking the same lock as fleet
// replacement and uninstall. Readiness checks may keep the transaction open.
type installActivation struct {
	*installation.AppliedInstall
	unlock func()
}

func beginHostInstall(ctx context.Context, request ServiceConfig, executable, token string, command installation.Command) (*installActivation, error) {
	return beginHostInstallWithFiles(ctx, request, executable, token, command, installFiles{})
}

func beginHostInstallWithFiles(ctx context.Context, request ServiceConfig, executable, token string, command installation.Command, files installFiles) (*installActivation, error) {
	if os.Geteuid() == 0 {
		return nil, ErrHostIdentity
	}
	if command == nil {
		return nil, errors.New("service runner unavailable")
	}
	if err := request.ValidateInstall(); err != nil {
		return nil, err
	}
	roots, err := request.StateRoots()
	if err != nil {
		return nil, err
	}
	if err := CheckStateRoots(roots...); err != nil {
		return nil, err
	}
	lock := "install.lock"
	if request.Role == "worker" {
		lock = "fleet-update.lock"
	}
	unlock, err := commandLock(request.State, lock, false)
	if err != nil {
		if request.Role == "worker" {
			return nil, errors.New("fleet_helper_busy")
		}
		return nil, err
	}
	applied, err := prepareLockedHostInstall(ctx, request, executable, token, command, files)
	if err != nil {
		unlock()
		return nil, err
	}
	return &installActivation{applied, unlock}, nil
}

func prepareLockedHostInstall(ctx context.Context, request ServiceConfig, executable, token string, command installation.Command, files installFiles) (*installation.AppliedInstall, error) {
	host := preparedHost{request: request, command: command, image: files.imageProbe}
	if err := installation.RecoverLocked(ctx, request.State, request.installService(), host); err != nil {
		return nil, err
	}
	prepared, err := prepareInstall(ctx, request, executable, token, command, files)
	if err != nil {
		return nil, err
	}
	c := prepared.config
	host.request, host.prior, host.slot = c, prepared.slotConfig, prepared.reconciliation
	host.retired = prepared.retired
	s := c.installService()
	if c.Role == "queue" {
		_, err := os.Lstat(queueOutputDeliverySettings(c.Config))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		s.OutputDeliveryPreviouslySaved = err == nil
	}
	config, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return nil, err
	}
	plan, err := installation.PlanInstall(installation.InstallRequest{
		Service: s, Binary: prepared.executable, Config: config, SettingsOnly: c.SaveSettingsOnly,
	})
	if err != nil {
		return nil, err
	}
	if c.SaveSettingsOnly {
		return installation.BeginLocked(ctx, c.State, plan, host, nil, files.operations())
	}
	if err := EnsureXPUHealthAccess(ctx, c, command); err != nil {
		return nil, err
	}
	storageMode := c.installStorageMode(installStorageWrite, prepared.slotConfig)
	warning, err := prepareInstallStorage(ctx, c, command, storageMode, files.storageFS)
	if err != nil {
		return nil, err
	}
	if err := PrepareStateRoots(prepared.roots...); err != nil {
		return nil, err
	}

	private := []installation.Artifact{}
	add := func(path string, data []byte) {
		private = append(private, installation.Artifact{Path: path, Data: data, Mode: 0600})
	}
	if prepared.reconciliation != nil {
		slot, err := readReleaseSlot(c.Binary)
		if err != nil || slot.SHA256 != prepared.reconciliation.Slot.SHA256 {
			return nil, errors.New("fleet_install_changed")
		}
		data, err := json.Marshal(prepared.reconciliation)
		if err != nil {
			return nil, err
		}
		add(filepath.Join(c.State, "slot-reconciliation.json"), data)
	}
	receipt, err := json.Marshal(installStorageReceipt{Warning: warning})
	if err != nil {
		return nil, err
	}
	add(filepath.Join(c.State, installStorageReceiptFile), receipt)
	if prepared.invitation != nil {
		data, err := json.Marshal(prepared.invitation)
		if err != nil {
			return nil, err
		}
		add(c.JoiningFile, data)
	} else if c.EnvironmentFile == "" && !prepared.existing {
		add(c.Credentials, []byte("MYCE_TOKEN="+strconv.Quote(token)+"\nMYCE_QUEUE="+strconv.Quote(c.Queue)+"\n"))
	}
	if c.Role == "worker" && c.Detection.OS == "linux" {
		if _, err := os.Lstat(c.GPUEnvironmentFile()); errors.Is(err, os.ErrNotExist) {
			add(c.GPUEnvironmentFile(), []byte(gpuRuntimeEnvironment(os.Environ())))
		} else if err != nil {
			return nil, err
		}
	}
	// Publish the slot receipt before touching the incumbent image. Joining
	// authority also precedes its reference in the saved configuration.
	plan.Artifacts = slices.Insert(plan.Artifacts, 0, private...)
	plan.Retired = append(plan.Retired, host.retired...)
	paths, err := host.relatedPaths()
	if err != nil {
		return nil, err
	}
	plan.Retired = append(plan.Retired, paths...)
	plan.RetireAfterActivation = c.Detection.OS == "darwin"
	return installation.BeginLocked(ctx, c.State, plan, host, host.prepare, files.operations())
}

func (files installFiles) operations() installation.FileOperations {
	if files.before == nil && files.rename == nil && files.publication == nil {
		return installation.FileOperations{}
	}
	return installation.FileOperations{
		Publish: func(artifact installation.Artifact) error {
			if files.publication != nil {
				if err := files.publication(artifact.Path, artifact.Data, artifact.Mode, false); err != nil {
					return err
				}
			}
			if err := os.MkdirAll(filepath.Dir(artifact.Path), 0700); err != nil {
				return err
			}
			return writeInstallFile(artifact.Path, artifact.Data, artifact.Mode, files, nil)
		},
		Remove: func(path string) error {
			if files.publication != nil {
				if err := files.publication(path, nil, 0, true); err != nil {
					return err
				}
			}
			if err := files.check("retire", path); err != nil {
				return err
			}
			if err := os.Remove(path); errors.Is(err, os.ErrNotExist) {
				return nil
			} else if err != nil {
				return err
			}
			return syncWorkerDir(filepath.Dir(path))
		},
		Restore: func(artifact installation.Artifact, existed bool) error {
			path := artifact.Path
			if err := files.check("restore", path); err != nil {
				return err
			}
			if existed {
				return writeInstallFile(path, artifact.Data, artifact.Mode, installFiles{
					before: func(step, path string) error { return files.check("restore-"+step, path) },
				}, nil)
			}
			if err := files.check("restore-remove", path); err != nil {
				return err
			}
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			if err := files.check("restore-directory-fsync", path); err != nil {
				return err
			}
			return syncWorkerDir(filepath.Dir(path))
		},
	}
}
