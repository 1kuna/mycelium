package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// SetupOptions is one local install or uninstall request. Values holds only
// the facts install can't measure; Explicit names the ones supplied.
type SetupOptions struct {
	Action, Role, Config, Instance, InstalledReleaseManifest string
	DryRun, UninstallNow                                     bool
	Values                                                   ServiceConfig
	Explicit                                                 map[string]bool
}

const LegacyWorkerSettingsNotice = "Mycelium: loaded legacy worker settings; newly generated services read machine settings from saved config."

// InstallConfigPath is where an installation of this role keeps its config.
func InstallConfigPath(home, role, config, instance string) (string, error) {
	if config != "" {
		return filepath.Abs(config)
	}
	directory := role
	if instance != "" {
		directory = "worker-" + instance
	}
	return filepath.Join(home, ".local", "share", "mycelium", directory, "config.json"), nil
}

// RunUninstall leaves the fleet and moves one installation to recoverable Trash.
func RunUninstall(ctx context.Context, options SetupOptions, probe MachineProbe, home string, out io.Writer) error {
	path, err := InstallConfigPath(home, "worker", options.Config, "")
	if err != nil {
		return err
	}
	c, err := ReadServiceConfig(path)
	if err != nil {
		return err
	}
	if c.Role == "worker" {
		fmt.Fprintln(out, "Uninstall worker: wait for work to release, stop the service, retire the worker and remove its installed credential.")
	} else if options.UninstallNow {
		return errors.New("--now applies only to worker uninstall")
	}
	fmt.Fprintf(out, "Move %s and %s to recoverable Trash.\n", c.Service, filepath.Dir(c.Config))
	return Uninstall(ctx, c, options.DryRun, options.UninstallNow, probe.Command)
}

// RunSetup installs or upgrades this machine's service in one transaction.
// A fresh install measures hardware, chassis, storage and credentials; an
// existing one keeps its saved settings. Explicit values are facts install
// can't measure.
func RunSetup(signals context.Context, options SetupOptions, probe MachineProbe, home string, lookup func(string) (WorkerAccount, error), install SetupInstaller, setupTimeout func(context.Context) (context.Context, context.CancelFunc), out, notice io.Writer) error {
	ctx, cancel := setupTimeout(signals)
	defer cancel()
	role, values, explicit := options.Role, options.Values, options.Explicit
	configPath, err := InstallConfigPath(home, role, options.Config, options.Instance)
	if err != nil {
		return err
	}
	var installed *ServiceConfig
	if old, err := ReadServiceConfig(configPath); err == nil {
		if old.Role != role || old.Config != configPath || old.Detection.OS != probe.OS || old.Detection.Arch != probe.Arch {
			return errors.New("installed role, config and platform identity cannot change")
		}
		if old.LegacyWorkerOptions {
			fmt.Fprintln(notice, LegacyWorkerSettingsNotice)
			old.LegacyWorkerOptions = false
		}
		installed = &old
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	} else if options.Config != "" {
		return errors.New("--config must select an existing installation")
	}
	if options.InstalledReleaseManifest != "" && installed == nil {
		return errors.New("--installed-release-manifest requires an existing worker")
	}
	var c ServiceConfig
	if installed != nil {
		c = installed.MigrateUnifiedMemoryReserve()
	} else if c, err = planFreshInstall(ctx, options, probe, home, lookup); err != nil {
		return err
	}
	for _, p := range []*string{&values.NAS, &values.ModelCatalog, &values.EnvironmentCatalog, &values.SharedAuthorityPasswordFile, &values.FileStore, &values.Checkpoints, &values.DB} {
		if *p != "" {
			if *p, err = filepath.Abs(*p); err != nil {
				return err
			}
		}
	}
	if explicit["nas"] {
		c.NAS = values.NAS
		if installed == nil {
			c.Checkpoints, c.ModelRoot, c.EnvironmentRoot = nasLayout(c.NAS)
		}
	}
	for name, apply := range map[string]func(){
		"queue": func() { c.Queue = values.Queue }, "listen": func() { c.Listen = values.Listen },
		"device": func() { c.Device = values.Device }, "name": func() { c.Name = values.Name },
		"host-id": func() { c.HostID = values.HostID }, "enrollment": func() { c.Enrollment = values.Enrollment },
		"reserve-host-memory-gb":         func() { c.ReserveHostMemoryGB = values.ReserveHostMemoryGB },
		"native-read-root":               func() { c.NativeReadRoots = values.NativeReadRoots },
		"native-exec-root":               func() { c.NativeExecuteRoots = values.NativeExecuteRoots },
		"shared-authority":               func() { c.SharedAuthority = values.SharedAuthority },
		"shared-authority-password-file": func() { c.SharedAuthorityPasswordFile = values.SharedAuthorityPasswordFile },
		"file-store":                     func() { c.FileStore = values.FileStore },
		"checkpoints":                    func() { c.Checkpoints = values.Checkpoints },
		"db":                             func() { c.DB = values.DB },
		"file-store-bytes":               func() { c.FileStoreBytes = values.FileStoreBytes },
		"file-store-production-reserve":  func() { c.FileStoreProductionReserve = values.FileStoreProductionReserve },
		"model-config":                   func() { c.ModelCatalog = values.ModelCatalog },
		"environment-config": func() {
			c.EnvironmentCatalog = values.EnvironmentCatalog
			if installed == nil && c.EnvironmentCatalog != "" {
				c.EnvironmentRoot = filepath.Dir(c.EnvironmentCatalog) // Inputs resolve beside the catalog.
			}
		},
	} {
		if explicit[name] {
			apply()
		}
	}
	if secrets := filepath.Join(home, ".config", "myce", "secrets"); role == "worker" && c.SecretRoot == "" && fileExists(secrets) {
		c.SecretRoot = secrets // Named secrets for jobs live in this conventional folder.
	}
	if role == "worker" && c.Detection.Platform != "fake" && (installed == nil || c.Enrollment) {
		// Saved selectors and per-device budgets stay; the components are measured.
		found, err := PreflightHardware(ctx, c, probe)
		if err != nil {
			return err
		}
		c = ApplyHardwarePreflight(c, found)
	}
	c = c.MigrateUnifiedMemoryReserve()
	if err := ResolveEnvironmentCacheSizing(&c, false); err != nil {
		return err
	}
	if err := CheckMachineInstallGate(c); err != nil {
		return err
	}
	if err := c.ValidateInstallPolicies(); err != nil {
		return err
	}
	preservesWorkerStorage := installed != nil && c.PreservesWorkerStorage(*installed)
	if role == "worker" && c.Detection.Platform != "fake" && c.NAS != "" && !preservesWorkerStorage {
		var identity NASIdentity
		if c.JoiningFile != "" {
			invitation, err := ReadInvitation(c.JoiningFile)
			if err != nil {
				return err
			}
			identity = invitation.NASIdentity
		}
		discover := installed == nil && !explicit["nas"]
		resolved, err := ResolveOnboardingStorage(ctx, c, discover, probe.Command, identity)
		var missing *PreflightError
		switch {
		case err == nil:
			c = resolved
			c.RequireMountedNAS = true
		case discover && errors.As(err, &missing) && (missing.Code == "nas_not_configured" || missing.Code == "nas_identity_not_found"):
			// A worker without a NAS takes regular jobs through the queue's file store.
			c.NAS, c.Checkpoints, c.ModelRoot, c.EnvironmentRoot, c.RequireMountedNAS = "", "", "", "", false
		default:
			return err
		}
	}
	if role == "worker" && !preservesWorkerStorage {
		if err := ValidateOnboardingModelSelection(ctx, c, probe.Command); err != nil {
			return err
		}
	}
	if err := c.ValidateInstall(); err != nil {
		return err
	}
	if installed != nil {
		if err := ValidateInstallIdentity(*installed, c); err != nil {
			return err
		}
	}
	c.InstalledReleaseManifest = options.InstalledReleaseManifest
	d := c.Detection
	display := c
	display.Queue = queueDisplayURL(c.Queue)
	fmt.Fprintf(out, "%s %s/%s: platform=%s memory=%s\nQueue: %s\nNAS: %s\nConfig: %s\nBoot service: %s\nCommand: myce %s\n",
		role, d.OS, d.Arch, d.Platform, d.MemoryMode, display.Queue, c.NAS, c.Config, c.Service, strings.Join(display.Args(), " "))
	if d.OS == "linux" && role == "queue" && probe.Command != nil {
		if b, err := probe.Command(ctx, "loginctl", "show-user", fmt.Sprint(os.Getuid()), "--property=Linger", "--value"); err == nil && strings.TrimSpace(string(b)) == "no" {
			fmt.Fprintf(out, "Starts at login; for boot without login, an administrator must run loginctl enable-linger %d.\n", os.Getuid())
		}
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	if role == "worker" && c.Detection.Platform != "fake" {
		if _, err = PreflightOnboardingServiceSession(ctx, c, probe.Command); err != nil {
			return err
		}
	}
	token := os.Getenv("MYCE_TOKEN")
	if c.storageWarning, err = previewInstall(ctx, c, executable, token, probe.Command); err != nil {
		return err
	}
	if options.DryRun {
		fmt.Fprintln(out, "Dry run: read-only checks passed. Install creates directories, probes storage, sets up the service session and GPU access, then publishes and starts the service.")
		fmt.Fprint(out, display.ServiceText())
		return nil
	}
	if err = install(ctx, c, executable, token, probe.Command); err != nil {
		return err
	}
	if role == "worker" {
		statusCtx, cancelStatus := setupTimeout(signals)
		defer cancelStatus()
		if report, err := PreflightOnboardingServiceSession(statusCtx, c, probe.Command); err == nil && c.Detection.Platform != "fake" {
			fmt.Fprintln(out, report.String())
		}
		fmt.Fprintln(out, WorkerMemoryDelegationStatus(statusCtx, c, probe.Command))
	}
	fmt.Fprintln(out, "Installed. myce status reports this machine's health.")
	return nil
}

// planFreshInstall measures what a new installation needs.
func planFreshInstall(ctx context.Context, options SetupOptions, probe MachineProbe, home string, lookup func(string) (WorkerAccount, error)) (ServiceConfig, error) {
	role, values, explicit := options.Role, options.Values, options.Explicit
	d := Detection{OS: probe.OS, Arch: probe.Arch}
	var hardware *HardwarePreflight
	var account WorkerAccount
	if role == "worker" {
		measure := ServiceConfig{Device: values.Device}
		if explicit["memory-gb"] {
			// A card that can't report its memory needs its size stated.
			physical, err := probe.Accelerators(ctx)
			if len(physical) == 0 {
				return ServiceConfig{}, errors.Join(errors.New("--memory-gb needs a detected GPU"), err)
			}
			measure.Detection = Detection{Platform: physical[0].Platform, MemoryMode: "fixed", MemoryGB: values.Detection.MemoryGB}
		}
		found, err := PreflightHardware(ctx, measure, probe)
		if err != nil {
			return ServiceConfig{}, err
		}
		d, hardware = found.Detection, &found
		if a, err := lookup(""); err == nil {
			account = a
		}
	}
	nas := "/mnt/nas"
	if probe.OS == "darwin" {
		nas = "/Volumes/NAS"
	}
	name, _ := os.Hostname()
	queue := os.Getenv("MYCE_QUEUE")
	if queue == "" {
		queue = "http://127.0.0.1:7331"
	}
	c, err := PlanInstall(role, home, "", nas, queue, name, d, account)
	if err != nil {
		return c, fmt.Errorf("usage: %w", err)
	}
	if hardware != nil {
		c = ApplyHardwarePreflight(c, *hardware)
	}
	if options.Instance != "" {
		c.Name += "-" + options.Instance
		if err = c.WorkerInstance(options.Instance); err != nil {
			return c, err
		}
	}
	c.RequireMountedNAS = probe.OS == "linux"
	// A private fleet credential file, when present, is the credential source.
	if env := filepath.Join(home, ".config", "myce", "fleet.env"); fileExists(env) {
		c.EnvironmentFile = env
		if _, address, err := ReadFleetEnvironment(env); err == nil {
			c.Queue = address
		}
	}
	if role == "worker" {
		kindCtx, cancel := SetupTimeout(ctx)
		c.Laptop = probe.IsLaptop(kindCtx)
		cancel()
		c.DailyUse, c.Desktop = c.Laptop, !c.Laptop
	}
	if path := os.Getenv("PATH"); path != "" {
		c.Path = path
	}
	if explicit["joining-file"] {
		// Enrollment redeemed this authority; it also locates the queue.
		i, err := ReadInvitation(values.JoiningFile)
		if err != nil {
			return c, err
		}
		address := ""
		if explicit["queue"] {
			address = values.Queue
		}
		client, err := ResolveJoining(ctx, i, address, MDNSDiscovery{})
		if err != nil {
			return c, err
		}
		client.HTTP.CloseIdleConnections()
		c.Queue, c.JoiningFile, c.EnvironmentFile = client.URL, values.JoiningFile, ""
	}
	return c, nil
}

func nasLayout(nas string) (checkpoints, models, environments string) {
	if nas == "" {
		return "", "", ""
	}
	return filepath.Join(nas, "mycelium", "checkpoints"), filepath.Join(nas, "mycelium", "models"), filepath.Join(nas, "mycelium", "environments")
}

// SetupInstaller activates the prepared service with the local service manager.
type SetupInstaller func(context.Context, ServiceConfig, string, string, func(context.Context, string, ...string) ([]byte, error)) error

func EnsureSetupServiceSession(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) error {
	if c.Role != "worker" || c.Detection.Platform == "fake" {
		return nil
	}
	_, err := EnsureOnboardingServiceSession(ctx, c, command)
	return err
}
