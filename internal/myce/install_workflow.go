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

// SetupOptions carries the parsed local installation request. Explicit tracks
// supplied settings, including false, zero and empty values.
type SetupOptions struct {
	Action, Role, Root, Instance, InstalledReleaseManifest string
	Operator, DryRun, Redetect, UninstallNow               bool
	Values, Defaults                                       ServiceConfig
	Explicit                                               map[string]bool
}

const LegacyWorkerSettingsNotice = "Mycelium: loaded legacy worker settings; newly generated services read machine settings from saved config."

// DefaultInstallConfig provides the values a fresh install inherits.
func DefaultInstallConfig(home, goos, queue string) ServiceConfig {
	nasDefault := "/mnt/nas"
	if goos == "darwin" {
		nasDefault = "/Volumes/NAS"
	}
	hostname, _ := os.Hostname()
	return ServiceConfig{NAS: nasDefault, Queue: queue, Name: hostname,

		EnvironmentFile: filepath.Join(home, ".config", "myce", "fleet.env"), RequireMountedNAS: goos == "linux",
		Detection: Detection{MemoryMode: "auto"}}
}

func RunSetup(signals context.Context, options SetupOptions, probe MachineProbe, home string, lookup func(string) (WorkerAccount, error), install SetupInstaller, setupTimeout func(context.Context) (context.Context, context.CancelFunc), out, notice io.Writer) error {
	ctx, cancel := setupTimeout(signals)
	defer cancel()
	action, role, root, instance := options.Action, options.Role, options.Root, options.Instance
	dry, redetect, uninstallNow, operator := options.DryRun, options.Redetect, options.UninstallNow, options.Operator
	values, defaults, explicit := options.Values, options.Defaults, options.Explicit
	config, installedReleaseManifest := values.Config, options.InstalledReleaseManifest
	var e error
	if action != "install" {
		if config == "" {
			base := root
			if base == "" {
				base = filepath.Join(home, ".local", "share", "mycelium")
			}
			config = filepath.Join(base, "worker", "config.json")
		}
		c, e := ReadServiceConfig(config)
		if e != nil {
			if action == "doctor" && errors.Is(e, os.ErrNotExist) {
				return fmt.Errorf("no install found; run myce install first (or use --config for an existing installation): %w", e)
			}
			return e
		}
		if action == "uninstall" {
			if c.Role == "worker" {
				fmt.Fprintln(out, "Uninstall worker: wait for work to release, stop the service, retire the worker and remove its installed credential.")
			} else if uninstallNow {
				return errors.New("--now applies only to worker uninstall")
			}
			fmt.Fprintf(out, "Move %s and %s to recoverable Trash.\n", c.Service, filepath.Dir(c.Config))
			return Uninstall(ctx, c, dry, uninstallNow, probe.Command)
		}
		token := os.Getenv("MYCE_TOKEN")
		if token == "" {
			token, e = ReadServiceToken(c)
			if e != nil {
				return e
			}
		}
		failed := false
		for _, check := range Doctor(ctx, c, LocalDoctorProbeWithMachine(token, probe)) {
			state := "OK"
			if !check.OK {
				state = "FAIL"
				failed = true
			}
			fmt.Fprintf(out, "%s %s: %s\n", state, check.Name, check.Detail)
		}
		if failed {
			return errors.New("doctor found problems")
		}
		return nil
	}
	// Locate the saved configuration before detection or applying fresh-install
	// defaults. Flag presence, rather than its value, defines the upgrade overlay.
	if operator && !explicit["reserve-memory-gb"] && !explicit["reserve-host-memory-gb"] {
		return errors.New("host install worker requires a GPU or host memory reserve override")
	}
	if explicit["fake-memory-gb"] && !values.AllowDeviceless && values.Detection.Platform != "fake" {
		return errors.New("--fake-memory-gb requires --gpu fake or --allow-deviceless")
	}
	if explicit["config"] && config == "" {
		return errors.New("usage: --config must not be empty")
	}
	if explicit["config"] && (explicit["root"] || explicit["instance"]) {
		return errors.New("--config selects the installation; omit --root and --instance")
	}
	configPath := config
	if configPath == "" {
		base := root
		if base == "" {
			base = filepath.Join(home, ".local", "share", "mycelium")
		}
		directory := role
		if instance != "" {
			directory = "worker-" + instance
		}
		configPath = filepath.Join(base, directory, "config.json")
	}
	configPath, e = filepath.Abs(configPath)
	if e != nil {
		return e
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
	} else if explicit["config"] {
		return errors.New("--config must select an existing installation; use --root for a fresh install")
	}
	if explicit["installed-release-manifest"] && (installed == nil || installedReleaseManifest == "") {
		return errors.New("--installed-release-manifest requires an existing worker and a signed manifest file")
	}
	var c ServiceConfig
	var hardware *HardwarePreflight
	if installed != nil {
		c = installed.MigrateUnifiedMemoryReserve()
		if explicit["reserve-memory-gb"] && c.HasUnifiedMemory() {
			return ErrUnifiedMemoryReserve
		}
	} else {
		d := Detection{OS: probe.OS, Arch: probe.Arch}
		if role == "worker" {
			if values.Detection.Platform == "fake" {
				d.Platform, d.MemoryMode, d.MemoryGB, d.ReserveGB = "fake", "fixed", values.Detection.MemoryGB, values.Detection.ReserveGB
			} else {
				var detected HardwarePreflight
				detected, e = PreflightHardware(ctx, values, probe)
				d = detected.Detection
				hardware = &detected
				if e != nil {
					hardware = nil
					if !values.AllowDeviceless {
						return e
					}
					d = Detection{OS: probe.OS, Arch: probe.Arch, Platform: "fake", MemoryMode: "fixed", MemoryGB: values.Detection.MemoryGB, ReserveGB: values.Detection.ReserveGB}
					if d.MemoryGB <= 0 {
						return errors.New("deviceless worker requires a positive --fake-memory-gb CPU/test budget")
					}
				}
			}
		}
		var account WorkerAccount
		if role == "worker" {
			if found, err := lookup(""); err == nil {
				account = found
			}
		}
		c, e = PlanInstall(role, home, root, defaults.NAS, defaults.Queue, defaults.Name, d, account)
		if e != nil {
			return fmt.Errorf("usage: %w", e)
		}
		if hardware != nil && e == nil {
			c = ApplyHardwarePreflight(c, *hardware)
		}
		if explicit["reserve-memory-gb"] && c.HasUnifiedMemory() {
			return ErrUnifiedMemoryReserve
		}
		if instance != "" {
			if !explicit["name"] {
				c.Name += "-" + instance
			}
			if e = c.WorkerInstance(instance); e != nil {
				return e
			}
		}
		c.EnvironmentFile, c.RequireMountedNAS = defaults.EnvironmentFile, defaults.RequireMountedNAS
		if role == "worker" && d.Platform != "fake" {
			kindCtx, cancel := SetupTimeout(ctx)
			c.Laptop = probe.IsLaptop(kindCtx)
			cancel()
			c.DailyUse, c.Desktop = c.Laptop, !c.Laptop
		}
		if path := os.Getenv("PATH"); path != "" {
			c.Path = path
		}
		if err := FreshInstallDefaults(&c, values); err != nil {
			return err
		}
		if values.JoiningFile != "" {
			if role != "worker" {
				return errors.New("--joining-file is for installing a hypha")
			}
			i, err := ReadInvitation(values.JoiningFile)
			if err != nil {
				return err
			}
			address := ""
			if explicit["queue"] {
				address = values.Queue
			}
			client, err := ResolveJoining(ctx, i, address, MDNSDiscovery{})
			if err != nil {
				return err
			}
			client.HTTP.CloseIdleConnections()
			c.Queue = client.URL
			c.EnvironmentFile = ""
		}
	}
	c, e = OverlayInstallConfig(c, values, explicit)
	if e != nil {
		return e
	}
	if warning := c.ModelProxyWarning(); warning != "" {
		fmt.Fprintln(out, "Warning:", warning)
	}
	if err := ResolveEnvironmentCacheSizing(&c, explicit["environment-cache-bytes"]); err != nil {
		return err
	}
	if role == "worker" {
		// Hardware preflight prefers per-device settings over the scalar fields.
		c = OverlayHardwareSettings(c, explicit)
	}
	if role == "worker" && redetect {
		probeConfig := c
		if !explicit["gpu"] {
			probeConfig.Detection.Platform = ""
		}
		found, err := PreflightHardware(ctx, probeConfig, probe)
		if err != nil {
			return err
		}
		c = ApplyHardwarePreflight(c, found)
	}
	if role == "worker" && (installed == nil || c.Enrollment) && hardware == nil && c.Detection.Platform != "fake" {
		found, err := PreflightHardware(ctx, c, probe)
		if err != nil {
			return err
		}
		c = ApplyHardwarePreflight(c, found)
	}
	if explicit["reserve-memory-gb"] {
		if c.HasUnifiedMemory() {
			return ErrUnifiedMemoryReserve
		}
		if !operator {
			return errors.New("flag provided but not defined: -reserve-memory-gb")
		}
	}
	c = c.MigrateUnifiedMemoryReserve()
	if explicit["reserve-host-memory-gb"] {
		c.ReserveHostMemoryGB = values.ReserveHostMemoryGB
	}
	if err := CheckMachineInstallGate(c); err != nil {
		return err
	}
	if err := c.ValidateInstallPolicies(); err != nil {
		return err
	}
	preservesWorkerStorage := installed != nil && c.PreservesWorkerStorage(*installed)
	discoverNAS := role == "worker" && installed == nil && !explicit["nas"]
	allowNoNAS := discoverNAS && !(explicit["require-mounted-nas"] && values.RequireMountedNAS)
	omitDefaultNAS := allowNoNAS && c.Detection.Platform == "fake"
	if role == "worker" && c.Detection.Platform != "fake" && c.NAS != "" && !preservesWorkerStorage {
		var identity NASIdentity
		if c.JoiningFile != "" {
			invitation, err := ReadInvitation(c.JoiningFile)
			if err != nil {
				return err
			}
			identity = invitation.NASIdentity
		}
		beforeStorage := c
		c, e = ResolveOnboardingStorage(ctx, c, discoverNAS, probe.Command, identity)
		var missing *PreflightError
		omitDefaultNAS = allowNoNAS && errors.As(e, &missing) &&
			(missing.Code == "nas_not_configured" || missing.Code == "nas_identity_not_found")
		if e != nil && !omitDefaultNAS {
			return e
		}
		if explicit["checkpoint-root"] {
			c.Checkpoints = beforeStorage.Checkpoints
		}
		if explicit["model-root"] {
			c.ModelRoot = beforeStorage.ModelRoot
		}
		if explicit["environment-root"] {
			c.EnvironmentRoot = beforeStorage.EnvironmentRoot
		}
		c.RequireMountedNAS = true
	}
	if omitDefaultNAS {
		c.NAS = ""
		c.RequireMountedNAS = false
		if !explicit["checkpoint-root"] {
			c.Checkpoints = ""
		}
		if !explicit["model-root"] {
			c.ModelRoot = ""
		}
		if !explicit["environment-root"] && !explicit["environment-config"] {
			c.EnvironmentRoot = ""
		}
	}
	d := c.Detection
	c.InstalledReleaseManifest = installedReleaseManifest
	// Preserved installations validate storage in the install preflight, which
	// handles an absent saved NAS without inferring local model backing.
	if role == "worker" && !preservesWorkerStorage {
		if err := ValidateOnboardingModelSelection(ctx, c, probe.Command); err != nil {
			return err
		}
	}
	if installed != nil {
		if err := ValidateInstallIdentity(*installed, c); err != nil {
			return err
		}
		fmt.Fprintln(out, "Intended configuration changes:\n"+InstallConfigDiff(*installed, c))
		if c.EnvironmentFile != "" && c.EnvironmentFile == installed.EnvironmentFile && c.JoiningFile == installed.JoiningFile {
			fmt.Fprintln(out, "Joining authority: preserve saved EnvironmentFile credential reference (no authority migration).")
		}
	}
	unitPlan, unitErr := InstallUnitPlan(ctx, c, probe.Command)
	if unitPlan != "" {
		fmt.Fprintln(out, "Intended generated-unit changes (effective manager properties and unit definitions):\n"+unitPlan)
	}
	if unitErr != nil {
		fmt.Fprintln(out, "Install refusal:", unitErr)
		return unitErr
	}
	fileCacheDescription := "automatic from disk headroom at worker startup"
	if c.FileCacheBytes > 0 {
		fileCacheDescription = fmt.Sprintf("%d bytes each", c.FileCacheBytes)
	}
	fmt.Fprintf(out, "%s %s/%s: platform=%s memory=%s\n", role, d.OS, d.Arch, d.Platform, d.MemoryMode)
	switch {
	case c.HasUnifiedMemory():
		fmt.Fprintf(out, "Unified memory owner reserve: %g GiB\n", c.ReserveHostMemoryGB)
	case operator:
		fmt.Fprintf(out, "GPU owner reserve: %g GiB; host RAM owner reserve: %g GiB\n", d.ReserveGB, c.ReserveHostMemoryGB)
	case role == "worker":
		fmt.Fprintf(out, "GPU owner reserve: %g GiB\n", d.ReserveGB)
	}
	fmt.Fprintf(out, "Queue: %s\nNAS: %s\nCheckpoint root: %s\nFile/shared-input cache: %s\nModel cache: %s (%d bytes)\nEnvironment cache: %s (%d bytes)\nConfig: %s\nBoot service: %s\n", c.Queue, c.NAS, c.Checkpoints, fileCacheDescription, c.ModelCache, c.ModelCacheBytes, c.EnvironmentCache, c.EnvironmentCacheBytes, c.Config, c.Service)
	if d.OS == "linux" && role == "queue" {
		if probe.Command == nil {
			fmt.Fprintln(out, "cannot inspect user lingering: command probe missing; run myce doctor.")
		} else {
			uid := fmt.Sprint(os.Getuid())
			b, err := probe.Command(context.Background(), "loginctl", "show-user", uid, "--property=Linger", "--value")
			switch {
			case err != nil:
				fmt.Fprintf(out, "cannot inspect user lingering: %v; run myce doctor.\n", err)
			case strings.TrimSpace(string(b)) == "yes":
				fmt.Fprintln(out, "User lingering enabled: starts at boot and survives logout.")
			case strings.TrimSpace(string(b)) == "no":
				fmt.Fprintf(out, "Starts at login; for boot without login and after logout, an administrator must run loginctl enable-linger %s.\n", uid)
			default:
				fmt.Fprintln(out, "cannot inspect user lingering: unexpected loginctl result; run myce doctor.")
			}
		}
	}
	if role == "worker" && dry {
		if d.OS == "linux" {
			fmt.Fprintln(out, "Install will enable and verify user lingering, or report the required administrator action.")
		} else {
			fmt.Fprintln(out, "LaunchAgent starts at GUI login; no pre-login or after-logout service. macOS CPU/RAM budgets are admission-only.")
		}
	}
	fmt.Fprintf(out, "Command: myce %s\n", strings.Join(c.Args(), " "))
	executable, e := os.Executable()
	if e != nil {
		return e
	}
	if role == "worker" && !c.AllowDeviceless {
		_, e = PreflightOnboardingServiceSession(ctx, c, probe.Command)
		if e != nil {
			return e
		}
	}
	token := os.Getenv("MYCE_TOKEN")
	if e = PreflightInstall(ctx, c, executable, token, probe.Command); e != nil {
		return e
	}
	if dry {
		fmt.Fprintln(out, "Dry run: read-only checks passed. Deferred to install: directory creation and storage write/sync/rename probes, service-session changes, GPU access provisioning, transient service hardware checks, publication and activation.")
		fmt.Fprint(out, c.ServiceText())
		return nil
	}
	if role == "worker" && c.Detection.Platform != "fake" && c.NAS != "" && !c.Enrollment && !preservesWorkerStorage {
		c, e = PrepareOnboardingStorage(ctx, c, installed == nil && !explicit["nas"], probe.Command)
		if e != nil {
			return e
		}
	}
	if e = install(ctx, c, executable, token, probe.Command); e != nil {
		return e
	}
	if role == "worker" {
		fmt.Fprintln(out, "Worker installed; queue maintenance controls admission.")
		statusCtx, cancelStatus := setupTimeout(signals)
		defer cancelStatus()
		if !c.AllowDeviceless {
			if report, err := PreflightOnboardingServiceSession(statusCtx, c, probe.Command); err == nil {
				fmt.Fprintln(out, report.String())
			}
		}
		fmt.Fprintln(out, WorkerMemoryDelegationStatus(statusCtx, c, probe.Command))
	}
	fmt.Fprintln(out, "Installed. Run myce doctor to verify prerequisites.")
	return nil
}

// SetupInstaller activates the prepared service with the local service manager.
type SetupInstaller func(context.Context, ServiceConfig, string, string, func(context.Context, string, ...string) ([]byte, error)) error

func EnsureSetupServiceSession(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) error {
	if c.Role != "worker" || c.AllowDeviceless {
		return nil
	}
	_, err := EnsureOnboardingServiceSession(ctx, c, command)
	return err
}
