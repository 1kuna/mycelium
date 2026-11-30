package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"mycelium/internal/myce"
)

func setupCommand(args []string) error {
	home, e := os.UserHomeDir()
	if e != nil {
		return e
	}
	if err := setupCommandWithProbe(args, myce.LocalMachineProbe(), home); err != nil {
		return err
	}
	if len(args) > 0 && (args[0] == "install" || args[0] == "host") && !hasEnrollmentFlag(args[1:], "--dry-run") {
		// An installed CLI carries this release's agent skill into each agent
		// home on the machine; skill trouble never fails the installation.
		if dirs := defaultSkillDirs(home, os.Getenv("CODEX_HOME")); len(dirs) > 0 {
			if err := localSkillInstaller(os.Stdout).install(dirs, false, false); err != nil {
				fmt.Fprintln(os.Stderr, err)
			}
		}
	}
	return nil
}
func setupCommandWithProbe(args []string, probe myce.MachineProbe, home string) error {
	return setupCommandWithAccountLookup(args, probe, home, myce.LookupWorkerAccount)
}
func setupCommandWithAccountLookup(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error)) error {
	return setupCommandWithInstaller(args, probe, home, lookup, myce.Install)
}

// Storage validation has per-operation progress bounds. Keep cancellation across
// the install; service waits follow systemd and ordinary probes stay bounded.
func boundedSetupProbe(probe myce.MachineProbe) myce.MachineProbe {
	command, commandEnv := probe.Command, probe.CommandEnv
	if command != nil {
		probe.Command = myce.BoundSetupCommand(command)
	}
	if commandEnv != nil {
		probe.CommandEnv = func(ctx context.Context, env map[string]string, name string, args ...string) ([]byte, error) {
			return myce.BoundSetupCommand(func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return commandEnv(ctx, env, name, args...)
			})(ctx, name, args...)
		}
	}
	return probe
}

func setupCommandWithInstaller(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error), install func(context.Context, myce.ServiceConfig, string, string, func(context.Context, string, ...string) ([]byte, error)) error) error {
	setupContext := myce.SetupTimeout
	if len(args) > 0 && (args[0] == "install" || args[0] == "uninstall") {
		setupContext = context.WithCancel
		probe = boundedSetupProbe(probe)
	}
	return setupCommandWithInstallerTimeout(args, probe, home, lookup, func(ctx context.Context, c myce.ServiceConfig, executable, token string, command func(context.Context, string, ...string) ([]byte, error)) error {
		if err := ensureSetupServiceSession(ctx, c, command); err != nil {
			return err
		}
		return install(ctx, c, executable, token, command)
	}, setupContext)
}

func ensureSetupServiceSession(ctx context.Context, c myce.ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) error {
	if c.Role != "worker" || c.AllowDeviceless {
		return nil
	}
	_, err := myce.EnsureOnboardingServiceSession(ctx, c, command)
	return err
}

func setupCommandWithInstallerTimeout(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error), install func(context.Context, myce.ServiceConfig, string, string, func(context.Context, string, ...string) ([]byte, error)) error, setupTimeout func(context.Context) (context.Context, context.CancelFunc)) error {
	if len(args) >= 2 && args[0] == "install" && args[1] == "worker" && hasEnrollmentFlag(args[2:], "--enroll") {
		return enrollmentCommand(args, probe, home, lookup)
	}
	operator := len(args) >= 2 && args[0] == "host" && args[1] == "install"
	if operator {
		if len(args) < 3 || args[2] != "worker" {
			return errors.New("usage: myce host install worker [flags]")
		}
		args = args[1:]
	}
	var e error
	if len(args) == 0 || (args[0] != "install" && args[0] != "uninstall" && args[0] != "doctor") {
		return errors.New("usage: myce install|uninstall|doctor")
	}
	action := args[0]
	role := "worker"
	flags := args[1:]
	if action == "install" {
		if len(flags) == 1 && (flags[0] == "--help" || flags[0] == "-h") {
			fmt.Fprintln(os.Stderr, "Usage: myce install worker|queue [flags]\nRun myce install worker --help or myce install queue --help for options.")
			return flag.ErrHelp
		}
		if len(flags) == 0 {
			return errors.New("usage: myce install worker|queue [flags]")
		}
		role = flags[0]
		if role != "worker" && role != "queue" {
			return errors.New("usage: myce install worker|queue [flags]")
		}
		flags = flags[1:]
	}
	command := action
	if action == "install" {
		command += " " + role
		if operator {
			command = "host " + command
		}
	}
	f := flag.NewFlagSet(command, flag.ContinueOnError)
	if action == "doctor" {
		f.Usage = func() {
			fmt.Fprintln(f.Output(), "Usage of doctor:")
			fmt.Fprintln(f.Output(), "Consumer diagnosis (read-only): myce doctor --project [--adapter FILE] [--entry NAME] [--notify EXECUTABLE] [--json]")
			fmt.Fprintln(f.Output(), "Installation diagnosis: myce doctor [options] (installed config)")
			f.PrintDefaults()
		}
	}
	root := f.String("root", "", "installation root")
	var instance, installedReleaseManifest string
	var dry, redetect, uninstallNow bool
	if action != "doctor" {
		f.BoolVar(&dry, "dry-run", false, "print the plan without applying it")
	}
	if action == "uninstall" {
		f.BoolVar(&uninstallNow, "now", false, "stop and restart non-resumable jobs elsewhere instead of waiting for them")
	}
	if action == "install" {
		if role == "worker" {
			f.StringVar(&instance, "instance", "", "Linux worker instance")
			f.StringVar(&installedReleaseManifest, "installed-release-manifest", "", "signed manifest for the installed release when its executable mapping is private")
			f.BoolVar(&redetect, "redetect", false, "re-detect hardware without changing saved selectors or per-device budgets")
		}
		f.Bool("force", false, "deprecated compatibility option; explicit flags authorize changes")
		f.BoolFunc("local-disable-receipts", "retired; reinstall without this option", func(string) error { return myce.ErrLegacyLocalDisableReceipts })
	}
	// Parsed values are separate from the effective config. These defaults are
	// used only for a fresh plan, after saved-config discovery has failed.
	nasDefault := "/mnt/nas"
	if probe.OS == "darwin" {
		nasDefault = "/Volumes/NAS"
	}
	hostname, _ := os.Hostname()
	values := myce.ServiceConfig{NAS: nasDefault, Queue: env("MYCE_QUEUE", "http://127.0.0.1:7331"), Name: hostname,

		EnvironmentFile: filepath.Join(home, ".config", "myce", "fleet.env"), RequireMountedNAS: probe.OS == "linux",
		Detection: myce.Detection{MemoryMode: "auto"}}
	defaults := values
	if action == "install" {
		myce.RegisterInstallFlags(f, &values)
		f = installFlags(f, role, operator)
	} else {
		f.StringVar(&values.Config, "config", "", "installed config path")
	}
	config := &values.Config
	if e = f.Parse(flags); e != nil {
		return e
	}
	if f.NArg() != 0 {
		return errors.New("unexpected setup arguments")
	}
	signals, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGHUP, os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	ctx, cancel := setupTimeout(signals)
	defer cancel()
	if action != "install" {
		if *config == "" {
			base := *root
			if base == "" {
				base = filepath.Join(home, ".local", "share", "mycelium")
			}
			*config = filepath.Join(base, "worker", "config.json")
		}
		c, e := myce.ReadServiceConfig(*config)
		if e != nil {
			if action == "doctor" && errors.Is(e, os.ErrNotExist) {
				return fmt.Errorf("no install found; run myce install first (or use --config for an existing installation): %w", e)
			}
			return e
		}
		if action == "uninstall" {
			if c.Role == "worker" {
				fmt.Println("Uninstall worker: wait for work to release, stop the service, retire the worker and remove its installed credential.")
			} else if uninstallNow {
				return errors.New("--now applies only to worker uninstall")
			}
			fmt.Printf("Move %s and %s to recoverable Trash.\n", c.Service, filepath.Dir(c.Config))
			return myce.Uninstall(ctx, c, dry, uninstallNow, probe.Command)
		}
		token := os.Getenv("MYCE_TOKEN")
		if token == "" {
			token, e = myce.ReadServiceToken(c)
			if e != nil {
				return e
			}
		}
		failed := false
		for _, check := range myce.Doctor(ctx, c, myce.LocalDoctorProbeWithMachine(token, probe)) {
			state := "OK"
			if !check.OK {
				state = "FAIL"
				failed = true
			}
			fmt.Printf("%s %s: %s\n", state, check.Name, check.Detail)
		}
		if failed {
			return errors.New("doctor found problems")
		}
		return nil
	}
	// Locate the saved configuration before detection or applying fresh-install
	// defaults. Flag presence, rather than its value, defines the upgrade overlay.
	explicit := map[string]bool{}
	f.Visit(func(v *flag.Flag) { explicit[v.Name] = true })
	if operator && !explicit["reserve-memory-gb"] && !explicit["reserve-host-memory-gb"] {
		return errors.New("host install worker requires a GPU or host memory reserve override")
	}
	if explicit["fake-memory-gb"] && !values.AllowDeviceless && values.Detection.Platform != "fake" {
		return errors.New("--fake-memory-gb requires --gpu fake or --allow-deviceless")
	}
	if explicit["config"] && *config == "" {
		return errors.New("usage: --config must not be empty")
	}
	if explicit["config"] && (explicit["root"] || explicit["instance"]) {
		return errors.New("--config selects the installation; omit --root and --instance")
	}
	configPath := *config
	if configPath == "" {
		base := *root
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
	var installed *myce.ServiceConfig
	if old, err := myce.ReadServiceConfig(configPath); err == nil {
		if old.Role != role || old.Config != configPath || old.Detection.OS != probe.OS || old.Detection.Arch != probe.Arch {
			return errors.New("installed role, config and platform identity cannot change")
		}
		if old.LegacyWorkerOptions {
			fmt.Fprintln(os.Stderr, legacyWorkerSettingsNotice)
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
	var c myce.ServiceConfig
	var hardware *myce.HardwarePreflight
	if installed != nil {
		c = installed.MigrateUnifiedMemoryReserve()
		if explicit["reserve-memory-gb"] && c.HasUnifiedMemory() {
			return myce.ErrUnifiedMemoryReserve
		}
	} else {
		d := myce.Detection{OS: probe.OS, Arch: probe.Arch}
		if role == "worker" {
			if values.Detection.Platform == "fake" {
				d.Platform, d.MemoryMode, d.MemoryGB, d.ReserveGB = "fake", "fixed", values.Detection.MemoryGB, values.Detection.ReserveGB
			} else {
				var detected myce.HardwarePreflight
				detected, e = myce.PreflightHardware(ctx, values, probe)
				d = detected.Detection
				hardware = &detected
				if e != nil {
					hardware = nil
					if !values.AllowDeviceless {
						return e
					}
					d = myce.Detection{OS: probe.OS, Arch: probe.Arch, Platform: "fake", MemoryMode: "fixed", MemoryGB: values.Detection.MemoryGB, ReserveGB: values.Detection.ReserveGB}
					if d.MemoryGB <= 0 {
						return errors.New("deviceless worker requires a positive --fake-memory-gb CPU/test budget")
					}
				}
			}
		}
		var account myce.WorkerAccount
		if role == "worker" {
			if found, err := lookup(""); err == nil {
				account = found
			}
		}
		c, e = myce.PlanInstall(role, home, *root, defaults.NAS, defaults.Queue, defaults.Name, d, account)
		if e != nil {
			return fmt.Errorf("usage: %w", e)
		}
		if hardware != nil && e == nil {
			c = myce.ApplyHardwarePreflight(c, *hardware)
		}
		if explicit["reserve-memory-gb"] && c.HasUnifiedMemory() {
			return myce.ErrUnifiedMemoryReserve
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
			kindCtx, cancel := myce.SetupTimeout(ctx)
			c.Laptop = probe.IsLaptop(kindCtx)
			cancel()
			c.DailyUse, c.Desktop = c.Laptop, !c.Laptop
		}
		if path := os.Getenv("PATH"); path != "" {
			c.Path = path
		}
		if err := myce.FreshInstallDefaults(&c, values); err != nil {
			return err
		}
		if values.JoiningFile != "" {
			if role != "worker" {
				return errors.New("--joining-file is for installing a hypha")
			}
			i, err := myce.ReadInvitation(values.JoiningFile)
			if err != nil {
				return err
			}
			address := ""
			if explicit["queue"] {
				address = values.Queue
			}
			client, err := myce.ResolveJoining(ctx, i, address, myce.MDNSDiscovery{})
			if err != nil {
				return err
			}
			client.HTTP.CloseIdleConnections()
			c.Queue = client.URL
			c.EnvironmentFile = ""
		}
	}
	c, e = myce.OverlayInstallFlags(f, c, values)
	if e != nil {
		return e
	}
	if warning := c.ModelProxyWarning(); warning != "" {
		fmt.Println("Warning:", warning)
	}
	if err := myce.ResolveEnvironmentCacheSizing(&c, explicit["environment-cache-bytes"]); err != nil {
		return err
	}
	if role == "worker" {
		// Hardware preflight prefers per-device settings over the scalar fields.
		c = myce.OverlayHardwareSettings(c, explicit)
	}
	if role == "worker" && redetect {
		probeConfig := c
		if !explicit["gpu"] {
			probeConfig.Detection.Platform = ""
		}
		found, err := myce.PreflightHardware(ctx, probeConfig, probe)
		if err != nil {
			return err
		}
		c = myce.ApplyHardwarePreflight(c, found)
	}
	if role == "worker" && (installed == nil || c.Enrollment) && hardware == nil && c.Detection.Platform != "fake" {
		found, err := myce.PreflightHardware(ctx, c, probe)
		if err != nil {
			return err
		}
		c = myce.ApplyHardwarePreflight(c, found)
	}
	if explicit["reserve-memory-gb"] {
		if c.HasUnifiedMemory() {
			return myce.ErrUnifiedMemoryReserve
		}
		if !operator {
			return errors.New("flag provided but not defined: -reserve-memory-gb")
		}
	}
	c = c.MigrateUnifiedMemoryReserve()
	if explicit["reserve-host-memory-gb"] {
		c.ReserveHostMemoryGB = values.ReserveHostMemoryGB
	}
	if err := myce.CheckMachineInstallGate(c); err != nil {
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
		var identity myce.NASIdentity
		if c.JoiningFile != "" {
			invitation, err := myce.ReadInvitation(c.JoiningFile)
			if err != nil {
				return err
			}
			identity = invitation.NASIdentity
		}
		beforeStorage := c
		c, e = myce.ResolveOnboardingStorage(ctx, c, discoverNAS, probe.Command, identity)
		var missing *myce.PreflightError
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
		if err := myce.ValidateOnboardingModelSelection(ctx, c, probe.Command); err != nil {
			return err
		}
	}
	if installed != nil {
		if err := myce.ValidateInstallIdentity(*installed, c); err != nil {
			return err
		}
		fmt.Println("Intended configuration changes:\n" + myce.InstallConfigDiff(*installed, c))
		if c.EnvironmentFile != "" && c.EnvironmentFile == installed.EnvironmentFile && c.JoiningFile == installed.JoiningFile {
			fmt.Println("Joining authority: preserve saved EnvironmentFile credential reference (no authority migration).")
		}
	}
	unitPlan, unitErr := myce.InstallUnitPlan(ctx, c, probe.Command)
	if unitPlan != "" {
		fmt.Println("Intended generated-unit changes (effective manager properties and unit definitions):\n" + unitPlan)
	}
	if unitErr != nil {
		fmt.Println("Install refusal:", unitErr)
		return unitErr
	}
	fileCacheDescription := "automatic from disk headroom at worker startup"
	if c.FileCacheBytes > 0 {
		fileCacheDescription = fmt.Sprintf("%d bytes each", c.FileCacheBytes)
	}
	fmt.Printf("%s %s/%s: platform=%s memory=%s\n", role, d.OS, d.Arch, d.Platform, d.MemoryMode)
	switch {
	case c.HasUnifiedMemory():
		fmt.Printf("Unified memory owner reserve: %g GiB\n", c.ReserveHostMemoryGB)
	case operator:
		fmt.Printf("GPU owner reserve: %g GiB; host RAM owner reserve: %g GiB\n", d.ReserveGB, c.ReserveHostMemoryGB)
	case role == "worker":
		fmt.Printf("GPU owner reserve: %g GiB\n", d.ReserveGB)
	}
	fmt.Printf("Queue: %s\nNAS: %s\nCheckpoint root: %s\nFile/shared-input cache: %s\nModel cache: %s (%d bytes)\nEnvironment cache: %s (%d bytes)\nConfig: %s\nBoot service: %s\n", c.Queue, c.NAS, c.Checkpoints, fileCacheDescription, c.ModelCache, c.ModelCacheBytes, c.EnvironmentCache, c.EnvironmentCacheBytes, c.Config, c.Service)
	if d.OS == "linux" && role == "queue" {
		if probe.Command == nil {
			fmt.Println("cannot inspect user lingering: command probe missing; run myce doctor.")
		} else {
			uid := fmt.Sprint(os.Getuid())
			b, err := probe.Command(context.Background(), "loginctl", "show-user", uid, "--property=Linger", "--value")
			switch {
			case err != nil:
				fmt.Printf("cannot inspect user lingering: %v; run myce doctor.\n", err)
			case strings.TrimSpace(string(b)) == "yes":
				fmt.Println("User lingering enabled: starts at boot and survives logout.")
			case strings.TrimSpace(string(b)) == "no":
				fmt.Printf("Starts at login; for boot without login and after logout, an administrator must run loginctl enable-linger %s.\n", uid)
			default:
				fmt.Println("cannot inspect user lingering: unexpected loginctl result; run myce doctor.")
			}
		}
	}
	if role == "worker" && dry {
		if d.OS == "linux" {
			fmt.Println("Install will enable and verify user lingering, or report the required administrator action.")
		} else {
			fmt.Println("LaunchAgent starts at GUI login; no pre-login or after-logout service. macOS CPU/RAM budgets are admission-only.")
		}
	}
	fmt.Printf("Command: myce %s\n", strings.Join(c.Args(), " "))
	executable, e := os.Executable()
	if e != nil {
		return e
	}
	if role == "worker" && !c.AllowDeviceless {
		_, e = myce.PreflightOnboardingServiceSession(ctx, c, probe.Command)
		if e != nil {
			return e
		}
	}
	token := env("MYCE_TOKEN", "")
	if e = myce.PreflightInstall(ctx, c, executable, token, probe.Command); e != nil {
		return e
	}
	if dry {
		fmt.Println("Dry run: read-only checks passed. Deferred to install: directory creation and storage write/sync/rename probes, service-session changes, GPU access provisioning, transient service hardware checks, publication and activation.")
		fmt.Print(c.ServiceText())
		return nil
	}
	if role == "worker" && c.Detection.Platform != "fake" && c.NAS != "" && !c.Enrollment && !preservesWorkerStorage {
		c, e = myce.PrepareOnboardingStorage(ctx, c, installed == nil && !explicit["nas"], probe.Command)
		if e != nil {
			return e
		}
	}
	if e = install(ctx, c, executable, token, probe.Command); e != nil {
		return e
	}
	if role == "worker" {
		fmt.Println("Worker installed; queue maintenance controls admission.")
		statusCtx, cancelStatus := setupTimeout(signals)
		defer cancelStatus()
		if !c.AllowDeviceless {
			if report, err := myce.PreflightOnboardingServiceSession(statusCtx, c, probe.Command); err == nil {
				fmt.Println(report.String())
			}
		}
		fmt.Println(myce.WorkerMemoryDelegationStatus(statusCtx, c, probe.Command))
	}
	fmt.Println("Installed. Run myce doctor to verify prerequisites.")
	return nil
}
func installFlags(source *flag.FlagSet, role string, operator bool) *flag.FlagSet {
	common := "config dry-run environment-config environment-file io-weight log-retention model-config name nas queue require-mounted-nas root state-dir "
	visible := common
	hidden := "force local-disable-receipts"
	if role == "worker" {
		visible += "allow-deviceless checkpoint-root device environment-cache environment-cache-bytes environment-root fake-memory-gb " +
			"file-cache-bytes gpu gpu-telemetry-helper heartbeat host-id installed-release-manifest instance joining-file " +
			"model-advertise model-cache model-cache-bytes model-listen model-root native-read-root native-exec-root redetect secret-root"
		hidden += " enrollment memory-swap-max-bytes"
		if operator {
			visible += " reserve-memory-gb reserve-host-memory-gb"
		} else {
			hidden += " reserve-memory-gb"
		}
	} else {
		visible += "checkpoints cpu-quota db deadline-loss-timeout discovery-listen experiment-loss-timeout file-retention file-store " +
			"file-store-bytes file-store-production-reserve host-config listen memory-max nice no-new-privileges output-delivery-root " +
			"private-devices production-infrastructure-retries production-loss-timeout project-config restart-grace " +
			"save-settings-only shared-authority shared-authority-password-file tasks-max upload-spool-bytes upload-spool-dir"
	}
	visibleNames, hiddenNames := strings.Fields(visible), strings.Fields(hidden)
	flags := filteredFlags(source, func(name string) bool {
		return slices.Contains(visibleNames, name) || slices.Contains(hiddenNames, name)
	})
	hideFlags(flags, hiddenNames...)
	return flags
}

func serviceCommand(args []string) (serviceErr error) {
	f := flag.NewFlagSet("service", flag.ContinueOnError)
	path := f.String("config", "", "private installed configuration")
	custodian := f.String("attempt-custodian", "", "internal detached attempt owner")
	if e := f.Parse(args); e != nil {
		return e
	}
	if *path == "" {
		return errors.New("service requires --config")
	}
	for _, arg := range f.Args() {
		if arg == "--local-disable-receipts" || strings.HasPrefix(arg, "--local-disable-receipts=") {
			return myce.ErrLegacyLocalDisableReceipts
		}
	}
	if e := myce.ProtectServiceCredentials(); e != nil {
		return e
	}
	c, e := myce.ReadServiceConfig(*path)
	if e != nil {
		return e
	}
	defer func() {
		if serviceErr != nil && *custodian != "" {
			// Only a pre-snapshot failure can prove no payload began. Never
			// include config contents, paths or subprocess errors in the receipt.
			_ = myce.RecordCustodianStartupFailure(c.State, *custodian)
		}
	}()
	if c.LocalDisableReceipts {
		return myce.ErrLegacyLocalDisableReceipts
	}
	if e = myce.EnsureXPUHealthAccess(context.Background(), c, myce.LocalMachineProbe().Command); e != nil {
		return e
	}
	if c.EnvironmentFile != "" {
		_, queue, err := myce.ReadFleetEnvironment(c.EnvironmentFile)
		if err != nil {
			return err
		}
		if err = os.Setenv("MYCE_QUEUE", queue); err != nil {
			return err
		}
	}
	token, e := myce.ReadServiceToken(c)
	if e != nil {
		return e
	}
	// Keep credentials out of argv. run/worker removes MYCE_TOKEN from jobs/builds.
	if c.Path != "" {
		if e = os.Setenv("PATH", c.Path); e != nil {
			return e
		}
	}
	if e = os.Setenv("MYCE_TOKEN", token); e != nil {
		return e
	}
	args = c.Args()
	if f.NArg() > 0 {
		args = f.Args()
	}
	args = append(args, "--service-config", c.Config)
	if *custodian != "" {
		args = append(args, "--attempt-custodian", *custodian)
	}
	return run(args)
}
